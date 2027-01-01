"""Enforce Python quality gates and prevent lint regressions."""

import hashlib
import json
import subprocess
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASELINE = ROOT / "config/ruff-baseline.json"

STRICT_RULES = "E4,E7,E9,F,S101,S608,S110,B023,B904,B905,RUF012,PLW1510"


def run_command(arguments):
    git_command = [
        "git",
        "ls-files",
        "--cached",
        "--others",
        "--exclude-standard",
        "-z",
        "--",
        "*.py",
    ]

    ruff_prefix = [sys.executable, "-m", "ruff"]

    allowed = arguments == git_command or (
        arguments[:3] == ruff_prefix
        and len(arguments) >= 4
        and arguments[3] in {"check", "format", "--version"}
    )

    if not allowed:
        raise ValueError("Unsupported quality gate command")

    # Commands are restricted to Git discovery and Ruff.
    # Callers construct arguments internally; no shell is used.
    return subprocess.run(  # noqa: S603
        arguments,
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
        shell=False,
    )


def discover_python_files():
    result = run_command(
        [
            "git",
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
            "--",
            "*.py",
        ]
    )

    result.check_returncode()

    files = sorted(set(filter(None, result.stdout.split("\0"))))

    if not files:
        raise RuntimeError("No Python source files discovered")

    return files


def fingerprint(message, source_line):
    payload = json.dumps(
        [message, source_line],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")

    return hashlib.sha256(payload).hexdigest()


def load_baseline():
    baseline = json.loads(BASELINE.read_text(encoding="utf-8"))

    if baseline["version"] != 2:
        raise RuntimeError("Unsupported baseline version")

    fingerprints = Counter()

    for item in baseline["findings"]:
        count = item["count"]

        if type(count) is not int or count < 1:
            raise ValueError("Invalid baseline occurrence count")

        key = (
            item["file"],
            item["rule"],
            item["fingerprint"],
        )

        fingerprints[key] += count

    if sum(fingerprints.values()) != baseline["total_findings"]:
        raise RuntimeError("Baseline count mismatch")

    return baseline, fingerprints


def collect_findings(files):
    result = run_command(
        [
            sys.executable,
            "-m",
            "ruff",
            "check",
            "--config",
            "ruff.toml",
            "--no-cache",
            "--no-fix",
            "--extend-select",
            "RUF100",
            "--output-format",
            "json",
            *files,
        ]
    )

    if result.returncode not in (0, 1):
        raise RuntimeError("Ruff scan failed: " + result.stderr)

    fingerprints = Counter()

    for item in json.loads(result.stdout):
        path = Path(item["filename"])
        relative = path.relative_to(ROOT).as_posix()

        lines = path.read_text(encoding="utf-8").splitlines()
        source = lines[item["location"]["row"] - 1].strip()

        key = (
            relative,
            item["code"],
            fingerprint(item["message"], source),
        )

        fingerprints[key] += 1

    return fingerprints


def compare_findings(current, baseline):
    return current - baseline, baseline - current


def enforce_command(label, arguments):
    result = run_command(arguments)

    print(f"\n===== {label} =====")

    if result.stdout:
        print(result.stdout.rstrip())

    if result.stderr:
        print(result.stderr.rstrip())

    result.check_returncode()


def main():
    metadata, baseline = load_baseline()

    version = run_command([sys.executable, "-m", "ruff", "--version"])

    version.check_returncode()

    expected = f"ruff {metadata['ruff_version']}"

    if version.stdout.strip() != expected:
        raise RuntimeError("Ruff version does not match baseline")

    files = discover_python_files()

    print("Python files:", len(files))
    print("Ruff version:", version.stdout.strip())

    enforce_command(
        "STRICT QUALITY CHECK",
        [
            sys.executable,
            "-m",
            "ruff",
            "check",
            "--config",
            "ruff.toml",
            "--no-cache",
            "--no-fix",
            "--select",
            STRICT_RULES,
            *files,
        ],
    )

    enforce_command(
        "FORMATTING CHECK",
        [
            sys.executable,
            "-m",
            "ruff",
            "format",
            "--config",
            "ruff.toml",
            "--check",
            *files,
        ],
    )

    current = collect_findings(files)
    regressions, resolved = compare_findings(current, baseline)

    print("\n===== LINT REGRESSION REPORT =====")
    print("Baseline findings:", sum(baseline.values()))
    print("Current findings:", sum(current.values()))
    print("Resolved findings:", sum(resolved.values()))
    print("New findings:", sum(regressions.values()))

    if regressions:
        for key, count in sorted(regressions.items()):
            filename, rule, digest = key

            print(
                f"REGRESSION: {filename} | {rule} | fingerprint={digest[:16]} | count={count}"
            )

        return 1

    print("QUALITY GATE: PASSED")

    return 0


if __name__ == "__main__":
    sys.exit(main())
