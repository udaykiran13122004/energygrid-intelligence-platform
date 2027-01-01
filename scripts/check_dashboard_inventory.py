"""Verify complete dashboard dependency audit coverage."""

import argparse
import json
import re
from importlib.metadata import distributions
from pathlib import Path


def normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def reconcile_inventory(installed: dict, report: dict) -> bool:
    expected = {}

    for name, version in installed.items():
        identity = normalize(name)

        if identity in expected:
            raise ValueError("Duplicate installed distribution")

        expected[identity] = version

    dependencies = report["dependencies"]

    if not isinstance(dependencies, list):
        raise TypeError("Invalid audit dependency inventory")

    audited = {}
    seen = set()
    skipped = []

    for dependency in dependencies:
        name = normalize(dependency["name"])

        if name in seen:
            raise ValueError("Duplicate audited distribution")

        seen.add(name)

        if "skip_reason" in dependency:
            skipped.append(name)
            continue

        audited[name] = dependency["version"]

    missing = sorted(expected.keys() - audited.keys())
    unexpected = sorted(audited.keys() - expected.keys())

    mismatched = sorted(
        name
        for name in expected.keys() & audited.keys()
        if expected[name] != audited[name]
    )

    print("Installed distributions:", len(expected))
    print("Audited distributions:", len(audited))
    print("Missing distributions:", missing)
    print("Unexpected distributions:", unexpected)
    print("Version mismatches:", mismatched)
    print("Skipped distributions:", skipped)

    passed = bool(expected) and not any((missing, unexpected, mismatched, skipped))

    print(
        "DEPENDENCY INVENTORY:",
        "PASSED" if passed else "FAILED",
    )

    return passed


def main() -> int:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--report",
        required=True,
        type=Path,
    )

    args = parser.parse_args()

    try:
        installed = {}

        for distribution in distributions():
            name = normalize(distribution.metadata["Name"])

            if name in installed:
                raise ValueError("Duplicate installed distribution")

            installed[name] = distribution.version

        report = json.loads(args.report.read_text(encoding="utf-8"))

        passed = reconcile_inventory(installed, report)

    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
    ):
        print("DEPENDENCY INVENTORY: INVALID REPORT")
        return 1

    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
