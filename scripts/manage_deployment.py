"""Manage controlled local release activation and rollback."""

import argparse
import ast
import fcntl
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from scripts.deployment_preflight import run_preflight
from scripts.verify_release import (
    validate_commit,
    validate_version,
    verify_release,
)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate_application(application):
    require(
        application.is_dir() and not application.is_symlink(),
        "Invalid staged application",
    )

    for directory in ("src", "scripts", "orchestration", "dbt", "infra"):
        require(
            (application / directory).is_dir(),
            f"Missing application directory: {directory}",
        )

    require(
        (application / ".python-version").read_text().strip() == "3.14.4",
        "Staged Python version mismatch",
    )

    files = sorted(application.rglob("*.py"))

    require(bool(files), "No Python files found")

    for path in files:
        ast.parse(path.read_bytes(), filename=str(path))

    return len(files)


def validate_staged_runtime(application):
    """Validate trusted staged source before activation."""

    environment = os.environ.copy()
    environment.pop("PYTHONPATH", None)
    environment["PYTHONNOUSERSITE"] = "1"
    environment["PYTHONDONTWRITEBYTECODE"] = "1"

    # Execute the verified release's fixed runtime smoke module.
    subprocess.run(
        [
            sys.executable,
            "-m",
            "src.operations.smoke_check",
            "runtime",
        ],
        cwd=application,
        env=environment,
        check=True,
        timeout=60,
    )

    scanner = shutil.which("gitleaks")

    require(scanner is not None, "Gitleaks is unavailable")

    # Use the installed scanner with fixed arguments and no shell.
    subprocess.run(  # noqa: S603
        [
            scanner,
            "dir",
            str(application),
            "--redact=100",
            "--no-banner",
            "--no-color",
            "--ignore-gitleaks-allow",
            "--exit-code",
            "10",
        ],
        check=True,
        timeout=120,
    )


def release_identity(version, commit, digest):
    validate_version(version)
    validate_commit(commit)

    return {
        "version": version,
        "commit": commit,
        "sha256": digest,
    }


def application_path(root, identity):
    version = identity["version"]
    validate_version(version)

    return root / "releases" / version / f"energygrid-{version}"


def read_state(root):
    path = root / "deployment-state.json"

    require(not path.is_symlink(), "Unsafe deployment state")

    if not path.exists():
        return {"current": None, "previous": None}

    state = json.loads(path.read_text())

    require(
        isinstance(state, dict) and set(state) == {"current", "previous"},
        "Invalid deployment state",
    )

    for identity in state.values():
        if identity is not None:
            require(
                isinstance(identity, dict)
                and set(identity) == {"version", "commit", "sha256"},
                "Invalid release identity",
            )
            validate_version(identity["version"])
            validate_commit(identity["commit"])

    return state


def write_state(root, state):
    with tempfile.NamedTemporaryFile(
        mode="w",
        dir=root,
        prefix=".deployment-state-",
        delete=False,
    ) as file:
        pending = Path(file.name)
        json.dump(state, file, indent=2, sort_keys=True)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())

    try:
        os.replace(pending, root / "deployment-state.json")
    finally:
        pending.unlink(missing_ok=True)


def compare_applications(reference, deployed):
    def inventory(directory):
        require(
            directory.is_dir() and not directory.is_symlink(),
            "Invalid application directory",
        )

        result = {}

        for path in directory.rglob("*"):
            require(
                not path.is_symlink(),
                "Unexpected symbolic link",
            )

            if path.is_file():
                result[str(path.relative_to(directory))] = path.read_bytes()
            else:
                require(path.is_dir(), "Unexpected file type")

        return result

    require(
        inventory(reference) == inventory(deployed),
        "Rollback source integrity mismatch",
    )


def manage(mode, root, bundle, version, commit, approved):
    require(approved, "Explicit deployment approval required")

    preflight = run_preflight(bundle, version, commit, root)

    identity = release_identity(
        version,
        commit,
        preflight["artifact_sha256"],
    )

    lock_path = root / ".deployment.lock"

    require(not lock_path.is_symlink(), "Unsafe deployment lock")

    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

        state = read_state(root)

        releases = root / "releases"

        require(
            not releases.is_symlink(),
            "Unsafe releases directory",
        )

        releases.mkdir(mode=0o700, exist_ok=True)

        if mode == "deploy":
            target = releases / version

            require(
                not target.exists() and not target.is_symlink(),
                "Release already staged",
            )

            extracted = verify_release(bundle, version, commit, target)

            require(
                extracted["sha256"] == identity["sha256"],
                "Artifact changed after preflight",
            )

            application = application_path(root, identity)

            count = validate_application(application)

            new_state = {
                "current": identity,
                "previous": state["current"],
            }

        elif mode == "rollback":
            require(
                state["previous"] == identity,
                "Release is not the recorded rollback target",
            )

            application = application_path(root, identity)

            with tempfile.TemporaryDirectory(dir=root) as temporary:
                reference = Path(temporary) / "reference"

                extracted = verify_release(bundle, version, commit, reference)

                require(
                    extracted["sha256"] == identity["sha256"],
                    "Rollback artifact changed after preflight",
                )

                compare_applications(
                    reference / f"energygrid-{version}",
                    application,
                )

            count = validate_application(application)

            new_state = {
                "current": identity,
                "previous": state["current"],
            }

        else:
            raise ValueError("Unsupported deployment operation")

        validate_staged_runtime(application)

        write_state(root, new_state)

        return {
            "status": "PASSED",
            "operation": mode,
            "python_files_validated": count,
            "active_application": str(application),
            **new_state,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument("mode", choices=("deploy", "rollback"))
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--bundle", required=True, type=Path)
    parser.add_argument("--version", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--approve", action="store_true")

    args = parser.parse_args()

    try:
        result = manage(
            args.mode,
            args.root,
            args.bundle,
            args.version,
            args.commit,
            args.approve,
        )
    except (
        OSError,
        ValueError,
        RuntimeError,
        SyntaxError,
        subprocess.SubprocessError,
    ) as error:
        print(f"DEPLOYMENT FAILED: {error}")
        return 1

    print(json.dumps(result, indent=2, sort_keys=True))
    print("PASS: Controlled deployment operation")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
