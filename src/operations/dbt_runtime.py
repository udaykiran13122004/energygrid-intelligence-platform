"""Auditable dbt execution and artifact reconciliation."""

import json
import re
import subprocess

from collections import Counter
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DBT_WRAPPER = PROJECT_ROOT / "infra/dbt/dbt.sh"

DEFAULT_TRANSFER_RUN_ID = (
    "7f1f9758b5f2473ca577c0727bf23eb2"
)

TRANSFER_PATTERN = re.compile(
    r"TRANSFER VALIDATION PASSED"
    r" \| transfer_run_id=([0-9a-f]{32})"
    r" \| datasets=(\d+)"
    r" \| files=(\d+)"
    r" \| records=(\d+)"
)


class DbtExecutionError(RuntimeError):
    pass


def validate_transfer_id(transfer_run_id):

    if (
        not isinstance(transfer_run_id, str)
        or not re.fullmatch(
            r"[0-9a-f]{32}", transfer_run_id
        )
    ):
        raise ValueError("Invalid transfer run identifier.")

    return transfer_run_id


def execute_dbt(stage, transfer_run_id, directory):

    validate_transfer_id(transfer_run_id)

    stages = {
        "validate_transfer": [
            "run-operation",
            "validate_transfer_run",
        ],
        "build": ["build"],
    }

    if stage not in stages:
        raise ValueError("Unsupported dbt execution stage.")

    directory = Path(directory).resolve()

    # Never reuse artifacts from an older execution attempt.
    directory.mkdir(
        parents=True,
        mode=0o700,
        exist_ok=False,
    )

    console_path = directory / "console.log"

    command = [
        str(DBT_WRAPPER),
        *stages[stage],
        "--target", "dev",
        "--no-partial-parse",
        "--target-path", str(directory / "target"),
        "--log-path", str(directory / "logs"),
        "--vars", json.dumps({
            "transfer_run_id": transfer_run_id,
        }),
    ]

    timeout = (
        180 if stage == "validate_transfer" else 900
    )

    print(f"Starting dbt stage: {stage}", flush=True)

    with console_path.open(
        "x", encoding="utf-8"
    ) as output:

        console_path.chmod(0o600)

        try:

            completed = subprocess.run(
                command,
                cwd=PROJECT_ROOT,
                stdout=output,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                timeout=timeout,
                check=False,
            )

        except subprocess.TimeoutExpired:

            raise DbtExecutionError(
                f"dbt stage timed out: {stage}"
            ) from None

    if completed.returncode != 0:

        raise DbtExecutionError(
            f"dbt stage failed: {stage}; "
            f"exit code: {completed.returncode}"
        )

    print(f"PASSED: dbt stage {stage}", flush=True)

    return directory


def validate_transfer_output(directory, transfer_run_id):

    validate_transfer_id(transfer_run_id)

    path = Path(directory) / "console.log"

    matches = TRANSFER_PATTERN.findall(
        path.read_text(encoding="utf-8")
    )

    if len(matches) != 1:

        raise DbtExecutionError(
            "Expected exactly one transfer validation result."
        )

    actual_id, datasets, files, records = matches[0]

    metrics = {
        "datasets": int(datasets),
        "files": int(files),
        "records": int(records),
    }

    if actual_id != transfer_run_id:

        raise DbtExecutionError(
            "Transfer run identifier mismatch."
        )

    if (
        metrics["datasets"] != 4
        or metrics["files"] <= 0
        or metrics["records"] <= 0
    ):

        raise DbtExecutionError(
            "Invalid transfer reconciliation metrics."
        )

    return metrics


def read_json_artifact(path):

    if not path.is_file() or path.is_symlink():

        raise DbtExecutionError(
            f"Missing or invalid artifact: {path.name}"
        )

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def validate_build_artifacts(directory, transfer_run_id):

    validate_transfer_id(transfer_run_id)

    target = Path(directory) / "target"

    manifest = read_json_artifact(
        target / "manifest.json"
    )

    results = read_json_artifact(
        target / "run_results.json"
    )

    manifest_id = manifest["metadata"].get(
        "invocation_id"
    )

    results_id = results["metadata"].get(
        "invocation_id"
    )

    if not manifest_id or manifest_id != results_id:

        raise DbtExecutionError(
            "Artifact invocation identity mismatch."
        )

    arguments = results.get("args", {})

    variables = arguments.get("vars", {})

    if isinstance(variables, str):
        variables = json.loads(variables)

    if (
        not isinstance(variables, dict)
        or variables.get("transfer_run_id")
        != transfer_run_id
    ):

        raise DbtExecutionError(
            "Build transfer identifier mismatch."
        )

    expected = {}

    for unique_id, node in manifest["nodes"].items():

        resource = node["resource_type"]

        if resource not in {
            "model", "snapshot", "seed", "test"
        }:
            continue

        config = node.get("config", {})

        if not config.get("enabled", True):
            continue

        if config.get("materialized") == "ephemeral":
            continue

        expected[unique_id] = resource

    for unique_id, node in manifest.get(
        "unit_tests", {}
    ).items():

        if node.get("config", {}).get("enabled", True):

            expected[unique_id] = "unit_test"

    expected_counts = Counter(expected.values())

    if (
        expected_counts["model"] == 0
        or expected_counts["test"] == 0
    ):

        raise DbtExecutionError(
            "Expected models and tests are missing."
        )

    executed = results.get("results", [])

    executed_ids = [
        item["unique_id"]
        for item in executed
    ]

    if len(executed_ids) != len(set(executed_ids)):

        raise DbtExecutionError(
            "Duplicate dbt execution results."
        )

    if set(executed_ids) != set(expected):

        raise DbtExecutionError(
            "Manifest and execution coverage mismatch."
        )

    status_counts = Counter()

    for item in executed:

        resource = expected[item["unique_id"]]

        status = item["status"]

        required_status = (
            "pass"
            if resource in {"test", "unit_test"}
            else "success"
        )

        if status != required_status:

            raise DbtExecutionError(
                f"Unsuccessful dbt operation: "
                f"{item['unique_id']} ({status})"
            )

        status_counts[status] += 1

    return {
        "invocation_id": results_id,
        "total_operations": len(executed),
        "resource_counts": dict(expected_counts),
        "status_counts": dict(status_counts),
    }
