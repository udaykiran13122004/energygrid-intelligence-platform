"""Analyze dbt test execution artifacts for monitoring."""

import json

from collections import Counter
from datetime import datetime
from uuid import UUID

from src.monitoring.rules import numeric_value


VALID_STATUSES = {
    "pass", "fail", "warn", "error", "skipped",
}


def analyze_dbt_results(
    manifest,
    results,
    transfer_run_id,
):

    invocation = manifest["metadata"]["invocation_id"]

    if invocation != results["metadata"]["invocation_id"]:
        raise ValueError("dbt invocation identity mismatch.")

    UUID(invocation)

    arguments = results.get("args", {})

    if arguments.get("which", "test") != "test":
        raise ValueError("Expected a dbt test invocation.")

    variables = arguments.get("vars", {})

    if isinstance(variables, str):
        variables = json.loads(variables)

    if (
        not isinstance(variables, dict)
        or variables.get("transfer_run_id") != transfer_run_id
    ):
        raise ValueError("dbt transfer identity mismatch.")

    expected = {
        key
        for key, node in manifest["nodes"].items()
        if node["resource_type"] == "test"
        and node.get("config", {}).get("enabled", True)
    }

    if not expected:
        raise ValueError("No expected data quality tests.")

    executed = {}

    for row in results["results"]:

        unique_id = row["unique_id"]

        if unique_id in executed:
            raise ValueError("Duplicate dbt execution result.")

        if unique_id not in expected:
            raise ValueError("Unexpected dbt test result.")

        if row["status"] not in VALID_STATUSES:
            raise ValueError("Unsupported dbt test status.")

        duration = row.get("execution_time")

        if duration is not None:

            duration = numeric_value(duration)

            if duration < 0:
                raise ValueError("Negative test execution time.")

        executed[unique_id] = {
            "status": row["status"],
            "execution_time": duration,
        }

    counts = Counter(
        row["status"]
        for row in executed.values()
    )

    observed_at = datetime.fromisoformat(
        results["metadata"]["generated_at"]
    )

    if observed_at.utcoffset() is None:
        raise ValueError("Timezone-aware artifact time required.")

    elapsed = numeric_value(results["elapsed_time"])

    if elapsed < 0:
        raise ValueError("Negative invocation duration.")

    tests = []

    for unique_id in sorted(expected):

        row = executed.get(unique_id)

        tests.append({
            "unique_id": unique_id,
            "status": row["status"] if row else "missing",
            "non_pass": (
                None if row is None
                else int(row["status"] != "pass")
            ),
            "execution_time": (
                row["execution_time"] if row else None
            ),
        })

    return {
        "invocation_id": invocation,
        "observed_at": observed_at,
        "expected_count": len(expected),
        "executed_count": len(executed),
        "missing_count": len(expected - set(executed)),
        "non_pass_count": sum(
            count for status, count in counts.items()
            if status != "pass"
        ),
        "status_counts": dict(counts),
        "elapsed_seconds": elapsed,
        "tests": tests,
    }
