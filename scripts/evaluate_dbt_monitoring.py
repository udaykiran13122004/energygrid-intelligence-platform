"""Persist dbt test monitoring evidence with replay verification."""

import argparse
import hashlib
import json

from collections import Counter
from pathlib import Path

from src.monitoring.dbt_quality import analyze_dbt_results

from src.monitoring.metrics import (
    MetricStore,
    evaluate_measurement,
)

from src.monitoring.store import (
    MonitoringStore,
    MonitoringConflictError,
)

from src.operations.db import OpsDatabase


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--artifact-dir", required=True)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--results-sha256", required=True)
    parser.add_argument("--transfer-run-id", required=True)

    args = parser.parse_args()

    root = Path(args.artifact_dir)

    manifest_bytes = (root / "manifest.json").read_bytes()
    results_bytes = (root / "run_results.json").read_bytes()

    manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
    results_hash = hashlib.sha256(results_bytes).hexdigest()

    if manifest_hash != args.manifest_sha256:
        raise RuntimeError("Manifest checksum mismatch.")

    if results_hash != args.results_sha256:
        raise RuntimeError("Results checksum mismatch.")

    report = analyze_dbt_results(
        json.loads(manifest_bytes),
        json.loads(results_bytes),
        args.transfer_run_id,
    )

    invocation = report["invocation_id"]

    prefix = f"dbt:{invocation}:"

    evidence_key = (
        f"{prefix}{manifest_hash}:{results_hash}"
    )

    observed_at = report["observed_at"]

    db = OpsDatabase()

    if (
        db.config.host != "127.0.0.1"
        or db.config.port != 55432
        or db.config.database != "energygrid_ops_test"
    ):
        raise RuntimeError("Isolated test database required.")

    health = db.healthcheck()

    if (
        health["database_name"] != "energygrid_ops_test"
        or health["database_user"] != "energygrid_ops_app"
    ):
        raise RuntimeError("Unexpected database identity.")

    def persist():

        evaluations = []
        metric_created_count = 0

        with db.transaction() as conn:

            conn.execute(
                """
                SELECT pg_advisory_xact_lock(
                    hashtextextended(%s, 0)
                )
                """,
                (prefix,),
            )

            conflict = conn.execute(
                """
                SELECT 1
                FROM monitoring.evaluations
                WHERE rule_key = 'dbt.full_test.coverage_missing'
                  AND evidence_key LIKE %s
                  AND evidence_key <> %s
                LIMIT 1
                """,
                (prefix + "%", evidence_key),
            ).fetchone()

            if conflict is not None:
                raise MonitoringConflictError(
                    "Conflicting artifacts for dbt invocation."
                )

            store = MonitoringStore(conn)
            metrics = MetricStore(conn)

            def evaluate(target, metric, value):

                nonlocal metric_created_count

                key = f"{target}.{metric}"

                store.register_rule(
                    key,
                    1,
                    target,
                    "DBT_TEST",
                    "ERROR",
                    {
                        "metric_key": metric,
                        "operator": "eq",
                        "threshold": 0,
                        "unit": "count",
                    },
                )

                result = evaluate_measurement(
                    conn,
                    key,
                    1,
                    evidence_key,
                    "DBT",
                    observed_at,
                    value,
                    "count",
                )

                evaluations.append(result)

                metric_created_count += int(
                    result["sample_created"]
                )

            def sample(target, metric, value, unit):

                nonlocal metric_created_count

                _, created = metrics.record(
                    target,
                    metric,
                    evidence_key,
                    value,
                    unit,
                    observed_at,
                )

                metric_created_count += int(created)

            evaluate(
                "dbt.full_test",
                "coverage_missing",
                report["missing_count"],
            )

            evaluate(
                "dbt.full_test",
                "non_pass_count",
                report["non_pass_count"],
            )

            for test in report["tests"]:

                target = "dbt." + test["unique_id"]

                evaluate(
                    target, "non_pass", test["non_pass"]
                )

                if test["execution_time"] is not None:

                    sample(
                        target,
                        "execution_seconds",
                        test["execution_time"],
                        "seconds",
                    )

            status_counts = report["status_counts"]

            summary = {
                "expected_tests": report["expected_count"],
                "executed_tests": report["executed_count"],
                "passed_tests": status_counts.get("pass", 0),
                "failed_tests": status_counts.get("fail", 0),
                "warning_tests": status_counts.get("warn", 0),
                "error_tests": status_counts.get("error", 0),
                "skipped_tests": status_counts.get("skipped", 0),
            }

            for metric, value in summary.items():

                sample(
                    "dbt.full_test", metric, value, "count"
                )

            sample(
                "dbt.full_test",
                "elapsed_seconds",
                report["elapsed_seconds"],
                "seconds",
            )

        return evaluations, metric_created_count

    first, new_metrics = persist()

    replay, replay_metrics = persist()

    if len(first) != len(replay):
        raise RuntimeError("Evaluation replay coverage mismatch.")

    for original, repeated in zip(first, replay):

        if (
            original["evaluation"]["evaluation_id"]
            != repeated["evaluation"]["evaluation_id"]
            or repeated["evaluation_created"]
        ):
            raise RuntimeError("Evaluation replay mismatch.")

    if replay_metrics != 0:
        raise RuntimeError("Duplicate metric samples on replay.")

    counts = Counter(
        result["evaluation"]["result"]
        for result in first
    )

    print("===== DBT MONITORING EVIDENCE =====")
    print("Invocation:", invocation)
    print("Expected tests:", report["expected_count"])
    print("Executed tests:", report["executed_count"])
    print("Test statuses:", report["status_counts"])
    print("Elapsed seconds:", report["elapsed_seconds"])
    print("Quality evaluations:", len(first))
    print("New evaluations:", sum(
        result["evaluation_created"] for result in first
    ))
    print("New metric samples:", new_metrics)

    for status in ("PASSED", "FAILED", "UNKNOWN", "ERROR"):
        print(status + ":", counts[status])

    print("Replay new evaluations: 0")
    print("Replay new metric samples: 0")

    if counts["PASSED"] != len(first):
        raise RuntimeError(
            "One or more dbt tests require investigation."
        )

    print("FINAL STATUS: PASSED")


if __name__ == "__main__":
    main()
