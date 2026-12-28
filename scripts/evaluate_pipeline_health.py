"""Persist operational health evaluations in the test database."""

import argparse
import hashlib
import json

from collections import Counter
from datetime import datetime
from pathlib import Path

from src.monitoring.pipeline_health import build_pipeline_checks
from src.monitoring.metrics import evaluate_measurement
from src.monitoring.store import MonitoringStore
from src.operations.db import OpsDatabase


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()

    content = Path(args.snapshot).read_bytes()

    digest = hashlib.sha256(content).hexdigest()

    if digest != args.sha256:
        raise RuntimeError("Health snapshot checksum mismatch.")

    snapshot = json.loads(content)

    if snapshot["source_database"] != "energygrid_ops":
        raise RuntimeError("Incorrect source database.")

    observed_at = datetime.fromisoformat(
        snapshot["observed_at"]
    )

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

        results = []

        with db.transaction() as conn:

            store = MonitoringStore(conn)

            for record in snapshot["runs"]:

                run = dict(record)

                for key in (
                    "created_at", "started_at", "finished_at"
                ):

                    if run[key] is not None:
                        run[key] = datetime.fromisoformat(
                            run[key]
                        )

                checks = build_pipeline_checks(
                    run, observed_at
                )

                evidence = (
                    f"ops-main:{run['run_id']}:{digest}"
                )

                for check in checks:

                    store.register_rule(
                        check["rule_key"],
                        1,
                        check["target_key"],
                        "PIPELINE_SLA",
                        check["severity"],
                        check["settings"],
                    )

                    result = evaluate_measurement(
                        conn,
                        check["rule_key"],
                        1,
                        evidence,
                        "POSTGRESQL_OPS_MAIN",
                        observed_at,
                        check["value"],
                        check["settings"]["unit"],
                    )

                    results.append(result)

        return results

    first = persist()
    replay = persist()

    if len(first) != len(replay):
        raise RuntimeError("Pipeline evaluation replay mismatch.")

    for original, repeated in zip(first, replay):

        if (
            original["evaluation"]["evaluation_id"]
            != repeated["evaluation"]["evaluation_id"]
            or repeated["evaluation_created"]
            or repeated["sample_created"]
        ):
            raise RuntimeError("Monitoring replay failed.")

    counts = Counter(
        row["evaluation"]["result"]
        for row in first
    )

    print("===== PIPELINE HEALTH EVALUATIONS =====")

    for item in first:

        row = item["evaluation"]

        print(
            row["rule_key"],
            row["result"],
            row["observed_value"],
        )

    print("\n===== PERSISTENCE SUMMARY =====")
    print("Quality evaluations:", len(first))

    for status in ("PASSED", "FAILED", "UNKNOWN", "ERROR"):
        print(status + ":", counts[status])

    print("Replay new evaluations: 0")
    print("Replay new metric samples: 0")
    print("MONITORING EXECUTION: PASSED")

    if counts["FAILED"] or counts["UNKNOWN"] or counts["ERROR"]:
        print("PIPELINE HEALTH: REVIEW REQUIRED")
    else:
        print("PIPELINE HEALTH: PASSED")


if __name__ == "__main__":
    main()
