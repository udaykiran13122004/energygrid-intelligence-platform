"""Persist live Snowflake monitoring evidence in the test database."""

import argparse
import hashlib
import json

from collections import Counter
from datetime import datetime
from pathlib import Path

from src.monitoring.snowflake_quality import (
    read_contract,
    build_checks,
)

from src.monitoring.store import MonitoringStore
from src.monitoring.metrics import evaluate_measurement
from src.operations.db import OpsDatabase


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()

    content = Path(args.snapshot).read_bytes()

    snapshot_hash = hashlib.sha256(content).hexdigest()

    if snapshot_hash != args.sha256:
        raise RuntimeError("Snapshot checksum mismatch.")

    snapshot = json.loads(content)

    root = Path(__file__).resolve().parents[1]

    contract_file = (
        root / "sql/snowflake/milestone_12/"
        "02_incremental_landing_tables.sql"
    )

    contract_content = contract_file.read_bytes()

    contract_hash = hashlib.sha256(
        contract_content
    ).hexdigest()

    checks = build_checks(
        snapshot,
        read_contract(contract_content.decode()),
    )

    if len(checks) != 36:
        raise RuntimeError("Unexpected quality rule count.")

    evidence_key = (
        f"{snapshot['RUN_ID']}:"
        f"{snapshot_hash}:{contract_hash}"
    )

    observed_at = datetime.fromisoformat(
        snapshot["COLLECTED_AT"]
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

            for check in checks:

                store.register_rule(
                    check["rule_key"],
                    1,
                    check["target_key"],
                    check["category"],
                    "ERROR",
                    check["settings"],
                )

                result = evaluate_measurement(
                    conn,
                    check["rule_key"],
                    1,
                    evidence_key,
                    "SNOWFLAKE",
                    observed_at,
                    check["value"],
                    check["settings"]["unit"],
                )

                results.append(result)

        return results

    first = persist()
    replay = persist()

    print("===== LIVE MONITORING RESULTS =====")

    for result in first:

        row = result["evaluation"]

        print(
            row["rule_key"],
            row["result"],
            row["observed_value"],
        )

    for original, repeated in zip(first, replay):

        if (
            original["evaluation"]["evaluation_id"]
            != repeated["evaluation"]["evaluation_id"]
            or repeated["evaluation_created"]
            or repeated["sample_created"]
        ):
            raise RuntimeError("Monitoring replay is not idempotent.")

    counts = Counter(
        result["evaluation"]["result"]
        for result in first
    )

    print("\n===== PERSISTENCE SUMMARY =====")
    print("Database:", health["database_name"])
    print("Snapshot SHA256:", snapshot_hash)
    print("Contract SHA256:", contract_hash)
    print("Evaluations:", len(first))
    print("New evaluations:", sum(
        result["evaluation_created"] for result in first
    ))
    print("New metric samples:", sum(
        result["sample_created"] for result in first
    ))

    for status in ("PASSED", "FAILED", "UNKNOWN", "ERROR"):
        print(status + ":", counts[status])

    print("Replay new evaluations: 0")
    print("Replay new metric samples: 0")

    if counts["PASSED"] != len(checks):
        raise RuntimeError(
            "One or more monitoring rules require investigation."
        )

    print("FINAL STATUS: PASSED")


if __name__ == "__main__":
    main()
