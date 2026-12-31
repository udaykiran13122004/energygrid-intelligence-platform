"""Test-only Airflow monitoring orchestration."""

import argparse
import hashlib
import json
import os
import subprocess
import sys

from collections import Counter
from pathlib import Path

from src.monitoring.alerts import AlertEngine
from src.operations.db import OpsDatabase


ROOT = Path(__file__).resolve().parents[2]

SOURCES = (
    "SNOWFLAKE",
    "DBT",
    "POSTGRESQL_OPS_MAIN",
)


def test_database():

    os.environ["ENERGYGRID_OPS_DATABASE"] = (
        "energygrid_ops_test"
    )

    db = OpsDatabase()

    if (
        db.config.host != "127.0.0.1"
        or db.config.port != 55480
        or db.config.database != "energygrid_ops_test"
    ):
        raise RuntimeError("Isolated database required.")

    health = db.healthcheck()

    if (
        health["database_name"] != "energygrid_ops_test"
        or health["database_user"] != "energygrid_ops_app"
    ):
        raise RuntimeError("Unexpected database identity.")

    return db


def run_module(module, database, arguments):

    environment = os.environ.copy()

    environment["ENERGYGRID_OPS_DATABASE"] = database

    subprocess.run(
        [
            sys.executable,
            "-m",
            module,
            *arguments,
        ],
        cwd=ROOT,
        env=environment,
        check=True,
        timeout=120,
    )


def verify_snapshot(directory):

    snapshot = directory / "snapshot.json"
    checksum = directory / "snapshot.sha256"

    digest = hashlib.sha256(
        snapshot.read_bytes()
    ).hexdigest()

    if digest != checksum.read_text().strip():
        raise RuntimeError("Monitoring snapshot checksum mismatch.")

    return snapshot, digest


def collect(directory):

    directory.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700,
    )

    snapshot = directory / "snapshot.json"
    checksum = directory / "snapshot.sha256"

    if snapshot.exists() or checksum.exists():

        verify_snapshot(directory)

        print("Existing verified snapshot reused.")

        return

    run_module(
        "scripts.collect_pipeline_health",
        "energygrid_ops",
        ["--output", str(snapshot)],
    )

    digest = hashlib.sha256(
        snapshot.read_bytes()
    ).hexdigest()

    with checksum.open("x") as stream:
        stream.write(digest + "\n")

    print("COLLECTION TASK: PASSED")


def evaluate(directory):

    snapshot, digest = verify_snapshot(directory)

    run_module(
        "scripts.evaluate_pipeline_health",
        "energygrid_ops_test",
        [
            "--snapshot", str(snapshot),
            "--sha256", digest,
        ],
    )


def synchronize(directory):

    verify_snapshot(directory)

    db = test_database()

    actions = Counter()

    with db.transaction() as conn:

        rows = conn.execute(
            """
            WITH latest_rules AS (
                SELECT DISTINCT ON (rule_key)
                    rule_key, rule_version, is_enabled
                FROM monitoring.rules
                ORDER BY rule_key, rule_version DESC
            ),
            latest_evaluations AS (
                SELECT DISTINCT ON (
                    e.rule_key, e.rule_version
                )
                    e.*
                FROM monitoring.evaluations e
                JOIN latest_rules r
                  ON r.rule_key = e.rule_key
                 AND r.rule_version = e.rule_version
                WHERE r.is_enabled = TRUE
                ORDER BY
                    e.rule_key,
                    e.rule_version,
                    e.observed_at DESC,
                    e.recorded_at DESC,
                    e.evaluation_id DESC
            )
            SELECT e.evaluation_id
            FROM latest_evaluations e
            WHERE e.source_system = ANY(%s)
              AND (
                  e.result IN ('FAILED', 'ERROR')
                  OR EXISTS (
                      SELECT 1
                      FROM monitoring.incidents i
                      WHERE i.rule_key = e.rule_key
                        AND i.rule_version = e.rule_version
                        AND i.status IN ('OPEN', 'ACKNOWLEDGED')
                  )
              )
            ORDER BY e.rule_key, e.rule_version
            """,
            (list(SOURCES),),
        ).fetchall()

        engine = AlertEngine(conn)

        for row in rows:

            outcome = engine.process_evaluation(
                row["evaluation_id"]
            )

            actions[outcome["action"]] += 1

            print(
                "Alert action:",
                outcome["action"],
                outcome["incident_id"],
                "new alert:", outcome["alert_created"],
            )

    print("Alert synchronization:", dict(actions))
    print("SYNCHRONIZATION TASK: PASSED")


def summarize(directory):

    snapshot_path, digest = verify_snapshot(directory)

    snapshot = json.loads(snapshot_path.read_bytes())

    expected = 4 * len(snapshot["runs"])

    db = test_database()

    with db.transaction() as conn:

        conn.execute("SET TRANSACTION READ ONLY")

        rows = conn.execute(
            """
            SELECT
                result,
                COUNT(*) AS total
            FROM monitoring.evaluations
            WHERE source_system = 'POSTGRESQL_OPS_MAIN'
              AND evidence_key LIKE %s
            GROUP BY result
            ORDER BY result
            """,
            ("%:" + digest,),
        ).fetchall()

    counts = {
        row["result"]: row["total"]
        for row in rows
    }

    actual = sum(counts.values())

    if actual != expected:
        raise RuntimeError("Monitoring evaluation coverage mismatch.")

    print("===== AIRFLOW MONITORING SUMMARY =====")

    print("Expected evaluations:", expected)
    print("Recorded evaluations:", actual)
    print("Quality statuses:", counts)

    print("MONITORING DAG EXECUTION: PASSED")

    if (
        counts.get("FAILED", 0)
        or counts.get("UNKNOWN", 0)
        or counts.get("ERROR", 0)
    ):
        print("PIPELINE HEALTH: REVIEW REQUIRED")

    else:
        print("PIPELINE HEALTH: PASSED")


def main():

    os.umask(0o077)

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "stage",
        choices=[
            "collect",
            "evaluate",
            "synchronize",
            "summarize",
        ],
    )

    args = parser.parse_args()

    run_id = os.environ.get("ENERGYGRID_AIRFLOW_RUN_ID")

    if not run_id:
        raise RuntimeError("Airflow run identity required.")

    run_key = hashlib.sha256(
        run_id.encode()
    ).hexdigest()

    directory = (
        Path.home()
        / ".local/share/energygrid-incremental"
        / "monitoring"
        / "airflow"
        / run_key
    )

    stages = {
        "collect": collect,
        "evaluate": evaluate,
        "synchronize": synchronize,
        "summarize": summarize,
    }

    stages[args.stage](directory)


if __name__ == "__main__":
    main()
