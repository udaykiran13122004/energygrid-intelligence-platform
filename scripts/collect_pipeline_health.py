"""Read-only collection of operational pipeline health evidence."""

import argparse
import hashlib
import json

from pathlib import Path

from src.monitoring.pipeline_health import POLICIES
from src.operations.db import OpsDatabase


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    output = Path(args.output).expanduser()

    if output.exists():
        raise RuntimeError("Snapshot already exists.")

    db = OpsDatabase()

    if (
        db.config.host != "127.0.0.1"
        or db.config.port != 55480
        or db.config.database != "energygrid_ops"
    ):
        raise RuntimeError("Unexpected source database.")

    health = db.healthcheck()

    if (
        health["database_name"] != "energygrid_ops"
        or health["database_user"] != "energygrid_ops_app"
    ):
        raise RuntimeError("Unexpected source identity.")

    with db.transaction() as conn:

        conn.execute(
            "SET TRANSACTION ISOLATION LEVEL "
            "REPEATABLE READ READ ONLY"
        )

        now = conn.execute(
            "SELECT CURRENT_TIMESTAMP AS observed_at"
        ).fetchone()["observed_at"]

        rows = conn.execute(
            """
            SELECT DISTINCT ON (
                r.pipeline_key, r.trigger_type
            )
                r.pipeline_key,
                r.run_id,
                r.trigger_type,
                r.status,
                r.created_at,
                r.started_at,
                r.finished_at
            FROM ops.pipeline_runs r
            JOIN ops.pipeline_registry p
              ON p.pipeline_key = r.pipeline_key
            WHERE p.is_enabled = TRUE
            ORDER BY
                r.pipeline_key,
                r.trigger_type,
                r.created_at DESC,
                r.run_id DESC
            """
        ).fetchall()

        records = []

        for row in rows:

            if row["pipeline_key"] not in POLICIES:
                continue

            record = dict(row)

            tasks = conn.execute(
                """
                SELECT DISTINCT ON (task_key)
                    task_key,
                    status
                FROM ops.task_attempts
                WHERE run_id = %s
                ORDER BY task_key, attempt_number DESC
                """,
                (row["run_id"],),
            ).fetchall()

            record["latest_task_statuses"] = [
                task["status"] for task in tasks
            ]

            records.append(record)

    payload = {
        "source_database": health["database_name"],
        "observed_at": now,
        "runs": records,
    }

    content = json.dumps(
        payload,
        default=str,
        sort_keys=True,
        indent=2,
    ).encode()

    output.parent.mkdir(parents=True, exist_ok=True)

    with output.open("xb") as stream:
        stream.write(content)

    print("===== PIPELINE HEALTH SNAPSHOT =====")
    print("Source:", health["database_name"])
    print("Observation time:", now)
    print("Runs collected:", len(records))

    for record in records:

        print(
            record["pipeline_key"],
            record["trigger_type"],
            record["status"],
            record["run_id"],
        )

    print("Snapshot SHA256:", hashlib.sha256(content).hexdigest())
    print("Snapshot:", output)
    print("COLLECTION STATUS: PASSED")


if __name__ == "__main__":
    main()
