"""Reconcile an explicitly confirmed test-only recovery drill."""

import argparse
import subprocess

from src.operations.config import OpsDatabaseConfig
from src.operations.db import OpsDatabase

from src.operations.airflow_evidence import (
    read_airflow_evidence,
    is_terminal_failure,
)

from src.operations.recovery import (
    reconcile_confirmed_failure,
)


PIPELINE_KEY = "energygrid_recovery_drill"


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--run-id", required=True)

    parser.add_argument(
        "--confirm-exit-42",
        action="store_true",
    )

    args = parser.parse_args()

    config = OpsDatabaseConfig.from_env()

    if (
        config.database != "energygrid_ops_test"
        or config.host != "127.0.0.1"
        or config.port != 55432
    ):

        raise RuntimeError(
            "Recovery drill requires the isolated test database."
        )

    db = OpsDatabase(config)

    with db.transaction() as conn:

        run = conn.execute(
            """
            SELECT *
            FROM ops.pipeline_runs
            WHERE run_id = %s::UUID
              AND pipeline_key = %s
            """,
            (args.run_id, PIPELINE_KEY),
        ).fetchone()

    if run is None:

        raise RuntimeError("Recovery drill run not found.")

    evidence = read_airflow_evidence(
        PIPELINE_KEY,
        run["external_run_id"],
    )

    print("===== RECOVERY EVIDENCE =====")

    print("Test database:", config.database)
    print("Operational status:", run["status"])
    print("Airflow status:", evidence["state"])
    print("Airflow tasks:", evidence["tasks"])

    if not is_terminal_failure(evidence):

        raise RuntimeError(
            "Airflow terminal failure evidence unavailable."
        )

    if len(evidence["tasks"]) != 1:

        raise RuntimeError("Unexpected recovery drill tasks.")

    task = evidence["tasks"][0]

    if (
        task["task_id"] != "simulate_interruption"
        or task["state"] != "failed"
        or task["try_number"] != 1
    ):

        raise RuntimeError(
            "Unexpected diagnostic task execution."
        )

    print("PASSED: Airflow terminal failure evidence")

    if not args.confirm_exit_42:

        print("READ-ONLY PREVIEW: No recovery performed.")
        return

    process = subprocess.run(
        [
            "pgrep",
            "-f",
            "[s]rc[.]operations[.]recovery_drill",
        ],
        capture_output=True,
        text=True,
    )

    if process.returncode != 1:

        raise RuntimeError(
            "Drill process may still be active "
            "or process verification failed."
        )

    print("PASSED: No matching drill process observed")

    changed = reconcile_confirmed_failure(
        db,
        run["run_id"],
        run["external_run_id"],
        airflow_state=evidence["state"],
        worker_stopped=True,
    )

    print("Recovery applied:", changed)

    print("FINAL STATUS: PASSED")


if __name__ == "__main__":

    main()
