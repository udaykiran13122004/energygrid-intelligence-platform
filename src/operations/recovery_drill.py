"""Controlled interruption drill for the test database."""

import os

from src.operations.config import OpsDatabaseConfig
from src.operations.db import OpsDatabase
from src.operations.orchestration import TrackedPipeline
from src.operations.tasks import TaskAttemptStore


PIPELINE_KEY = "energygrid_recovery_drill"


def main():

    config = OpsDatabaseConfig.from_env()

    if (
        config.database != "energygrid_ops_test"
        or config.host != "127.0.0.1"
        or config.port != 55480
    ):

        raise RuntimeError(
            "Recovery drill requires the isolated test database."
        )

    external_run_id = os.environ.get(
        "ENERGYGRID_AIRFLOW_RUN_ID",
        "",
    ).strip()

    if not external_run_id:

        raise RuntimeError(
            "Airflow execution identifier is required."
        )

    db = OpsDatabase(config)

    pipeline = TrackedPipeline(db)

    run_id = pipeline.begin_run(
        pipeline_key=PIPELINE_KEY,
        pipeline_name="EnergyGrid Recovery Drill",
        external_run_id=external_run_id,
        description="Controlled interrupted execution simulation",
    )

    with db.transaction() as conn:

        store = TaskAttemptStore(conn)

        attempt, created = store.start_attempt(
            run_id=run_id,
            task_key="simulate_interruption",
            attempt_number=1,
        )

        if not created:

            raise RuntimeError(
                "Recovery drill attempt already exists."
            )

    print("===== CONTROLLED FAILURE DRILL =====", flush=True)

    print("Database:", config.database, flush=True)

    print("Operational run ID:", run_id, flush=True)

    print(
        "Task attempt ID:",
        attempt["task_attempt_id"],
        flush=True,
    )

    print(
        "SIMULATION: Leaving operational task unfinished.",
        flush=True,
    )

    print(
        "SIMULATION: Exiting with expected failure code 42.",
        flush=True,
    )

    raise SystemExit(42)


if __name__ == "__main__":

    main()
