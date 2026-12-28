"""Audited Snowflake and dbt transformation workflow."""

from datetime import timedelta
from pathlib import Path
from shlex import quote

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_ROOT = Path(__file__).resolve().parents[2]

PROJECT_PYTHON = quote(
    str(PROJECT_ROOT / ".venv/bin/python")
)

TASK_ENVIRONMENT = {
    "HOME": str(Path.home()),
    "PATH": "/usr/local/bin:/usr/bin:/bin",
    "PYTHONNOUSERSITE": "1",
    "PYTHONUNBUFFERED": "1",
    "ENERGYGRID_AIRFLOW_RUN_ID": "{{ run_id }}",
    "ENERGYGRID_AIRFLOW_TRY_NUMBER": "{{ ti.try_number }}",
}


with DAG(

    dag_id="energygrid_dbt_transformation",

    description=(
        "Validate Snowflake transfers, execute dbt "
        "transformations and reconcile execution artifacts."
    ),

    start_date=pendulum.datetime(
        2026, 1, 1, tz="UTC"
    ),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    max_active_tasks=1,

    is_paused_upon_creation=True,

    default_args={
        "owner": "energygrid",
        "retries": 0,
        "execution_timeout": timedelta(minutes=17),
    },

    tags=[
        "energygrid",
        "milestone-11",
        "dbt",
        "snowflake",
        "audit",
    ],

) as dag:

    def tracked_task(task_id, stage):

        return BashOperator(

            task_id=task_id,

            bash_command=(
                f"{PROJECT_PYTHON} "
                f"-m src.operations.dbt_pipeline {stage}"
            ),

            cwd=str(PROJECT_ROOT),

            env=TASK_ENVIRONMENT,

            append_env=False,

            do_xcom_push=False,

            skip_on_exit_code=None,

        )

    initialize = tracked_task(
        "initialize_transformation_run",
        "initialize",
    )

    validate_transfer = tracked_task(
        "validate_snowflake_transfer",
        "validate_transfer",
    )

    execute_build = tracked_task(
        "execute_dbt_build",
        "build",
    )

    verify_artifacts = tracked_task(
        "verify_dbt_artifacts",
        "verify_artifacts",
    )

    finalize = tracked_task(
        "finalize_transformation_run",
        "finalize",
    )

    (
        initialize
        >> validate_transfer
        >> execute_build
        >> verify_artifacts
        >> finalize
    )
