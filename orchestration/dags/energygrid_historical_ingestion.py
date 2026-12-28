"""EnergyGrid historical ingestion orchestration DAG."""

from datetime import timedelta
from pathlib import Path
from shlex import quote

import pendulum

from airflow.sdk import DAG

from airflow.providers.standard.operators.bash import BashOperator


PROJECT_ROOT = Path(__file__).resolve().parents[2]

PROJECT_PYTHON = quote(
    str(PROJECT_ROOT / ".venv" / "bin" / "python")
)

TASK_ENVIRONMENT = {
    "HOME": str(Path.home()),
    "PATH": "/usr/local/bin:/usr/bin:/bin",
    "PYTHONNOUSERSITE": "1",
    "PYTHONUNBUFFERED": "1",
    "ENERGYGRID_AIRFLOW_RUN_ID": "{{ run_id }}",
    "ENERGYGRID_AIRFLOW_TRY_NUMBER": "{{ ti.try_number }}",
    "ENERGYGRID_HISTORICAL_CONF": "{{ dag_run.conf | tojson }}",
}


with DAG(

    dag_id="energygrid_historical_ingestion",

    description=(
        "Bounded historical EIA and weather extraction "
        "with PostgreSQL auditing and immutable blob storage."
    ),

    start_date=pendulum.datetime(
        2026, 1, 1,
        tz="UTC",
    ),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    max_active_tasks=1,

    is_paused_upon_creation=True,

    default_args={
        "owner": "energygrid",
        "retries": 0,
        "execution_timeout": timedelta(minutes=15),
    },

    tags=[
        "energygrid",
        "milestone-11",
        "historical",
        "ingestion",
        "storage",
        "audit",
    ],

) as dag:

    def historical_operation(task_id, operation):

        return BashOperator(
            task_id=task_id,
            bash_command=(
                f"{PROJECT_PYTHON} "
                "-m src.operations.historical_pipeline "
                f"{operation}"
            ),
            cwd=str(PROJECT_ROOT),
            env=TASK_ENVIRONMENT,
            append_env=False,
            do_xcom_push=False,
            skip_on_exit_code=None,
        )

    initialize_historical_run = historical_operation(
        "initialize_historical_run",
        "initialize",
    )

    extract_historical_data = historical_operation(
        "extract_historical_data",
        "extract",
    )

    synchronize_raw_storage = historical_operation(
        "synchronize_raw_storage",
        "synchronize",
    )

    verify_remote_storage = historical_operation(
        "verify_remote_storage",
        "verify",
    )

    finalize_historical_run = historical_operation(
        "finalize_historical_run",
        "finalize",
    )

    (
        initialize_historical_run
        >> extract_historical_data
        >> synchronize_raw_storage
        >> verify_remote_storage
        >> finalize_historical_run
    )
