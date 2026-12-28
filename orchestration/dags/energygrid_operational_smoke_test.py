"""EnergyGrid operational infrastructure smoke-test DAG."""

from datetime import timedelta
from pathlib import Path
from shlex import quote

import pendulum

from airflow.sdk import DAG

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator


PROJECT_ROOT = Path(__file__).resolve().parents[2]

PROJECT_PYTHON = quote(
    str(PROJECT_ROOT / ".venv" / "bin" / "python")
)

TASK_ENVIRONMENT = {
    "HOME": str(Path.home()),
    "PATH": "/usr/local/bin:/usr/bin:/bin",
    "PYTHONNOUSERSITE": "1",
    "PYTHONUNBUFFERED": "1",
}


with DAG(

    dag_id="energygrid_operational_smoke_test",

    description=(
        "Validate EnergyGrid project runtime "
        "and operational PostgreSQL connectivity."
    ),

    start_date=pendulum.datetime(
        2026, 1, 1,
        tz="UTC"
    ),

    schedule="0 3 * * *",

    catchup=False,

    max_active_runs=1,

    max_active_tasks=1,

    is_paused_upon_creation=True,

    default_args={
        "owner": "energygrid",
        "retries": 0,
        "execution_timeout": timedelta(minutes=2),
    },

    tags=[
        "energygrid",
        "milestone-11",
        "operations",
        "smoke-test",
    ],

) as dag:

    validate_project_runtime = BashOperator(

        task_id="validate_project_runtime",

        bash_command=(
            f"{PROJECT_PYTHON} "
            "-m src.operations.smoke_check runtime"
        ),

        cwd=str(PROJECT_ROOT),

        env=TASK_ENVIRONMENT,

        append_env=False,

        do_xcom_push=False,

        skip_on_exit_code=None,

    )

    validate_operational_database = BashOperator(

        task_id="validate_operational_database",

        bash_command=(
            f"{PROJECT_PYTHON} "
            "-m src.operations.smoke_check database"
        ),

        cwd=str(PROJECT_ROOT),

        env=TASK_ENVIRONMENT,

        append_env=False,

        do_xcom_push=False,

        skip_on_exit_code=None,

    )

    validation_complete = EmptyOperator(

        task_id="validation_complete"

    )

    (
        validate_project_runtime
        >> validate_operational_database
        >> validation_complete
    )
