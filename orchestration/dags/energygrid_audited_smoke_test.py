"""EnergyGrid audited operational infrastructure DAG."""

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
}


with DAG(

    dag_id="energygrid_audited_smoke_test",

    description=(
        "Validate project infrastructure with "
        "persistent PostgreSQL operational auditing."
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
        "execution_timeout": timedelta(minutes=2),
    },

    tags=[
        "energygrid",
        "milestone-11",
        "operations",
        "audit",
        "smoke-test",
    ],

) as dag:

    def tracked_operation(task_id, operation):

        return BashOperator(
            task_id=task_id,
            bash_command=(
                f"{PROJECT_PYTHON} "
                "-m src.operations.audited_smoke "
                f"{operation}"
            ),
            cwd=str(PROJECT_ROOT),
            env=TASK_ENVIRONMENT,
            append_env=False,
            do_xcom_push=False,
            skip_on_exit_code=None,
        )

    initialize_pipeline_run = tracked_operation(
        "initialize_pipeline_run",
        "initialize",
    )

    validate_project_runtime = tracked_operation(
        "validate_project_runtime",
        "runtime",
    )

    validate_operational_database = tracked_operation(
        "validate_operational_database",
        "database",
    )

    finalize_pipeline_run = tracked_operation(
        "finalize_pipeline_run",
        "finalize",
    )

    (
        initialize_pipeline_run
        >> validate_project_runtime
        >> validate_operational_database
        >> finalize_pipeline_run
    )
