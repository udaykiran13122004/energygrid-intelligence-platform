"""Manually triggered, test-only operational recovery drill."""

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


with DAG(

    dag_id="energygrid_recovery_drill",

    description=(
        "Intentional failure simulation using "
        "the isolated operational test database."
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
        "recovery",
        "test-only",
    ],

) as dag:

    simulate_interruption = BashOperator(

        task_id="simulate_interruption",

        bash_command=(
            f"exec {PROJECT_PYTHON} "
            "-m src.operations.recovery_drill"
        ),

        cwd=str(PROJECT_ROOT),

        env={
            "HOME": str(Path.home()),
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "PYTHONNOUSERSITE": "1",
            "PYTHONUNBUFFERED": "1",
            "ENERGYGRID_OPS_DATABASE": "energygrid_ops_test",
            "ENERGYGRID_AIRFLOW_RUN_ID": "{{ run_id }}",
        },

        append_env=False,

        do_xcom_push=False,

        skip_on_exit_code=None,

    )
