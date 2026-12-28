"""Manually triggered, isolated monitoring validation DAG."""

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
    "ENERGYGRID_OPS_DATABASE": "energygrid_ops_test",
    "ENERGYGRID_AIRFLOW_RUN_ID": "{{ run_id }}",
}


with DAG(

    dag_id="energygrid_monitoring_validation",

    description=(
        "Collect real operational metadata, validate monitoring "
        "evidence and synchronize incidents in the test database."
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
        "execution_timeout": timedelta(minutes=3),
    },

    tags=[
        "energygrid",
        "milestone-13",
        "monitoring",
        "observability",
        "test-only",
    ],

) as dag:

    def monitoring_task(task_id, stage):

        return BashOperator(
            task_id=task_id,
            bash_command=(
                f"exec {PROJECT_PYTHON} "
                f"-m src.monitoring.airflow_pipeline {stage}"
            ),
            cwd=str(PROJECT_ROOT),
            env=TASK_ENVIRONMENT,
            append_env=False,
            do_xcom_push=False,
            skip_on_exit_code=None,
        )

    collect = monitoring_task(
        "collect_pipeline_health", "collect"
    )

    evaluate = monitoring_task(
        "evaluate_quality_evidence", "evaluate"
    )

    synchronize = monitoring_task(
        "synchronize_alerts", "synchronize"
    )

    summarize = monitoring_task(
        "summarize_monitoring", "summarize"
    )

    collect >> evaluate >> synchronize >> summarize
