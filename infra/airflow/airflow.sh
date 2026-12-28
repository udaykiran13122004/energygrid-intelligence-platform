#!/usr/bin/env bash

set -euo pipefail

umask 077

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

AIRFLOW_VENV="$HOME/.venvs/energygrid-airflow"

export AIRFLOW_HOME="$HOME/.local/share/energygrid-airflow"

mkdir -p "$AIRFLOW_HOME"
mkdir -p "$ROOT/orchestration/dags"

export AIRFLOW_CONFIG="$AIRFLOW_HOME/airflow.cfg"

export PATH="$AIRFLOW_VENV/bin:$PATH"

unset AIRFLOW__DATABASE__SQL_ALCHEMY_CONN
unset AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_SECRET

printf -v DB_COMMAND '%q %q' \
    "$AIRFLOW_VENV/bin/python" \
    "$ROOT/infra/airflow/database_uri.py"

export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD="$DB_COMMAND"

export AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_SIZE=2
export AIRFLOW__DATABASE__SQL_ALCHEMY_MAX_OVERFLOW=1

export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/orchestration/dags"
export AIRFLOW__CORE__DEFAULT_TIMEZONE=utc

export AIRFLOW__CORE__PARALLELISM=2
export AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=2
export AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG=1

export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1

export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__PORT=8080
export AIRFLOW__API__WORKERS=1

export AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://127.0.0.1:8080/execution/

cd "$ROOT"

exec "$AIRFLOW_VENV/bin/airflow" "$@"
