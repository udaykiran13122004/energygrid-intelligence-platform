#!/usr/bin/env bash

set -euo pipefail
umask 077

if [[ "$#" -ne 2 ]]; then
    echo "Usage: $0 AIRFLOW_PYTHON OUTPUT_DIRECTORY"
    exit 2
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

AIRFLOW_PYTHON="$(realpath -s "$1")"
OUTPUT="$(realpath -m "$2")"

test -x "$AIRFLOW_PYTHON"
test ! -e "$OUTPUT"

mkdir -p "$OUTPUT"

CI_DIR="$(mktemp -d /tmp/energygrid-airflow-parse-XXXXXX)"

trap 'rm -rf -- "$CI_DIR"' EXIT

mkdir -p \
    "$CI_DIR/home" \
    "$CI_DIR/airflow" \
    "$CI_DIR/project"

git -C "$ROOT" archive HEAD orchestration \
    | tar -x -C "$CI_DIR/project"

test ! -e "$CI_DIR/project/.secrets"

cd "$CI_DIR/project"

env -i \
    HOME="$CI_DIR/home" \
    PATH="/usr/bin:/bin" \
    LANG=C.UTF-8 \
    PYTHONNOUSERSITE=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    AIRFLOW_HOME="$CI_DIR/airflow" \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    AIRFLOW__CORE__EXECUTOR=LocalExecutor \
    AIRFLOW__CORE__DAGS_FOLDER="$CI_DIR/project/orchestration/dags" \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$CI_DIR/airflow/metadata.db" \
    AIRFLOW__CORE__DEFAULT_TIMEZONE=utc \
    AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT=60 \
    AIRFLOW__USAGE_DATA_COLLECTION__ENABLED=False \
    "$AIRFLOW_PYTHON" \
    "$ROOT/scripts/check_airflow_dags.py" \
    "$CI_DIR/project/orchestration/dags" \
    --report "$OUTPUT/dag-inventory.json" \
    2>&1 | tee "$OUTPUT/dag-validation.log"
