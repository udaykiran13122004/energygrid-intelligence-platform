#!/usr/bin/env bash

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

cd "$ROOT"

DASHBOARD_PYTHON="$HOME/.venvs/energygrid-dashboard/bin/python"

if [[ "$#" -gt 1 ]]; then
    echo "Usage: dashboard.sh [operational|demo]" >&2
    exit 2
fi

case "${1:-operational}" in
    operational)
        export ENERGYGRID_DASHBOARD_DATABASE=energygrid_ops
        DASHBOARD_PORT=8501
        ;;
    demo)
        export ENERGYGRID_DASHBOARD_DATABASE=energygrid_ops_test
        DASHBOARD_PORT=8502
        ;;
    *)
        echo "Usage: dashboard.sh [operational|demo]" >&2
        exit 2
        ;;
esac

export PYTHONPATH="$ROOT"
export PYTHONNOUSERSITE=1

ACCOUNT_FILE="$ROOT/.secrets/energygrid-dashboard-snowflake-account"

if [[ -z "${ENERGYGRID_DASHBOARD_SNOWFLAKE_ACCOUNT:-}" ]]; then
    if [[ -L "$ACCOUNT_FILE" || ! -f "$ACCOUNT_FILE" ]]; then
        echo "Dashboard Snowflake account configuration is missing" >&2
        exit 1
    fi

    if [[ "$(stat -c '%a' "$ACCOUNT_FILE")" != "600" ]]; then
        echo "Unsafe dashboard account file permissions" >&2
        exit 1
    fi

    ENERGYGRID_DASHBOARD_SNOWFLAKE_ACCOUNT="$(cat "$ACCOUNT_FILE")"
fi

export ENERGYGRID_DASHBOARD_SNOWFLAKE_ACCOUNT

exec "$DASHBOARD_PYTHON" -m streamlit run \
    src/dashboard/app.py \
    --server.address=127.0.0.1 \
    --server.port="$DASHBOARD_PORT" \
    --server.headless=true
