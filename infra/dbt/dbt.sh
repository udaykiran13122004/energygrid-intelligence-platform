#!/usr/bin/env bash

set -euo pipefail

umask 077

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

exec "$HOME/.venvs/energygrid-dbt/bin/python" \
    "$ROOT/infra/dbt/launch.py" "$@"
