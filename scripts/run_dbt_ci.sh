#!/usr/bin/env bash

set -euo pipefail
umask 077

if [ "$#" -ne 2 ]; then
    echo "Usage: run_dbt_ci.sh DBT_EXECUTABLE OUTPUT_DIRECTORY"
    exit 1
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DBT="$(realpath "$1")"
OUTPUT="$(realpath -m "$2")"

test -x "$DBT"

if [ -e "$OUTPUT" ]; then
    echo "Output directory must not already exist"
    exit 1
fi

mkdir -p "$OUTPUT"

CI_DIR="$(mktemp -d /tmp/energygrid-dbt-parse-XXXXXX)"

trap 'rm -rf -- "$CI_DIR"' EXIT

mkdir -p \
    "$CI_DIR/home" \
    "$CI_DIR/profiles" \
    "$CI_DIR/project" \
    "$CI_DIR/target" \
    "$CI_DIR/logs"

git -C "$ROOT" archive HEAD dbt/energygrid \
    | tar -x -C "$CI_DIR/project"

cat > "$CI_DIR/profiles/profiles.yml" <<'YAML'
energygrid:
  target: ci
  outputs:
    ci:
      type: snowflake
      account: offline.invalid
      user: CI_PLACEHOLDER
      password: NOT_A_REAL_CREDENTIAL
      role: CI_ROLE
      database: ENERGYGRID_CI
      warehouse: CI_WH
      schema: CI_SCHEMA
      threads: 1
YAML

CI_VARS='{"transfer_run_id":"00000000000040008000000000000001","enable_scd_fixture":false}'

env -i \
    HOME="$CI_DIR/home" \
    PATH="/usr/bin:/bin" \
    LANG=C.UTF-8 \
    PYTHONNOUSERSITE=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    "$DBT" parse \
    --project-dir "$CI_DIR/project/dbt/energygrid" \
    --profiles-dir "$CI_DIR/profiles" \
    --target ci \
    --target-path "$CI_DIR/target" \
    --log-path "$CI_DIR/logs" \
    --no-partial-parse \
    --vars "$CI_VARS" \
    2>&1 | tee "$OUTPUT/dbt-parse.log"

test -s "$CI_DIR/target/manifest.json"

cp "$CI_DIR/target/manifest.json" "$OUTPUT/manifest.json"

python "$ROOT/scripts/check_dbt_manifest.py" \
    "$OUTPUT/manifest.json" \
    --report "$OUTPUT/manifest-summary.json" \
    2>&1 | tee "$OUTPUT/manifest-validation.log"

echo "PASS: Isolated dbt CI validation completed"
