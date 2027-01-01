#!/usr/bin/env bash

# Initialize the isolated EnergyGrid CI database.
set -euo pipefail
umask 077

if [[ "${GITHUB_ACTIONS:-}" != "true" ]]; then
    echo "ERROR: Bootstrap is restricted to GitHub Actions."
    exit 1
fi

if [[ "${RUNNER_ENVIRONMENT:-}" != "github-hosted" ]]; then
    echo "ERROR: A GitHub-hosted runner is required."
    exit 1
fi

cd "$(dirname "${BASH_SOURCE[0]}")/.."

container="energygrid-ci-postgres"

expected_image="postgres@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325"

test "$(docker inspect \
    --format '{{.Config.Image}}' "$container")" \
    = "$expected_image"

test "$(docker inspect \
    --format '{{.State.Status}}' "$container")" \
    = "running"

test "$(docker port "$container" 5432/tcp)" \
    = "127.0.0.1:55480"

test -f .secrets/energygrid-postgres-password
test -f .secrets/energygrid-ops-app-password

test ! -L .secrets
test ! -L .secrets/energygrid-postgres-password
test ! -L .secrets/energygrid-ops-app-password

test "$(stat -c '%a' .secrets)" = "700"

test "$(stat -c '%a' \
    .secrets/energygrid-postgres-password)" = "600"

test "$(stat -c '%a' \
    .secrets/energygrid-ops-app-password)" = "600"

echo "PASS: CI environment safety checks"

ready=0

for attempt in $(seq 1 60)
do
    if docker exec "$container" \
        pg_isready -h 127.0.0.1 \
        -U energygrid_admin \
        -d energygrid_ops >/dev/null 2>&1
    then
        ready=1
        break
    fi

    sleep 2
done

test "$ready" -eq 1

echo "PASS: PostgreSQL is ready"

docker exec "$container" \
    psql -X -v ON_ERROR_STOP=1 \
    -U energygrid_admin \
    -d energygrid_ops \
    -c 'CREATE DATABASE energygrid_ops_test;'

migrations=(
    sql/postgres/milestone_11/01_energygrid_ops_schema.sql
    sql/postgres/milestone_13/01_monitoring_schema.sql
    sql/postgres/milestone_13/02_incident_integrity.sql
    sql/postgres/milestone_14/01_investigation_schema.sql
)

for database in energygrid_ops energygrid_ops_test
do
    for migration in "${migrations[@]}"
    do
        echo "Applying $migration to $database"

        docker exec -i "$container" \
            psql -X -q -v ON_ERROR_STOP=1 \
            -U energygrid_admin \
            -d "$database" \
            < "$migration"
    done
done

echo "===== APPLICATION ROLE PROVISIONING ====="

python - <<'PY'
from pathlib import Path

from scripts import provision_ops_role as provision

root = Path.cwd()

provision.ADMIN_PASSWORD_FILE = (
    root / ".secrets" / "energygrid-postgres-password"
)

provision.CONNECTION_SETTINGS = {
    "host": "127.0.0.1",
    "port": 55480,
    "dbname": "energygrid_ops_test",
    "connect_timeout": 10,
}

password = (
    root / ".secrets" / "energygrid-ops-app-password"
).read_text(encoding="utf-8").strip()

provision.provision_role(password)
provision.validate_application_access(password)
PY

echo "===== SQL LIFECYCLE VALIDATION ====="

docker exec -i "$container" \
    psql -X -v ON_ERROR_STOP=1 \
    -U energygrid_admin \
    -d energygrid_ops_test \
    < sql/postgres/milestone_11/02_validate_pipeline_lifecycle.sql

echo "===== MIGRATION REGISTRY VALIDATION ====="

versions="$(docker exec "$container" \
    psql -X -A -t -v ON_ERROR_STOP=1 \
    -U energygrid_admin \
    -d energygrid_ops_test \
    -c "SELECT string_agg(version, ',' ORDER BY version)
        FROM ops.schema_migrations;")"

test "$versions" = "001,002,003,004"

echo "PASS: All four migrations registered"

echo "===== TABLE INVENTORY VALIDATION ====="

tables="$(docker exec "$container" \
    psql -X -A -t -v ON_ERROR_STOP=1 \
    -U energygrid_admin \
    -d energygrid_ops_test \
    -c "SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema IN (
            'ops', 'monitoring', 'investigation'
        )
        AND table_type = 'BASE TABLE';")"

test "$tables" -eq 20

echo "PASS: All 20 database tables available"

echo "CI POSTGRESQL BOOTSTRAP: PASSED"
