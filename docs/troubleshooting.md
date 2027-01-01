# EnergyGrid Troubleshooting Guide

## Diagnostic Principles

Identify the failing component before changing configuration.

Preserve existing data, credentials, logs and audit evidence.

Run diagnostics from the repository root unless stated otherwise.

## 1. PostgreSQL Container Is Stopped

Inspect:

    docker ps -a --filter name=energygrid-postgres
    docker logs --tail 100 energygrid-postgres

If Docker itself is unavailable, restore Docker connectivity first.

If the existing PostgreSQL container is stopped,
restart it only after reviewing the failure context:

    docker start energygrid-postgres

Check readiness before continuing.

## 2. PostgreSQL Port Conflict

Inspect the configured host port:

    ss -ltnp | grep ':55480' || true
    docker ps --format 'table {{.Names}}\t{{.Ports}}'

EnergyGrid uses host port 55480 and container port 5432.

The earlier host port 55432 was replaced after
a local port conflict.

Do not stop unrelated services or delete database volumes.

If a new port is necessary, review every dependent
runtime configuration before changing it.

## 3. Database Authentication Failure

Check the expected database name, service identity,
host, port and credential file configuration.

Do not print passwords or private keys.

Confirm the appropriate service role has been provisioned.

Dashboard connections must remain read-only.

## 4. Dashboard Is Not Responding

Check the expected port:

    curl --fail --max-time 5 http://127.0.0.1:8501/_stcore/health
    curl --fail --max-time 5 http://127.0.0.1:8502/_stcore/health

Review the corresponding dashboard terminal.

Check the dedicated Python environment:

    "$HOME/.venvs/energygrid-dashboard/bin/python" -m pip check

Verify that PostgreSQL and Snowflake are reachable.

Restart only the affected dashboard process.

## 5. Dashboard Snowflake Configuration Error

The launcher expects an account identifier through
the environment or the configured account file.

The default account file is:

`.secrets/energygrid-dashboard-snowflake-account`

Inspect its permissions without reading its contents:

    stat -c '%a %n' .secrets/energygrid-dashboard-snowflake-account

The launcher requires mode 600 for this file
and rejects symbolic links.

Review the encrypted private-key configuration
and dedicated Snowflake reader role.

## 6. Dashboard Shows No Incidents

An empty operational incident table does not necessarily
indicate a software failure.

Review whether monitoring rules and evaluations exist.

The demonstration database contains validation fixtures
that must not be interpreted as production incidents.

Use the demonstration dashboard for controlled examples.

## 7. dbt Validation or Connection Failure

Check the dedicated dbt runtime, dependency lock,
profile configuration and required credentials.

Distinguish offline manifest parsing from actual
Snowflake model execution.

Review [dbt documentation](milestone_9_dbt_transformations.md).

## 8. Airflow DAG Import Failure

Check the dedicated Airflow environment and dependencies.

Review DAG import diagnostics before executing tasks.

Successful DAG import does not prove that every
external pipeline dependency is available.

See [Orchestration](milestone_11_production_orchestration.md).

## 9. Incremental Pipeline Failure

Review:

- Source and transfer manifests.
- Artifact checksums.
- Run and batch identities.
- Checkpoints.
- Snowflake audit records.
- Source-to-target reconciliation results.

Do not manually mark a failed run successful.

Follow the validated replay and recovery procedures.

## 10. CI/CD Quality Gate Failure

Review the failed GitHub Actions job and its reports.

Run the relevant local checks:

    python scripts/check_python_quality.py
    ENERGYGRID_OPS_RUN_INTEGRATION=0 python -m unittest discover -s tests -v
    git diff --check

Do not weaken coverage thresholds, suppress security
findings or bypass required checks to obtain a passing build.

## 11. Dependency Security Failure

Review the affected package, advisory and available fixes.

The existing Pillow exception is temporary and
limited to local development and CI.

Do not extend the exception automatically or disable auditing.

See [Security Policy](../SECURITY.md).

## 12. Release Integrity Failure

Stop release activation if checksum, manifest,
version or commit verification fails.

Preserve the failed artifact for investigation.

Rebuild from the expected verified Git commit.

Never edit a checksum merely to match a modified archive.

## Related Documentation

- [Setup Guide](setup_guide.md)
- [Operational Runbook](operational_runbook.md)
- [Historical Validation](historical_validation_summary.md)
