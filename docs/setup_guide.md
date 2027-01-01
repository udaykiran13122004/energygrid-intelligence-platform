# EnergyGrid Setup Guide

## 1. Installation Scope

EnergyGrid combines local infrastructure and managed cloud services.

A repository clone provides source code, tests, notebooks,
configuration templates and technical documentation.

It does not automatically provision cloud accounts,
historical datasets, databases or credentials.

## 2. Prerequisites

- Linux or WSL Ubuntu.
- Git and Bash.
- Python 3.14.4 for the core runtime.
- Python 3.12.16 for the validated dbt runtime.
- Docker with Docker Compose.
- Databricks workspace access.
- Snowflake account and warehouse access.
- EIA API access for source ingestion.
- Kafka and Azurite for the corresponding ingestion workflows.
- Ollama for live local AI investigations.

Cloud resources may incur charges or usage limits.

## 3. Clone the Repository

    git clone https://github.com/udaykiran13122004/energygrid-intelligence-platform.git
    cd energygrid-intelligence-platform

## 4. Core Python Environment

Use an installed Python 3.14.4 interpreter.

    python --version
    python -m venv .venv
    source .venv/bin/activate
    python -m pip install -r requirements.txt
    python -m pip install -r requirements-dev.txt
    python -m pip check

Validate the core installation:

    python scripts/check_python_quality.py
    ENERGYGRID_OPS_RUN_INTEGRATION=0 python -m unittest discover -s tests -v

These commands do not provision external services.

## 5. Credential Management

Create a restricted local secret directory:

    mkdir -p .secrets
    chmod 700 .secrets

Provision credentials using the relevant milestone documentation.

Private credential files must remain outside Git tracking.
Use restrictive file permissions and dedicated service identities.

Never copy real credentials into example configuration files.

## 6. PostgreSQL Infrastructure

Configuration: `infra/postgres/compose.yml`.

| Setting | Value |
|---|---|
| PostgreSQL version | 17 Alpine |
| Container | energygrid-postgres |
| Host | 127.0.0.1 |
| Host port | 55480 |
| Container port | 5432 |
| Operational database | energygrid_ops |
| Integration database | energygrid_ops_test |
| Persistent volume | energygrid-postgres-data |

Before first startup, provision the administrator password file:

` .secrets/energygrid-postgres-password `

Follow the database provisioning instructions in
[Milestone 11](milestone_11_production_orchestration.md).

Start the configured container:

    docker compose -f infra/postgres/compose.yml up -d

Check readiness:

    docker exec energygrid-postgres pg_isready -U energygrid_admin -d energygrid_ops

Apply the required schema migrations in order:

1. `sql/postgres/milestone_11/01_energygrid_ops_schema.sql`
2. `sql/postgres/milestone_13/01_monitoring_schema.sql`
3. `sql/postgres/milestone_13/02_incident_integrity.sql`
4. `sql/postgres/milestone_14/01_investigation_schema.sql`

The Milestone 11 lifecycle validation SQL is a validation
script, not an additional schema migration.

Provision the application, test and dashboard identities
using the milestone-specific instructions.

The CI bootstrap script is restricted to disposable
GitHub-hosted CI environments and must not be used
as a local production database installer.

## 7. Dedicated Runtime Environments

Keep the core, dbt, Airflow and dashboard dependencies isolated.

| Runtime | Validated Python | Dependency specification |
|---|---|---|
| Core | 3.14.4 | requirements.txt |
| dbt | 3.12.16 | dbt/energygrid/requirements.lock.txt |
| Airflow | 3.14.4 | infra/airflow/requirements.lock.txt |
| Dashboard | 3.14.4 | infra/dashboard/requirements.lock.txt |

Runtime launchers:

- `infra/dbt/dbt.sh`
- `infra/airflow/airflow.sh`
- `infra/dashboard/dashboard.sh`

Consult the corresponding milestone documentation
before provisioning their databases and credentials.

## 8. Cloud and Ingestion Configuration

Follow the documented implementation sequence:

1. [Source discovery](source_discovery.md)
2. [Historical ingestion](historical_ingestion.md)
3. [Object storage and Azurite](blob_storage.md)
4. [Kafka streaming](kafka_streaming.md)
5. [Databricks lakehouse](databricks_lakehouse.md)
6. [Advanced Spark processing](spark_milestone_7.md)
7. [Snowflake warehouse](snowflake_milestone_8.md)
8. [dbt transformations](milestone_9_dbt_transformations.md)
9. [Incremental integration](milestone_12_incremental_integration.md)

The validated Kafka-to-Databricks integration uses
reconciled file transfer rather than direct continuous streaming.

## 9. Dashboard Installation

Use Python 3.14.4 for the dedicated dashboard environment.

    mkdir -p "$HOME/.venvs"
    python -m venv "$HOME/.venvs/energygrid-dashboard"
    "$HOME/.venvs/energygrid-dashboard/bin/python" -m pip install -r infra/dashboard/requirements.lock.txt
    "$HOME/.venvs/energygrid-dashboard/bin/python" -m pip check

Configure dedicated read-only PostgreSQL and Snowflake access
using [Milestone 16](milestone_16_dashboard.md).

The Snowflake environment template is:

`infra/dashboard/.env.example`

The dashboard launcher accepts the account identifier
through its environment or a restricted local account file.

Launch the operational dashboard:

    bash infra/dashboard/dashboard.sh operational

Launch the demonstration dashboard in a separate terminal:

    bash infra/dashboard/dashboard.sh demo

Open:

- Operational: http://localhost:8501
- Demonstration: http://localhost:8502

The demonstration database must be provisioned independently.

## 10. Security and Validation

Review [Security Policy](../SECURITY.md) before execution.

The dashboard has a temporary unresolved dependency
exception restricted to local development and CI.

Do not expose the dashboard publicly.

See [DevSecOps documentation](milestone_15_cicd_devsecops.md)
for automated validation and release procedures.

## 11. Additional Guides

- [Operational Runbook](operational_runbook.md)
- [Troubleshooting](troubleshooting.md)
- [Implemented Architecture](implemented_architecture.md)
