# Milestone 11 — Production-Oriented Orchestration

## Objective

Establish a reliable orchestration and operational tracking
layer for the EnergyGrid Intelligence Platform using Apache
Airflow, PostgreSQL, Snowflake and dbt.

## Architecture

The orchestration layer coordinates:

- Historical EIA electricity data extraction.
- IEM weather data extraction.
- Run-isolated raw storage and Azurite synchronization.
- Snowflake transfer reconciliation.
- Audited dbt transformation execution.
- Operational task and pipeline state tracking.
- Quality gate enforcement.
- Artifact checksum registration and verification.
- Controlled failure reconciliation.
- Scheduled execution and bounded historical backfills.

## Infrastructure

| Component | Version |
|---|---|
| Apache Airflow | 3.4.1 |
| PostgreSQL | 17.12 |
| Project Python | 3.14.4 |
| dbt Python | 3.12.16 |
| dbt Core | 1.12.8 |
| dbt Snowflake adapter | 1.12.6 |
| Psycopg | 3.3.11 |

Airflow metadata and operational tracking use separate
PostgreSQL databases and application roles.

An isolated operational test database supports integration
testing and controlled failure simulations.

## Airflow DAGs

| DAG | Responsibility |
|---|---|
| energygrid_operational_smoke_test | Runtime and database validation |
| energygrid_audited_smoke_test | Operational audit verification |
| energygrid_historical_ingestion | Historical data ingestion and storage reconciliation |
| energygrid_dbt_transformation | Audited Snowflake and dbt execution |
| energygrid_recovery_drill | Intentional test-only failure simulation |

## Operational Tracking

The operational PostgreSQL schema contains eight tables:

1. schema_migrations
2. pipeline_registry
3. pipeline_runs
4. task_attempts
5. run_events
6. quality_checks
7. artifacts
8. checkpoints

The operational layer provides:

- Transactional pipeline state transitions.
- Idempotent run registration.
- Sequential task attempts.
- Duplicate execution protection.
- Append-only operational audit history.
- Required quality gates.
- SHA-256 artifact integrity tracking.
- Checkpoint revision control.

## Historical Ingestion Validation

Two consecutive historical daily windows were successfully
executed and independently reconciled.

| Metric | Original ingestion | Backfill |
|---|---:|---:|
| Start date inclusive | 2024-07-01 | 2024-07-02 |
| End date exclusive | 2024-07-02 | 2024-07-03 |
| Trigger classification | MANUAL | BACKFILL |
| Source records | 610 | 606 |
| Registered artifacts | 20 | 20 |
| Quality gates passed | 3 | 3 |
| Airflow tasks passed | 5 | 5 |
| Duration in seconds | 54.01 | 30.21 |

Combined results:

- 1,216 source records.
- 40 registered artifacts.
- 40 unique artifact locations.
- 24 independently recomputed local SHA-256 checksums.
- 16 remote artifacts verified during ingestion.
- Matching registered local and remote artifact metadata.
- Non-overlapping UTC execution windows.

Historical ingestion was validated using local Azurite storage.

## Snowflake and dbt Orchestration

The transformation workflow uses a previously reconciled
Snowflake transfer rather than the newly ingested pilot data.

Transfer identifier:

    7f1f9758b5f2473ca577c0727bf23eb2

| Validation | Result |
|---|---:|
| Reconciled datasets | 4 |
| Reconciled source files | 25 |
| Reconciled source records | 10,285,330 |
| dbt models | 44/44 |
| dbt data quality tests | 441/441 |
| dbt snapshots | 2/2 |
| Total build operations | 487/487 |
| Operational quality gates | 3/3 |
| Registered artifacts | 4 |
| Independently verified artifact checksums | 4/4 |
| Airflow duration in seconds | 191.21 |

dbt authentication uses a dedicated Snowflake service user,
restricted role and encrypted RSA private key.

## Failure Handling and Recovery

Recovery capabilities include:

- Interrupted task reconciliation.
- Transactional failure finalization.
- External execution identity validation.
- Terminal Airflow failure evidence inspection.
- Explicit worker termination confirmation.
- Idempotent recovery requests.
- Dedicated recovery audit events.
- Preservation of successful and failed execution history.
- Controlled task retry protection.
- Quality gate failure enforcement.

A diagnostic Airflow DAG intentionally exited with code 42
against the isolated operational test database.

Recovery reconciled both the unfinished task and pipeline to
FAILED with error classification EXECUTION_INTERRUPTED.

A repeated recovery request produced no additional state
changes or duplicate recovery audit events.

The diagnostic DAG remains paused with its intentional
failure history preserved.

## Scheduling and Backfill

The operational smoke-test DAG successfully demonstrated an
automatic scheduler-triggered execution.

- Scheduled tasks: 3/3 passed.
- Scheduled execution duration: 10.82 seconds.
- Manual execution duration: 18.48 seconds.
- Daily health-check schedule: 03:00 UTC.
- Daily schedule remains paused pending explicit activation.
- Automatic catchup is disabled.
- DAG concurrency is limited to one active run.

Historical backfill uses validated one-day UTC execution
windows with a maximum seven-day planning boundary.

Example bounded backfill request:

    {
        "window_start": "2024-07-02",
        "window_end": "2024-07-03",
        "trigger_type": "BACKFILL"
    }

The backfill was executed through a manual Airflow trigger
with explicit business backfill classification.

## Regression Validation

| Validation | Result |
|---|---:|
| Python regression tests | 330/330 passed |
| Python regression duration | 7.403 seconds |
| dbt build operations | 487/487 passed |
| dbt data quality tests | 441/441 passed |
| Regular Airflow DAG runs | 6/6 successful |
| Regular Airflow tasks | 25/25 successful |
| Intentional failure drills | 1 verified and reconciled |
| Airflow DAG import errors | 0 |
| PostgreSQL container health | Healthy |
| Project dependency compatibility | Passed |
| dbt dependency compatibility | Passed |

The dbt data quality tests are included in the 487 build
operations and must not be counted twice.

## Local Runtime

Start PostgreSQL:

    docker compose -f infra/postgres/compose.yml up -d --wait

After required database provisioning and local credential
configuration, Airflow can be started with:

    ./infra/airflow/airflow.sh standalone

Execute the isolated integration and regression suite:

    ENERGYGRID_OPS_RUN_INTEGRATION=1 \
    ENERGYGRID_OPS_DATABASE=energygrid_ops_test \
    .venv/bin/python -m unittest discover -s tests -q

## Security and Operational Limitations

- Credentials and private keys are excluded from Git.
- PostgreSQL services are bound to the local interface.
- dbt runtime credentials are stored outside the repository
  using restricted local file permissions.
- Local credential JSON contains a plaintext passphrase;
  production deployment requires an external secret manager.
- The Airflow evidence layer uses read-only transactions,
  not a separate database-level read-only role.
- Worker termination checks were validated for the controlled
  local recovery drill only.
- Automatic retries of potentially non-idempotent external
  operations remain disabled.
- General distributed worker recovery is not yet validated.
- Native Airflow backfill execution has not been validated.
- Snowflake transformations are not automatically scheduled.
- End-to-end promotion of the new historical pilot data
  into Snowflake remains a subsequent integration milestone.

## Conclusion

Milestone 11 establishes a locally validated, production-oriented
orchestration foundation with operational auditing, quality
gates, artifact integrity, controlled failure recovery,
scheduling and bounded historical backfill capabilities.
