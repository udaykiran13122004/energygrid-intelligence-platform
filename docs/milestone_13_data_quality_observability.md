# Milestone 13 - Data Quality Monitoring and Observability

## Objective

Implement a persistent observability platform for EnergyGrid,
covering Snowflake datasets, dbt execution results,
operational pipeline health, quality rules and incident management.

## Architecture

    Snowflake Warehouse ----+
    dbt Execution Artifacts -+--> Monitoring Collectors
    PostgreSQL Metadata ----+            |
                                         v
                                 Quality Rule Engine
                                         |
                                         v
                              PostgreSQL Monitoring Schema
                                         |
                                         v
                                Alert and Incident Engine
                                         |
                                         v
                             Agentic AI Investigation (M14)

Airflow provides a manually triggered monitoring validation DAG.

## PostgreSQL Monitoring Schema

Six monitoring tables:

- rules
- metric_samples
- evaluations
- incidents
- incident_events
- alerts

Database migrations:

- 002: Monitoring and observability schema
- 003: Unique incident evaluation event

Monitoring evidence is append-only under the application
writer role. Incident state is updateable.

## Quality Rule Engine

Supported numeric comparison operators:

- eq, ge, gt, le, lt

Quality outcomes:

- PASSED
- FAILED
- UNKNOWN
- ERROR

Rules support versioned configuration, severity classification,
disabled rule handling and replay-safe registration.

## Monitoring Capabilities

- Historical-window freshness monitoring
- Record count completeness
- Missing and unexpected record detection
- Median-based volume drift
- Schema drift and schema signatures
- Record key integrity
- Snowflake transfer reconciliation
- Individual dbt test execution monitoring
- Pipeline execution duration
- Queue waiting time
- Latest task attempt failures
- Provisional SLA thresholds

## Real Snowflake Monitoring Evidence

- Transfer run: 82c11e32-d5e9-439f-8683-83a61ab1c10d
- Reconciled dataset records: 706
- Datasets: 5
- Schema columns: 107
- Quality evaluations: 36
- Passed evaluations: 36
- Metric samples: 36
- Duplicate evidence on replay: 0

Schema comparison uses the versioned Milestone 12 SQL
warehouse definitions rather than accepting the live
schema as an automatically trusted baseline.

## dbt Monitoring Evidence

- Invocation: 0cc588f5-fe75-47ea-8691-cc43444befd7
- Expected tests: 510
- Executed tests: 510
- Passed tests: 510
- Execution duration: approximately 65.04 seconds
- Individual and aggregate evaluations: 512
- Metric samples: 1030
- Duplicate evidence on replay: 0

Manifest and run result invocation identities and SHA-256
checksums were validated.

## Operational Health Monitoring

Two real operational snapshots were evaluated.

Each snapshot:

- Pipeline runs inspected: 5
- Quality evaluations: 20
- Passed: 18
- Failed provisional runtime threshold: 1
- Unknown terminal outcome: 1
- Errors: 0

Combined real monitoring evidence:

| Source | Evaluations | Metric samples |
|---|---:|---:|
| Snowflake | 36 | 36 |
| dbt | 512 | 1030 |
| Operational health | 40 | 38 |
| Total | 588 | 1104 |

Overall quality results:

- Passed: 584
- Failed: 2
- Unknown: 2
- Error: 0

The two failed evaluations describe repeated observations
of the same manual incremental pipeline runtime violation.

## Real Incident Evidence

Incident ID: 4f140b1c-dc8c-4549-b70f-7a6843ef1b1c

- Severity: WARNING
- Status: OPEN
- Observations: 2
- Incident events: 2
- Opening alerts: 1

The actual operational run remains RUNNING. Its runtime
exceeded a provisional four-hour monitoring threshold.
This does not establish worker failure or authorize
automatic recovery.

## Incident Lifecycle

- Open incident on failed or erroneous evidence
- Deduplicate repeated evidence
- Acknowledge incident
- Escalate severity when appropriate
- Preserve incidents during unknown evaluations
- Resolve with newer passing evidence
- Create a new incident for a subsequent recurrence
- Maintain incident event history

Concurrency and advisory transaction locking protect
incident processing.

## Airflow Integration

DAG: energygrid_monitoring_validation

Tasks:

1. collect_pipeline_health
2. evaluate_quality_evidence
3. synchronize_alerts
4. summarize_monitoring

All four tasks completed successfully in the validation run.
The DAG run completed in approximately 9.4 seconds.

## Regression Evidence

| Validation | Passed |
|---|---:|
| Existing Python tests | 369 |
| New monitoring tests | 65 |
| Complete Python regression | 434 |
| dbt data quality tests | 510 |
| Combined regression tests | 944 |

Test failures: 0
Test skips: 0

Additional validation included transaction rollback,
concurrent alert deduplication, recovery simulations,
severity escalation and stale evidence rejection.

## Security

- Read-only operational metadata collection
- Isolated monitoring database validation
- Restricted PostgreSQL application privileges
- Checksum-verified monitoring snapshots and dbt artifacts
- External credential configuration
- Runtime evidence stored outside the Git repository

## Scope and Limitations

Monitoring persistence and incident processing were validated
in energygrid_ops_test using real source measurements and
separate synthetic failure fixtures.

The monitoring migrations have not been applied to the main
operational database.

The Airflow monitoring DAG is manual and test-only. It collects
fresh operational metadata and processes stored monitoring
evidence; it does not automatically launch Snowflake or dbt
collection jobs.

Volume drift requires sufficient comparable historical batches
before a reliable live baseline can be established.

Freshness measurements are dataset-level and do not independently
guarantee freshness for every station or balancing authority.

Incident processing uses latest available evidence and rule
version scope. It is not a complete historical event processor.

Alert records are persisted internally. External notification
delivery and authenticated operator identity remain future work.

The SLA thresholds are provisional monitoring policies.

An Airflow SQLAlchemy MissingGreenlet connection-cleanup error
was logged after the DAG was marked successful. The command
returned exit status zero. This runtime cleanup issue remains
documented for future investigation.

Automated CI validation and production monitoring activation
remain future integration work.
