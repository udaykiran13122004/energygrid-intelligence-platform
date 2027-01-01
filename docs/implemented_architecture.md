# EnergyGrid - Implemented System Architecture

## Overview

EnergyGrid is a production-oriented data engineering
and AI-assisted analytical portfolio platform.

The implementation combines local infrastructure,
managed cloud processing, analytical warehousing,
operational observability and read-only visualization.

It is an analytical decision-support platform,
not an electrical infrastructure control system.

## Implemented Architecture

~~~mermaid
flowchart TD
    EIA[EIA Electricity API]
    WEATHER[Weather Sources]

    EIA --> INGEST[Python Source Ingestion]
    WEATHER --> INGEST

    INGEST --> RAW[Immutable Raw Storage]
    RAW --> BLOB[Azure SDK and Azurite]
    RAW --> KAFKA[Apache Kafka]

    KAFKA --> TRANSFER[Reconciled File Transfer]
    TRANSFER --> SPARK[Databricks and PySpark]
    SPARK --> BRONZE[Delta Bronze]
    BRONZE --> SILVER[Delta Silver]

    SILVER --> EXPORT[Verified Data Export]
    EXPORT --> SF[Snowflake Warehouse]
    SF --> DBT[dbt Transformations]
    DBT --> MARTS[Analytical Marts]

    AIRFLOW[Apache Airflow]
    AIRFLOW -.-> INGEST
    AIRFLOW -.-> DBT
    AIRFLOW -.-> OPS[PostgreSQL Operations]

    INGEST -.-> OPS
    SF -.-> COLLECT[Monitoring Collectors]
    DBT -.-> COLLECT
    OPS --> COLLECT

    COLLECT --> RULES[Quality Rule Engine]
    RULES --> INCIDENTS[Incident and Alert Engine]
    INCIDENTS --> AI[Investigation Orchestrator]

    AI <--> LLM[Ollama and Qwen]
    AI --> REPORTS[Evidence and Reports]

    MARTS --> DASH[Streamlit and Plotly]
    OPS --> DASH
    INCIDENTS --> DASH
    REPORTS --> DASH

    CI[GitHub Actions]
    CI --> GATES[Testing and Security Gates]
    GATES --> RELEASE[Release and Rollback Validation]
~~~

Solid arrows represent logical data or evidence movement.
Dashed arrows represent orchestration, auditing or
monitoring relationships.

The diagram combines independently validated execution
paths. It does not imply that every component runs
continuously within one unified production workflow.

## Historical Processing

Historical source ingestion preserves original records,
source identities, timestamps, checksums and revisions.

Kafka event transport is validated locally.

Reconciled file inventories provide the transfer boundary
between local Kafka and managed Databricks processing.

Spark transformations produce validated Bronze and Silver
Delta datasets with source lineage and revision handling.

Verified exports populate Snowflake analytical datasets.
dbt implements warehouse transformations, data quality
tests, dimensional models and analytical marts.

## Incremental Processing

The validated incremental path includes:

1. Incremental energy and weather ingestion.
2. Databricks incremental processing.
3. Manifest-verified Parquet export.
4. Snowflake internal transfer stage.
5. M12_LANDING reconciliation.
6. Persistent M12_AUDIT records.
7. Idempotent M12_CORE merges.
8. dbt incremental analytical transformations.

The validated batch contains 706 records across five
datasets. An identical replay produced zero inserts
and zero updates.

PostgreSQL checkpoint durability and atomic completion
were validated separately in the isolated test database.

## Operational Control Plane

Apache Airflow provides dependency-aware orchestration.

PostgreSQL stores operational metadata across three
application schemas:

| Schema | Responsibility | Tables |
|---|---|---:|
| ops | Pipeline lifecycle, quality, checkpoints and audit | 8 |
| monitoring | Rules, metrics, evaluations and incidents | 6 |
| investigation | AI cases, evidence, model calls and reports | 6 |

Four registered migrations establish the application
database structure.

The operational database and isolated validation database
remain separate.

## Monitoring and Investigation

Monitoring collectors obtain evidence from operational
metadata, Snowflake snapshots and dbt execution artifacts.

Versioned quality rules evaluate observed measurements.

The incident engine maintains deduplicated incident
events, alerts and lifecycle transitions.

The investigation orchestrator retrieves evidence using
deterministic tools and requests structured synthesis
from a local Ollama language model.

Investigation results distinguish observations,
hypotheses, missing evidence and recommended actions.

A completed investigation does not necessarily establish
a definitive root cause or guarantee factual accuracy.

Recovery recommendations require human approval.
The model cannot execute arbitrary SQL, shell commands,
pipeline restarts or checkpoint changes.

## Dashboard Architecture

The dashboard uses an isolated Python runtime,
Streamlit, Plotly and dedicated read-only database access.

Seven analytical and operational pages are implemented:

- Executive Overview
- Pipeline Operations
- Data Quality Intelligence
- Incident Monitoring
- AI Investigation Intelligence
- Platform Health
- Energy Analytics Intelligence

Two separate local processes support different
operational evidence environments.

| Mode | PostgreSQL database | Local port |
|---|---|---:|
| Operational | energygrid_ops | 8501 |
| Demonstration | energygrid_ops_test | 8502 |

Both modes query the same validated Snowflake analytical
marts. Operational and demonstration PostgreSQL records
are not combined.

The two processes maintain separate caches but share
the dedicated read-only database credentials.

Demonstration records include real-source monitoring
evidence and controlled validation fixtures.

The dashboard cannot execute recovery actions or modify
source database records.

## Deployment Boundaries

| Component | Validated environment |
|---|---|
| Python ingestion | WSL |
| Azure Blob integration | Local Azurite |
| Apache Kafka | Local Docker |
| Databricks and Delta Lake | Databricks Free Edition |
| Snowflake | Managed cloud warehouse |
| dbt | Isolated Python runtime and Snowflake |
| PostgreSQL | Local Docker |
| Apache Airflow | Local orchestration runtime |
| Ollama | Local language model runtime |
| Streamlit | Localhost-only dashboard |
| GitHub Actions | GitHub-hosted CI runners |
| Deployment automation | Isolated filesystem rehearsal |

## Continuous Integration

The Milestone 16 workflow defines nine jobs:

1. Python Unit Tests.
2. PostgreSQL Integration Tests.
3. Python Code Quality.
4. Secret Detection.
5. Python Dependency Security.
6. dbt Project Validation.
7. Airflow DAG Validation.
8. Dashboard Validation.
9. Release and Deployment Validation.

Release validation depends on the preceding quality gates.

The dashboard job validates its isolated dependency
inventory, automated tests, coverage and security policy.

Hosted execution of the Milestone 16 workflow remains
subject to final pull request validation.

## Security and Limitations

- Credentials are maintained outside Git.
- Dashboard database access is read-only.
- Operational and demonstration records remain separate.
- CI uses isolated validation resources.
- Release checksums verify integrity, not authenticity.
- Direct Kafka-to-Databricks streaming is not implemented.
- Unified production scheduling is not claimed.
- External alert notification delivery remains future work.
- Analytical anomalies are not confirmed physical outages.
- Weather associations do not establish causation.
- Production cloud deployment is outside the validated scope.

Security exception EG-SEC-001 covers the unresolved
Pillow 13.0.0 vulnerability CVE-2026-137940 for local
development and CI only.

The exception expires on 2027-01-31 UTC.
Public deployment is prohibited under this exception.

See the [versioned security policy](../config/dashboard-security-exception.json).

## Supporting Documentation

- [Original architecture](architecture.md)
- [Incremental integration](milestone_12_incremental_integration.md)
- [Observability](milestone_13_data_quality_observability.md)
- [AI investigation](milestone_14_investigation_design.md)
- [CI/CD and DevSecOps](milestone_15_cicd_devsecops.md)
- [Dashboard](milestone_16_dashboard.md)
