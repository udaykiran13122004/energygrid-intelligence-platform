# EnergyGrid Intelligence Platform

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

[![EnergyGrid CI](https://github.com/udaykiran13122004/energygrid-intelligence-platform/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/udaykiran13122004/energygrid-intelligence-platform/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.14.4-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621?logo=databricks&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Warehouse-29B5E8?logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-Transformations-FF694B?logo=dbt&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-Orchestration-017CEE?logo=apacheairflow&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-Events-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?logo=streamlit&logoColor=white)
![Ollama](https://img.shields.io/badge/Ollama-AI%20Investigation-000000)
![Milestones](https://img.shields.io/badge/Milestones-16%2F16-success)
![Validated Tests](https://img.shields.io/badge/Validated%20Tests-817-success)


**End-to-end Data Engineering, Energy Analytics,
Operational Observability and AI-Assisted Investigation**

EnergyGrid is a production-oriented data engineering
portfolio platform built around real-world electricity
and weather datasets.

It combines distributed data processing, analytical
warehousing, incremental pipelines, operational monitoring,
evidence-backed AI investigations and interactive dashboards.


## Quick Navigation

- [Dashboard Showcase](#dashboard-showcase)

- [Engineering Highlights](#engineering-highlights)
- [System Architecture](#system-architecture)
- [Technology Stack](#technology-stack)
- [Core Engineering Capabilities](#core-engineering-capabilities)
- [Energy Analytics](#energy-analytics)
- [Interactive Dashboard](#interactive-dashboard)
- [CI/CD and DevSecOps](#cicd-and-devsecops)
- [Repository Structure](#repository-structure)
- [Getting Started](#getting-started)
- [Documentation and Milestones](#documentation-and-milestones)
- [Security and Implementation Boundaries](#security-and-implementation-boundaries)
- [License](#license)
- [Repository Governance](#repository-governance)
- [Project Status](#project-status)

## Engineering Highlights

| Engineering achievement | Validated result |
|---|---:|
| Original Spark source measurements | 9,215,866 |
| Hourly analytical records | 1,067,976 |
| Balancing authorities | 62 |
| Reconciled warehouse source records | 10,285,330 |
| Legacy analytical rows matched | 10,656,885 |
| Legacy row-level mismatches | 0 |
| Largest skewed partition row count reduction | 81.22% |
| Spark benchmark executions | 30 |
| Documented physical warehouse columns at M9 | 813 |
| Incremental validation batch | 706 records |
| Dashboard analytical and operational pages | 7 |
| PostgreSQL application tables | 20 |
| Configured CI/CD jobs | 9 |
| Distinct automated tests passed | 817 |
| Full regression failures | 0 |
| Python files quality-validated | 198 |

These results originate from different milestone validation
runs and must not be interpreted as additive record counts.

Performance measurements are workload-specific.

## System Architecture

~~~mermaid
flowchart TD
    A[Energy and Weather Sources] --> B[Python Ingestion]
    B --> C[Immutable Raw Storage]
    C --> D[Azure SDK and Azurite]
    C --> E[Apache Kafka]
    E --> F[Reconciled File Transfer]
    F --> G[Databricks and PySpark]
    G --> H[Delta Bronze and Silver]
    H --> I[Verified Parquet Export]
    I --> J[Snowflake]
    J --> K[dbt Transformations]
    K --> L[Analytical Marts]
    L --> M[Streamlit and Plotly]

    N[Apache Airflow] -.-> B
    N -.-> K
    N -.-> O[PostgreSQL Operations]
    O --> P[Monitoring and Quality Rules]
    J -.-> P
    K -.-> P
    P --> Q[Incidents and Alerts]
    Q --> R[AI Investigation]
    R <--> S[Ollama and Qwen]
    R --> T[Evidence and Reports]
    O --> M
    Q --> M
    T --> M

    U[GitHub Actions] --> V[Quality and Security Gates]
    V --> W[Release and Rollback Validation]
~~~

The architecture combines independently validated
execution paths rather than one continuously running
production deployment.

[Read the complete implemented architecture](docs/implemented_architecture.md).

## Technology Stack

| Layer | Technologies |
|---|---|
| Programming | Python, SQL |
| Source ingestion | EIA API, weather data, batch and incremental ingestion |
| Object storage | Azure Blob Storage SDK, Azurite |
| Event transport | Apache Kafka |
| Distributed processing | Apache Spark, PySpark, Databricks |
| Lakehouse | Delta Lake, Unity Catalog |
| Data warehouse | Snowflake |
| Transformation | dbt, SQL, dimensional modeling |
| Orchestration | Apache Airflow |
| Operational persistence | PostgreSQL, Psycopg |
| AI investigation | Ollama, Qwen, bounded evidence tools |
| Visualization | Streamlit, Plotly, Pandas |
| Infrastructure | Docker, Linux, WSL |
| DevSecOps | Git, GitHub Actions, Ruff, Gitleaks, pip-audit, Coverage.py |

## Core Engineering Capabilities

### Data Ingestion and Reliability

- Historical and incremental API ingestion.
- Deterministic pagination and source identities.
- Immutable raw publication and checksum verification.
- Revision-aware event publication.
- Idempotent retries and independent reconciliation.
- Controlled producer and consumer recovery validation.

### Distributed Data Processing

- Bronze and Silver Delta Lake processing.
- Schema evolution and source lineage.
- Distributed wide-to-long transformations.
- Temporal joins and window-based analytics.
- Deterministic salting and skew mitigation.
- Join strategy and execution plan comparison.
- Delta time travel and revision handling.

### Warehouse and Data Modeling

- Fact and dimension modeling.
- Incremental dbt transformations.
- SCD Type 2 snapshots.
- Source-to-target reconciliation.
- Data quality tests and dependency validation.
- Analytical marts and documented business definitions.

### Incremental Processing

- Manifest-verified Parquet transfers.
- Snowflake landing and audit layers.
- Idempotent core-table merges.
- Checkpoint and lifecycle persistence.
- Validated replay without duplicate inserts or updates
  for the tested 706-record batch.

### Operational Observability

- Transactional pipeline and task tracking.
- Versioned monitoring rules.
- Metric collection and evaluation.
- Deduplicated incidents and alerts.
- Incident lifecycle and audit history.
- Controlled failure and recovery validation.

### AI-Assisted Investigation

The investigation system combines deterministic
evidence collection with a local language model.

It produces structured observations, hypotheses,
missing-evidence statements and recommendations.

A live demonstration using Qwen 2.5 3B completed
successfully with seven evidence items, two tool calls
and two model calls.

Recommendations require human approval. The system
does not autonomously execute recovery actions.

Successful report generation does not establish
that the proposed root cause is correct.

## Energy Analytics

The analytical layer supports:

- Historical electricity demand.
- Daily and monthly demand completeness.
- Peak demand and ramp analysis.
- Fuel generation composition.
- Forecast accuracy and bias.
- Grid balance analysis.
- Weather association and retrospective modeling.
- Multi-signal anomaly detection.

### Selected Analytical Results

| Metric | Validated result |
|---|---:|
| Fuel observation records | 5,228,322 |
| Valid weather-demand pairs | 1,488 |
| Anomalous authority-hours | 163,011 |
| Multi-signal authority-hours | 9,410 |
| Analytical anomaly events | 25,258 |

Analytical anomaly events are not confirmed physical
power outages.

The retrospective weather model reduced ERCO holdout
MAE by 44.4453%, but increased CISO holdout MAE by
5.8207%. Observed weather was used in this evaluation.

## Interactive Dashboard

Seven pages provide read-only analytical and
operational intelligence:

1. Executive Overview.
2. Pipeline Operations.
3. Data Quality Intelligence.
4. Incident Monitoring.
5. AI Investigation Intelligence.
6. Platform Health.
7. Energy Analytics Intelligence.

### Example: CISO Electricity Demand

Historical period: 2024-01-01 through 2026-01-01.

| Metric | Result |
|---|---:|
| Recorded daily observations | 732 |
| Complete demand days | 723 |
| Incomplete demand days | 9 |
| Recorded-day completeness | 98.77% |
| Complete-day energy | 443,744.21 GWh |
| Observed peak demand | 47,571 MW |
| Recorded-hour coverage | 99.32% |

### Local Dashboard Modes

| Mode | PostgreSQL database | URL |
|---|---|---|
| Operational | energygrid_ops | http://localhost:8501 |
| Demonstration | energygrid_ops_test | http://localhost:8502 |

The demonstration environment contains historical
validation fixtures and live investigation results.

These are not production operational totals.

Both environments use the same Snowflake analytical
datasets and dedicated read-only database access.

## Dashboard Showcase

The following screenshots demonstrate the implemented EnergyGrid dashboard and its engineering capabilities.

**[Explore all 26 screenshots and technical explanations](docs/dashboard_showcase.md)**

### Executive Overview

Operational visibility into pipeline execution and platform health.

![Executive Overview](docs/images/dashboard/operational-overview.png)

### Energy Demand Analytics

Historical electricity demand analytics powered by Snowflake analytical datasets.

![Energy Demand Analytics](docs/images/dashboard/energy-demand-performance.png)

### Pipeline Execution Timeline

Task-level execution visibility and operational auditability.

![Pipeline Execution Timeline](docs/images/dashboard/pipeline-task-timeline.png)

### Data Quality Intelligence

Recorded validation results and data reliability metrics.

![Data Quality Intelligence](docs/images/dashboard/data-quality-overview.png)

### AI Investigation Timeline

Demonstration-mode investigation showing evidence collection, root-cause analysis and recovery recommendations.

![AI Investigation Timeline](docs/images/dashboard/ai-agent-execution-timeline.png)

> **Environment note:** Operational screenshots show recorded local platform activity. Demonstration-mode screenshots contain test fixtures and investigation results, not production incident totals. The dashboard is read-only.

[View the complete dashboard showcase](docs/dashboard_showcase.md)

## CI/CD and DevSecOps

The Milestone 16 workflow defines nine validation jobs:

- Python unit testing.
- PostgreSQL integration testing.
- Python code quality.
- Secret detection.
- Python dependency security.
- dbt project validation.
- Airflow DAG validation.
- Dashboard validation.
- Release and deployment validation.

Release validation depends on the preceding gates.

Deployment automation validates reproducible archives,
checksums, preflight checks, controlled activation and
rollback in an isolated filesystem environment.

Milestone 16 passed all 18 pull request checks. Following the merge,
all nine CI/CD jobs passed on the main branch in 2 minutes and 6 seconds.

- [Final milestone pull request](https://github.com/udaykiran13122004/energygrid-intelligence-platform/pull/12)
- [Successful main-branch validation](https://github.com/udaykiran13122004/energygrid-intelligence-platform/actions/runs/53151517529)


### Hosted CI Validation Evidence

Successful GitHub Actions execution across nine automated validation jobs.

![GitHub Actions successful CI execution](docs/images/cicd/github-ci-success.png)

[View the recorded main-branch CI run](https://github.com/udaykiran13122004/energygrid-intelligence-platform/actions/runs/53151517529)

## Repository Structure

| Directory | Responsibility |
|---|---|
| `src/` | Core ingestion, processing, operations, monitoring, AI and dashboard modules |
| `notebooks/` | Databricks and distributed Spark workloads |
| `dbt/` | Warehouse transformations, models, snapshots and tests |
| `sql/` | Database schemas, migrations and analytical SQL |
| `orchestration/` | Apache Airflow DAG definitions |
| `infra/` | Runtime configuration and infrastructure setup |
| `config/` | Platform configuration and security policies |
| `scripts/` | Execution, reconciliation, validation and release automation |
| `tests/` | Automated unit, integration and dashboard tests |
| `docs/` | Architecture, milestone documentation and validation evidence |
| `.github/workflows/` | Automated CI/CD and security validation |
| `.streamlit/` | Local dashboard configuration |

## Getting Started

- [Complete Setup Guide](docs/setup_guide.md)
- [Operational Runbook](docs/operational_runbook.md)
- [Troubleshooting Guide](docs/troubleshooting.md)

Clone the repository:

~~~bash
git clone https://github.com/udaykiran13122004/energygrid-intelligence-platform.git
cd energygrid-intelligence-platform
~~~

The platform uses separate Python environments for
core processing, dbt, Airflow and the dashboard.

Provision the required databases, cloud accounts,
runtime dependencies and credentials using the
milestone-specific documentation.

Do not commit credentials, private keys or local
environment files.

After completing dashboard runtime and credential setup,
launch the operational dashboard:

~~~bash
bash infra/dashboard/dashboard.sh operational
~~~

Launch the demonstration dashboard separately:

~~~bash
bash infra/dashboard/dashboard.sh demo
~~~

The dashboard requires configured PostgreSQL and
Snowflake access. Cloning the repository alone does
not provision these services.

## Documentation and Milestones

| Milestone | Technical documentation |
|---|---|
| 01 - Requirements | [Project Charter](docs/project_charter.md) |
| 02 - Source Discovery | [Source Discovery](docs/source_discovery.md) |
| 03 - Historical Ingestion | [Historical Ingestion](docs/historical_ingestion.md) |
| 04 - Object Storage | [Azure Blob Storage](docs/blob_storage.md) |
| 05 - Event Transport | [Kafka Streaming](docs/kafka_streaming.md) |
| 06 - Lakehouse | [Databricks Lakehouse](docs/databricks_lakehouse.md) |
| 07 - Distributed Processing | [Advanced Spark](docs/spark_milestone_7.md) |
| 08 - Data Warehouse | [Snowflake](docs/snowflake_milestone_8.md) |
| 09 - Transformations | [dbt](docs/milestone_9_dbt_transformations.md) |
| 10 - Energy Analytics | [Energy and Anomaly Analytics](docs/milestone_10_energy_demand_anomaly_analytics.md) |
| 11 - Orchestration | [Airflow and Operations](docs/milestone_11_production_orchestration.md) |
| 12 - Incremental Integration | [Incremental Pipelines](docs/milestone_12_incremental_integration.md) |
| 13 - Observability | [Monitoring and Incidents](docs/milestone_13_data_quality_observability.md) |
| 14 - AI Investigation | [Investigation Design](docs/milestone_14_investigation_design.md) |
| 15 - CI/CD | [DevSecOps](docs/milestone_15_cicd_devsecops.md) |
| 16 - Visualization | [Dashboard and Showcase](docs/milestone_16_dashboard.md) |

Additional references:

- [Implemented Architecture](docs/implemented_architecture.md)
- [Data Contracts](docs/data_contracts.md)
- [Historical Validation Summary](docs/historical_validation_summary.md)

## Security and Implementation Boundaries

- Azure Blob integration was validated using local Azurite.
- Kafka-to-Databricks transfer uses reconciled files,
  not direct continuous streaming.
- Databricks processing uses Free Edition.
- Snowflake analytical processing uses managed cloud services.
- Airflow and PostgreSQL are locally validated.
- AI investigation is advisory and human-governed.
- Public production deployment is not claimed.
- Deployment rollback is validated in an isolated rehearsal.
- Dashboard dependency exception EG-SEC-001 remains unresolved.

The exception applies only to Pillow 13.0.0 and
CVE-2026-137940 in local development and CI.

It expires on 2027-01-31 UTC. Public deployment is
prohibited under this exception.

[Dashboard security policy](config/dashboard-security-exception.json).

## License

Original project software and documentation are available
under the [MIT License](LICENSE).

Third-party software, external datasets and services remain
subject to their respective licenses and usage terms.

## Repository Governance

- [Security Policy](SECURITY.md)
- [Contribution Guidelines](CONTRIBUTING.md)
- [Changelog](CHANGELOG.md)

## Project Status

All 16 planned engineering milestones are complete and merged into main.

| Completion criterion | Status |
|---|---|
| Engineering implementation | Complete |
| Local dashboard demonstration | Complete |
| Full regression validation | 817 distinct tests passed |
| Pull request validation | 18 checks passed |
| Main-branch CI/CD validation | 9 jobs passed |
| Portfolio documentation and visual showcase | Complete |
| Official v1.0.0 release | [GitHub Releases](https://github.com/udaykiran13122004/energygrid-intelligence-platform/releases) |

The project is validated as a production-oriented engineering portfolio,
not as a publicly deployed production service.

EnergyGrid is an independent engineering portfolio
project for analytical decision support. It is not
an electrical infrastructure control system.
