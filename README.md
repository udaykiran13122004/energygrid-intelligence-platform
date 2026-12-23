# EnergyGrid Intelligence Platform

An end-to-end data engineering and AI-assisted analytics
platform for electricity demand, generation, forecast
accuracy and anomaly investigation.

## Project Objective

Build reliable historical and incremental data pipelines
using real-world energy and weather datasets.

Provide validated analytical outputs and evidence-backed
investigation reports for energy analysts.

## Planned Technology Stack

- Python and SQL
- Apache Spark and PySpark
- Databricks and Delta Lake
- Azure Storage
- Apache Kafka
- Snowflake and dbt
- PostgreSQL
- Apache Airflow
- Docker
- GitHub Actions
- Agentic AI
- Interactive analytics dashboard

## Project Status

- Milestone 1: Business requirements and architecture — Completed
- Milestone 2: Source discovery and development foundation — Completed
- Milestone 3: Historical API and batch ingestion — Completed
- Milestone 4: Azure Blob Storage integration — Completed (local Azurite validation)

## Documentation

- [Project Charter](docs/project_charter.md)
- [System Architecture](docs/architecture.md)
- [Data Contracts](docs/data_contracts.md)
- [Source Discovery](docs/source_discovery.md)
- [Historical Ingestion](docs/historical_ingestion.md)
- [Azure Blob Storage](docs/blob_storage.md)

## Development Scope

Portfolio project designed for reproducible validation
and resource-conscious development.

Cloud components are subject to account availability.

The platform provides analytical decision support,
not operational control of electrical infrastructure.

## Historical Ingestion Validation

Validated historical coverage: July 2024.

| Metric | Validated result |
|---|---:|
| Balancing authorities | 2 |
| Weather stations | 2 |
| Regional energy observations | 5,952 |
| Fuel generation observations | 11,154 |
| Total energy observations | 17,106 |
| Weather observations | 1,780 |
| Total persisted records | 18,886 |
| Matched energy-weather hourly keys | 1,488 |
| Energy-weather hourly key coverage | 100% |
| Fuel observations missing within observed groups | 6 |
| Raw publications | 8 |
| Successful audited executions | 8 |
| Automated tests passed | 119 |

Historical ingestion supports deterministic pagination,
checksum validation, revision-aware raw publication,
idempotent execution and persistent audit reports.

Missing source observations are preserved as data gaps.

## Azure Blob Storage Validation

| Metric | Validated result |
|---|---:|
| Historical records synchronized | 18,886 |
| Raw publications mirrored | 8 |
| Permanent blobs verified | 16 |
| Storage bytes verified | 3,443,755 |
| Duplicate blobs on rerun | 0 |
| Total automated tests passed | 138 |
| Partial publication recovery | Passed |
| Content corruption detection | Passed |

Azure storage integration is validated using the
Azure Blob Storage SDK with local Azurite emulation.
No paid cloud resources are provisioned.
