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
- Milestone 5: Apache Kafka event transport and recovery — Completed
- Milestone 6: Databricks and Delta Lake Bronze/Silver processing — Completed (Databricks Free Edition validation)
- Milestone 7: Advanced Apache Spark Engineering — Completed
- Milestone 8: Snowflake Analytical Warehouse — Completed
- Milestone 9: dbt Transformation Platform — Completed
- Milestone 10: Energy Demand and Anomaly Analytics — Validated
- Milestone 11: Production-Oriented Orchestration — Validated

## Documentation

- [Project Charter](docs/project_charter.md)
- [System Architecture](docs/architecture.md)
- [Data Contracts](docs/data_contracts.md)
- [Source Discovery](docs/source_discovery.md)
- [Historical Ingestion](docs/historical_ingestion.md)
- [Azure Blob Storage](docs/blob_storage.md)
- [Kafka Event Transport](docs/kafka_streaming.md)
- [Databricks Lakehouse](docs/databricks_lakehouse.md)
- [Advanced Spark Engineering](docs/spark_milestone_7.md)
- [Snowflake Analytical Warehouse](docs/snowflake_milestone_8.md)
- [dbt Transformation Platform](docs/milestone_9_dbt_transformations.md)
- [Energy Demand and Anomaly Analytics](docs/milestone_10_energy_demand_anomaly_analytics.md)

- [Milestone 11 - Production-Oriented Orchestration](docs/milestone_11_production_orchestration.md)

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

## Apache Kafka Validation

| Metric | Validated result |
|---|---:|
| Kafka topics | 3 |
| Kafka partitions | 9 |
| Historical events | 18,886 |
| Incremental events | 1,200 |
| Total reconciled Kafka events | 20,086 |
| Missing Kafka events | 0 |
| Duplicate Kafka events | 0 |
| Event content mismatches | 0 |
| Pending publications | 0 |
| Verified raw publications | 10 |
| Verified Azure Blob files using Azurite | 20 |
| Automated regression tests passed | 183 |
| Producer failure recovery | Passed |
| Consumer failure recovery | Passed |

Kafka integration supports deterministic event identities,
revision-aware publication, persistent delivery tracking,
idempotent retries and independent reconciliation.

Incremental energy data was retrieved through real EIA
API polling. Historical replay and controlled recovery
simulations are documented separately.


## Databricks Lakehouse Validation

| Metric | Validated result |
|---|---:|
| Databricks notebooks | 6 |
| Notebook cells | 76 |
| Unique Bronze events | 20,086 |
| Unique Silver source events | 20,086 |
| Derived hourly weather records | 1,488 |
| Total Silver stored rows | 21,574 |
| Managed Silver Delta tables | 4 |
| Current observation views | 3 |
| Duplicate incremental events skipped | 1,200 |
| Missing or unexpected source events | 0 |
| Content checksum mismatches | 0 |
| Preserved lineage columns | 16 |
| Historical energy-weather hourly coverage | 100% |
| Automated regression tests passed | 201 |
| Revision handling validation | Passed |
| Delta time travel validation | Passed |
| Persistent reconciliation evidence | Verified |

The lakehouse is validated using Databricks Free Edition,
serverless Spark, Unity Catalog and Delta Lake.

Local Kafka events are transferred through a reconciled
file-based inventory export. Direct Kafka-to-Databricks
streaming remains planned.

Incremental energy data is available, while incremental
weather ingestion remains pending.

See the [Databricks Lakehouse documentation](docs/databricks_lakehouse.md) for implementation details,
reproducibility and validation limitations.

## Advanced Apache Spark Engineering

The EnergyGrid Intelligence Platform processes real-world
EIA-930 electricity data using distributed Spark transformations
and Delta Lake on Databricks.

### Verified engineering results

| Metric | Result |
|---|---:|
| Original source measurements | 9,215,866 |
| Hourly analytical records | 1,067,976 |
| Balancing authorities | 62 |
| Analytical table columns | 55 |
| Silver observation content mismatches | 0 |
| Largest skewed partition row count reduction | 81.22% |
| Performance benchmark executions | 30 |
| Benchmark result mismatches | 0 |
| Passing local regression tests | 227 |

Implemented capabilities include schema evolution, distributed
wide-to-long transformations, advanced temporal analytics,
deterministic salting, join strategy comparison, execution
plan inspection, and reproducible performance benchmarking.

Performance results are workload-specific and are supported
by checksum-verified audit evidence.

[Read the complete Spark engineering documentation](docs/spark_milestone_7.md).

## Milestone 9 - dbt Transformation Platform

- 25 dbt transformation models
- 159 configured data quality tests
- 4 incremental history tables
- 2 SCD Type 2 snapshots
- 5 analytical marts
- 5 business analyses
- 10,285,330 reconciled source records
- 153 centralized glossary definitions
- 100% documentation coverage across 813 physical columns
- Validated DAG with 37 non-test resources and 56 edges

See the [Milestone 9 operational guide](docs/milestone_9_dbt_transformations.md)
for architecture, execution and operational limitations.

### Milestone 9 Validation Results

| Engineering metric | Result |
| --- | ---: |
| Reconciled source records | 10,285,330 |
| Reconciled source files | 25 |
| dbt transformation models | 25 |
| Incremental history tables | 4 |
| SCD Type 2 snapshots | 2 |
| Analytical marts | 5 |
| Business analyses | 5 |
| Passing dbt data tests | 159 |
| Passing Python regression tests | 227 |
| Total passing regression tests | 386 |
| Successful build and test operations | 413 |
| Legacy relations validated | 13 |
| Exact legacy analytical rows matched | 10,656,885 |
| Legacy schema differences | 0 |
| Legacy row-level mismatches | 0 |
| Documented physical columns | 813 |
| Centralized glossary definitions | 153 |
| Circular DAG dependencies | 0 |

The dbt migration achieved exact full-row data parity
with the original Snowflake dimensions, facts and
analytical marts for the validated transfer.

Detailed documentation:
[Milestone 9 - dbt Transformations](docs/milestone_9_dbt_transformations.md)

## Milestone 10 - Energy Demand and Anomaly Analytics

An integrated analytical layer for electricity demand,
forecast accuracy, grid balance, fuel generation,
weather relationships and multi-signal anomaly detection.

### Engineering Capabilities

- Advanced temporal SQL analytics.
- Historical baseline construction with temporal safeguards.
- Daily and monthly demand intelligence.
- Peak demand and ramp classification.
- Forecast error and bias evaluation.
- Fuel generation classification and reconciliation.
- Weather association and chronological holdout evaluation.
- Unified multi-signal anomaly detection.
- Duration-based anomaly event grouping.
- Analytical rule versioning and source lineage.
- Automated reconciliation and historical regression testing.
- Tagged Snowflake performance benchmarks.

### Verified Engineering Results

| Metric | Validated result |
|---|---:|
| Hourly balancing-authority observations | 1,067,976 |
| Balancing authorities | 62 |
| Fuel observation records | 5,228,322 |
| Valid weather-demand pairs | 1,488 |
| Detected anomalous authority-hours | 163,011 |
| Multi-signal authority-hours | 9,410 |
| Analytically detected anomaly events | 25,258 |
| New analytical models | 19 |
| Total dbt models | 44 |
| Total analytical marts | 16 |
| New dbt data tests | 282 |
| Passing dbt data tests | 441 |
| Passing Python regression tests | 227 |
| Combined passing regression tests | 668 |
| Successful dbt build operations | 487 |
| Full dbt build duration | 180.375 seconds |
| Successful analytical benchmark executions | 14/14 |
| Archived Snowflake analytical SQL files | 12 |
| Archived analytical SQL lines | 14,312 |

### Selected Analytical Findings

- The weather-enhanced model reduced ERCO holdout MAE
  by 44.4453%, but increased CISO holdout MAE by 5.8207%.
- Three analytical workloads achieved average total
  response times below 500 milliseconds.
- The fuel classification layer reconciled 19 measurement
  codes into seven generation categories.

The weather evaluation is retrospective and uses observed
weather. Detected anomaly events are analytical signals,
not confirmed physical outages.

Performance benchmarks were executed using an X-Small
Snowflake warehouse with persisted query result caching
disabled. Results are workload-specific.

### Technical Documentation

[Milestone 10 - Energy Demand and Anomaly Analytics](docs/milestone_10_energy_demand_anomaly_analytics.md)

[Archived Snowflake Analytical SQL](sql/snowflake/milestone_10)
## Milestone 11 - Production-Oriented Orchestration

Implemented a locally validated orchestration and operational
tracking foundation using Apache Airflow, PostgreSQL,
Snowflake, dbt and Azurite.

### Engineering Capabilities

- Dedicated Airflow metadata and operational databases.
- Transactional pipeline and task lifecycle management.
- Idempotent operational run registration.
- Sequential task attempt and retry protection.
- Operational audit events and quality gate enforcement.
- Run-isolated historical ingestion and storage.
- SHA-256 artifact integrity verification.
- Audited Snowflake and dbt transformation execution.
- Controlled interruption and failure reconciliation.
- UTC execution windows and bounded historical backfill.
- Scheduled operational health checks.

### Verified Engineering Results

| Validation | Result |
|---|---:|
| Python regression tests | 330/330 passed |
| dbt build operations | 487/487 passed |
| dbt data quality tests | 441/441 passed |
| Regular Airflow DAG runs | 6/6 successful |
| Regular Airflow tasks | 25/25 successful |
| Historical source records | 1,216 |
| Existing Snowflake transfer records | 10,285,330 |
| Registered historical artifacts | 40 |
| Registered dbt artifacts | 4 |
| Controlled recovery drills | 1 verified |
| Airflow DAG import errors | 0 |

Historical pilot ingestion uses isolated local Azurite storage.
The dbt workflow transforms a previously reconciled Snowflake
transfer.

The daily health-check schedule remains paused. The intentional
recovery drill preserves its failed execution history.
Native Airflow backfill, distributed worker recovery and
end-to-end promotion of new historical data into Snowflake
remain subsequent integration work.

### Technical Documentation

[Milestone 11 - Production-Oriented Orchestration](docs/milestone_11_production_orchestration.md)
