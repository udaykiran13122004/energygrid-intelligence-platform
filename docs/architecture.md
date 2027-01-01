# EnergyGrid System Architecture

## Architectural Objective

Build a modular energy intelligence platform
that separates source ingestion, event transport,
lakehouse processing, analytical warehousing,
orchestration and intelligent investigation.

## Component Responsibilities

| Component | Responsibility |
|---|---|
| Python | API ingestion and source validation |
| Azure Storage | Durable object storage |
| Apache Kafka | Incremental event transport |
| Apache Spark | Batch and streaming transformations |
| Databricks | Managed lakehouse processing |
| Delta Lake | Transactional lakehouse tables |
| Snowflake | Analytical data warehouse |
| dbt | Warehouse transformations and validation |
| PostgreSQL | Operational metadata and audit records |
| Airflow | Dependency-aware pipeline orchestration |
| Dashboard | Business intelligence visualization |
| AI agents | Read-only analytical investigations |
| GitHub Actions | Automated testing and delivery |

## Architecture Principles

- Separate storage from processing.
- Preserve original source records.
- Design for incremental execution.
- Make processing retry-safe.
- Validate data before downstream publication.
- Maintain explicit data lineage.
- Separate analytical workloads from operational metadata.
- Restrict AI agents to approved read-only tools.

## End-to-End Architecture

The following architecture describes the target platform. The implemented Milestone 6 deployment boundary is documented separately below.

```mermaid
flowchart TD
    EIA[EIA Energy Data]
    IEM[IEM Historical Weather]
    NWS[NWS Weather API]

    EIA --> INGEST[Python Source Ingestion]
    IEM --> INGEST
    NWS --> INGEST

    INGEST --> RAW[Immutable Raw Storage]
    RAW --> BATCH[Spark Batch Processing]
    RAW --> PUBLISH[Incremental Event Publisher]

    PUBLISH --> KAFKA[Apache Kafka]
    KAFKA --> STREAM[Spark Structured Streaming]
    STREAM -.-> CHECKPOINT[Persistent Checkpoints]

    BATCH --> BRONZE[Delta Bronze]
    STREAM --> BRONZE

    BRONZE --> SILVER[Delta Silver]
    SILVER --> LAKEQA[Lakehouse Quality Gate]
    LAKEQA --> EXPORT[Validated Silver Export]

    EXPORT --> SF[Snowflake Staging]
    SF --> DBT[dbt Transformations]
    DBT --> GOLD[Gold Analytical Marts]
    GOLD --> WAREQA[Warehouse Quality Gate]

    WAREQA --> DASH[Analytics Dashboard]
    WAREQA --> AGENT[Read-only AI Agents]
    AGENT --> REPORT[Investigation Reports]

    AIRFLOW[Apache Airflow]
    AIRFLOW -.-> INGEST
    AIRFLOW -.-> BATCH
    AIRFLOW -.-> STREAM
    AIRFLOW -.-> EXPORT
    AIRFLOW -.-> DBT

    INGEST -.-> AUDIT[PostgreSQL Operational Metadata]
    LAKEQA -.-> AUDIT
    WAREQA -.-> AUDIT

    CI[GitHub Actions]
    CI -.-> TESTS[Automated Validation and Delivery]
```

Solid arrows represent data movement.

Dashed arrows represent orchestration, checkpoint
persistence, operational auditing or validation controls.

This is the intended architecture. Individual components
will be marked as implemented only after validation.

## Data Layers

### Raw

Stores original API responses and historical files.

Each ingestion records source identification,
retrieval timestamps, checksums and audit metadata.

Raw data is not modified in place.

### Bronze

Stores source-aligned records in Delta tables.

Records retain ingestion timestamps, source identifiers
and parsing metadata.

### Silver

Contains standardized and validated energy and weather
records, normalized timestamps, measurement units,
deduplicated observations and source revision metadata.

### Gold

Contains business-oriented analytical models built
using dbt within the analytical warehouse.

Validated Gold results may also be exported to
external storage for reproducibility.

The warehouse analytical models are the authoritative
Gold business transformation layer.

## Historical Processing

Historical records are ingested in bounded time ranges.

Spark processes the original data through Bronze and
Silver transformations.

Validated Silver publications are transferred into
warehouse staging tables.

## Incremental Processing

The source collector first preserves incoming responses
in immutable raw storage.

An event publisher sends validated event envelopes
to Kafka.

Spark Structured Streaming consumes those events
using persistent checkpoints.

Repeated processing must not introduce duplicate
logical records.

Original observations and subsequent source revisions
must remain distinguishable.

Kafka delivery is treated as at-least-once unless
stronger guarantees are explicitly implemented and tested.

## Proposed Analytical Model

### Dimensions

- dim_date
- dim_hour
- dim_region
- dim_energy_source
- dim_weather_station

### Fact Tables

| Table | Proposed Grain |
|---|---|
| fact_energy_demand | One region and observation hour |
| fact_demand_forecast | One region and forecast target hour per available forecast version |
| fact_generation | One region, energy source and observation hour |
| fact_weather_observation | One station and observation timestamp |
| fact_demand_anomaly | One region, target hour and detection model version |

Final keys and table grains depend on verified source
schemas and profiling results.

### Analytical Marts

- mart_hourly_energy_demand
- mart_daily_energy_demand
- mart_peak_demand
- mart_forecast_accuracy
- mart_generation_mix
- mart_weather_demand_analysis
- mart_demand_anomalies
- mart_pipeline_health

## Forecast Reconciliation

Forecast records are aligned with observed demand
using region and target timestamp.

Forecast issue time is retained where available.

Historical evaluation must not incorporate observations
that were unavailable at the evaluated forecast time.

Where source version history is unavailable, the
evaluation limitation must be documented.

## Weather Integration

Weather records are linked to energy regions using
documented station-to-region mappings.

Weather associations do not establish causation.

Ambiguous or unavailable mappings must be reported.

## AI Investigation Architecture

The coordinator agent receives an anomaly identifier
and prepares an investigation plan.

Specialized agents use approved tools:

- SQL agent queries validated analytical marts.
- Anomaly agent examines historical demand patterns.
- Weather agent retrieves relevant weather evidence.
- Quality agent evaluates data completeness and freshness.

The final report includes supporting evidence,
source identifiers, uncertainties and limitations.

Agents do not modify analytical tables or perform
autonomous infrastructure control.

AI-generated claims must be validated against
the retrieved evidence.

## Security

- Credentials remain outside version control.
- Database permissions follow least privilege.
- AI tools use read-only access.
- API keys must not appear in logs or public artifacts.
- CI executes using isolated test resources.
- Cloud expenditure requires explicit approval.

## Development Environments

### Local Development

- WSL and isolated Python environments.
- External data storage on the Windows D drive.
- Local Spark and Delta processing.
- Disposable or isolated integration services.
- Bounded execution to conserve memory.

### Cloud Validation

- Azure Storage and Databricks where available.
- Snowflake and dbt integration.
- Cloud-hosted execution only within approved limits.

Cloud services are subject to verified account access,
supported runtime versions and free-tier restrictions.

Local substitutes must not be represented as
successful cloud deployments.

## Recovery Strategy

- Preserve original source data.
- Persist processing and publication manifests.
- Validate offsets before incremental processing.
- Reconcile records between architectural layers.
- Use retry-safe publication mechanisms.
- Preserve existing checkpoints during recovery.
- Block downstream publication after critical failures.


## Milestone 6 Implemented Deployment

The validated deployment separates local ingestion
and event transport from managed cloud processing.

- WSL: historical ingestion, incremental EIA polling,
  immutable raw storage and publication ledger.
- Docker: Kafka broker and local Azurite validation.
- Transfer: reconciled JSONL inventory and manifest.
- Databricks: Unity Catalog storage, managed Bronze
  and Silver Delta tables and current observation views.
- Audit: isolated revision tests, snapshot reconciliation
  and persistent validation evidence.

The implemented cloud pipeline uses controlled file
transfer rather than a direct Kafka streaming connection.

Bronze retains original event content and delivery
lineage. Silver preserves event versions and exposes
current observations through revision-aware views.

Hourly weather aggregation supports historical energy
alignment while explicitly recording incremental
weather coverage gaps.

Snowflake integration, dbt transformations, advanced
Spark processing and orchestration remain subsequent
implementation stages.

See [Databricks Lakehouse](databricks_lakehouse.md).

## Final Implementation Reference

See [Implemented System Architecture](implemented_architecture.md)
for the Milestone 16 implementation and deployment boundaries.
