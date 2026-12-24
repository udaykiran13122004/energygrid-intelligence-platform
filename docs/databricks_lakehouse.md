# Databricks and Delta Lake

## Objective

Implement a validated cloud lakehouse for historical
and incremental electricity and weather observations,
preserving event identity, lineage and source revisions.

## Runtime Environment

- Databricks Free Edition
- Serverless compute
- Python 3.12.3
- Spark 4.2.0
- Delta Lake
- Unity Catalog

Databricks provides the cloud Spark runtime.
Local ingestion and Kafka processing remain in WSL.

## Implemented Data Flow

1. Retrieve real energy and weather source observations.
2. Persist immutable raw publications locally.
3. Synchronize raw publications using the Azure Blob
   Storage SDK and local Azurite emulation.
4. Publish and reconcile events through Apache Kafka.
5. Export the reconciled event inventory as JSONL.
6. Transfer exported files into Unity Catalog volumes.
7. Validate file checksums, event identities and delivery
   positions before Bronze ingestion.
8. Normalize Bronze events into typed Silver tables.
9. Validate current observations, revision handling,
   incremental replay and Delta time travel.

The validated cloud transfer is file-based.
Direct Kafka-to-Databricks Structured Streaming
remains a planned integration.

## Unity Catalog Organization

Catalog: energygrid

| Schema | Responsibility |
|---|---|
| raw | Immutable source and transfer files |
| bronze | Original event envelopes |
| silver | Normalized observations and hourly weather |
| gold | Reserved for downstream analytical outputs |
| audit | Validation tables and persistent evidence |
| credentials | Managed source API secrets |

Managed volumes:

- /Volumes/energygrid/raw/source_files
- /Volumes/energygrid/audit/evidence

The EIA API credential is retrieved through Unity Catalog
secret management rather than embedded in notebook code.

## Notebook Execution Order

| Notebook | Responsibility |
|---|---|
| 01_energygrid_environment_validation | Runtime and API connectivity |
| 02_energygrid_lakehouse_setup | Catalog, schemas, volumes and Delta validation |
| 03_energygrid_cloud_ingestion | Authenticated EIA and IEM ingestion probes |
| 04_energygrid_inventory_transfer | Uploaded inventory reconciliation |
| 05_energygrid_bronze_ingestion | Explicit-schema Bronze publication |
| 06_energygrid_silver_transformation | Silver, incremental MERGE and time travel |

The six notebooks contain 76 cells.
Notebook execution outputs are excluded from Git.

## Direct Cloud Ingestion

Authenticated EIA ingestion and IEM weather ingestion
were validated directly from Databricks.

| Dataset | Observations |
|---|---:|
| EIA regional energy | 5 |
| IEM LAX weather | 211 |
| IEM DFW weather | 176 |
| Total cloud probe observations | 392 |

Cloud probe publications are stored separately from the
reconciled inventory. They are not counted as additional
unique Bronze or Silver source events.

HTTP rate limiting was encountered and handled using
controlled retries and reuse of retrieved observations.

## Validated Source Inventory

Historical window: July 2024.

Incremental energy window: December 20-21, 2026 UTC,
using the source hour-ending observation convention.

| Dataset | Historical | Incremental | Total |
|---|---:|---:|---:|
| EIA regional energy | 5952 | 384 | 6336 |
| EIA fuel generation | 11154 | 816 | 11970 |
| IEM weather | 1780 | 0 | 1780 |
| Total | 18886 | 1200 | 20086 |

The historical and incremental windows are separate.
Continuous coverage between them is not claimed.

## Reconciled Inventory Transfer

The local export utility is:

scripts/export_databricks_inventory.py

Run from the project root after validating the local
publication ledger and configuring the data root:

    python -m scripts.export_databricks_inventory

The export contains three JSONL files and one manifest.
The manifest contains record counts, file sizes,
SHA-256 checksums and the event inventory identity.

Each exported record preserves the original serialized
event, content checksum and acknowledged Kafka position.

The export utility is snapshot-bound to the validated
historical baseline and incremental poll.

The file creation mechanism prevents intentional
overwrites and verifies content on reuse. It does not
provide an atomic transaction across multiple files.
Incomplete or conflicting files require controlled
recovery.

## Bronze Layer

Table: energygrid.bronze.event_envelopes

The Bronze layer preserves the original serialized event,
event identity, observation identity, content checksum,
Kafka position and export provenance.

Explicit schema validation and insert-only Delta MERGE
prevent duplicate event publication.

| Validation | Result |
|---|---:|
| Bronze records | 20086 |
| Unique event identities | 20086 |
| Duplicate events | 0 |
| Missing events | 0 |
| Content mismatches | 0 |
| Verified snapshot version | 2 |

## Silver Layer

| Table | Records | Delta version |
|---|---:|---:|
| region_energy_observations | 6336 | 1 |
| fuel_generation_observations | 11970 | 1 |
| weather_observations | 1780 | 0 |
| weather_hourly | 1488 | 0 |
| Total stored Silver rows | 21574 | |

All tables are managed Delta tables in the silver schema.

The original event inventory contains 20086 unique
source events. The additional 1488 rows are derived
hourly weather aggregates.

Silver preserves 16 lineage columns.

Energy observations use UTC hour-ending timestamps
and decimal MWh measurements.

Weather normalization includes Celsius, metres per
second, millimetres, humidity percentages and
geographic coordinates.

Missing, invalid and trace measurements are classified
explicitly. Missing values are not silently replaced
with zero.

## Current Observation Views

- energygrid.silver.region_energy_current
- energygrid.silver.fuel_generation_current
- energygrid.silver.weather_current

Event identity identifies an individual event version.
Observation identity identifies the underlying
observation across versions.

Current views select the latest accepted publication
recorded by the platform.

Publication timestamps are not necessarily equivalent
to the source provider's internal revision timestamp.

## Incremental Processing

The insert-only MERGE strategy preserves existing event
versions while allowing new versions to be inserted.

A replay of 1200 genuine incremental events produced:

- Duplicate events skipped: 1200
- New inserts: 0
- Updates: 0
- Deletions: 0

Synthetic revision tests were isolated within:

energygrid.audit.silver_revision_validation

The tests verified new observations, corrections,
late-arriving revisions, duplicate rejection,
conflicting content rejection and ambiguous revision
timestamp rejection.

Four synthetic event versions were preserved and
two current observations were selected.

All four genuine Silver tables remained unchanged.

The revision fixtures validate the Silver processing
logic, not a full upstream API-to-Kafka correction.

## Weather Alignment

LAX is used as a geographic proxy for CISO and DFW
as a geographic proxy for ERCO.

Weather timestamps are aligned to UTC hourly windows
and assigned the corresponding hour-ending timestamp.

Hourly averages are observation-weighted rather than
time-weighted.

Wind direction is not averaged arithmetically.
Overlapping precipitation reports are not blindly summed.

| Coverage | Demand hours | Weather matched |
|---|---:|---:|
| Historical | 1488 | 1488 |
| Incremental | 96 | 0 |

Historical hourly key coverage is 100 percent.
This does not imply complete measurement values.

Incremental weather collection and affected-hour
aggregate recomputation remain planned improvements.

## Delta Time Travel

Four committed audit snapshots were queried successfully.

| Version | Event versions |
|---|---:|
| 1 | 1 |
| 2 | 3 |
| 3 | 3 |
| 4 | 4 |

Duplicate replay preserved snapshot content.
Historical queries did not modify the latest table.

Historical snapshot availability remains subject to
Delta retention settings.

## Final Reconciliation

| Metric | Result |
|---|---:|
| Historical source events | 18886 |
| Incremental source events | 1200 |
| Unique source events | 20086 |
| Missing events | 0 |
| Unexpected events | 0 |
| Duplicate events | 0 |
| Content checksum mismatches | 0 |
| Preserved lineage columns | 16 |

Full event inventory SHA-256:

647c02ce93e02ef6c29b5048ccb8d91c340c616fde78050d2bd313b1d4ab8e3d

The inventory identity was independently verified
in WSL and Databricks.

Persistent reconciliation evidence:

/Volumes/energygrid/audit/evidence/lakehouse/run=93f69538712846358cb0ca6def12a89c/reconciliation.json

The evidence was written and verified through read-back.
Raw datasets, credentials and runtime evidence files
are not committed to Git.

## Automated Testing

Local regression tests:

    python -m unittest discover -s tests -q

Validated results:

- Existing automated tests: 183
- Additional inventory export tests: 18
- Total passing automated tests: 201

The additional tests use synthetic fixtures,
mocked dependencies and temporary directories.

Databricks transformations and Delta operations are
validated through notebook execution and persistent
reconciliation evidence.

## Development Limitations

This milestone is a validated portfolio deployment,
not an operational electricity control system.

- Databricks Free Edition resource limits apply.
- Cross-environment transfer is currently manual.
- The validated inventory and notebook assertions
  are snapshot-specific.
- Incremental MERGE assumes a single writer.
- Table publications are not a single cross-table
  atomic transaction.
- Weather stations are geographic proxies.
- Historical coverage is limited to July 2024.
- Incremental weather ingestion remains pending.
- Full production orchestration, monitoring,
  warehouse integration and analytical marts are
  subsequent milestones.
