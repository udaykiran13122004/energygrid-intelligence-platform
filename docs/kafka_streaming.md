# Apache Kafka Event Transport

## Objective

Provide reliable event transport for historical energy and
weather observations and incremental EIA API ingestion.

The platform distinguishes historical event replay from
incremental source polling.

## Architecture

```mermaid
flowchart TD
    API[EIA and IEM source APIs] --> RAW[Immutable raw publications]
    RAW --> BLOB[Azure Blob Storage / Azurite]
    RAW --> EVENTS[Validated event contracts]
    EVENTS --> LEDGER[Durable publication ledger]
    LEDGER --> KAFKA[Apache Kafka]
    KAFKA --> CONSUMER[Offset-aware consumer]
    CONSUMER --> SINK[Durable validation sink]
    KAFKA --> SPARK[Planned Spark Structured Streaming]
    KAFKA --> RECON[Independent reconciliation]
    LEDGER --> RECON
    RAW --> RECON
```

## Implemented Components

- Single-node Apache Kafka 4.2.2 using KRaft.
- Explicit topic and partition configuration.
- Deterministic observation and event identities.
- Immutable raw publication lineage.
- Idempotent Kafka producer configuration.
- Bounded batch publication and delivery acknowledgements.
- Offset-aware snapshot consumption.
- Frozen historical replay inventory.
- Incremental EIA API polling.
- SQLite-backed publication ledger.
- Durable consumer deduplication.
- Producer acknowledgement recovery.
- Independent source-to-Kafka reconciliation.

## Kafka Topics

| Topic | Dataset | Partitions |
|---|---|---:|
| energygrid.region.v1 | Regional energy observations | 3 |
| energygrid.fuel.v1 | Fuel generation observations | 3 |
| energygrid.weather.v1 | Historical weather observations | 3 |

Events are partitioned by their logical observation key.
Historical event timestamps are preserved inside the
event envelope. Kafka uses log append timestamps for
broker retention.

## Event Identity

Observation identity is derived from the dataset,
logical partition key and observation timestamp.

Event identity includes the observation identity,
schema version and source payload.

Unchanged payloads retain their event identity across
repeated polls and ingestion modes. Changed payloads
produce new event versions for the same observation.

The event envelope also preserves raw publication
scope, content checksum and publication timestamp.

## Historical Replay

The validated historical dataset covers July 2024.

Historical replay is explicitly distinguished from
incremental API ingestion.

The immutable historical baseline preserves the original
publication file inventory and event identity checksum.

| Metric | Validated result |
|---|---:|
| Regional energy events | 5,952 |
| Fuel generation events | 11,154 |
| Weather events | 1,780 |
| Total historical events | 18,886 |
| Historical delivery batches | 38 |
| Historical reconciliation | Passed |

## Incremental Ingestion

Incremental ingestion uses a configurable UTC polling
window with an availability lag and overlapping lookback.

The validated incremental window covered December 20
through December 21, 2026, using hour-ending timestamps.

| Metric | Validated result |
|---|---:|
| Regional energy events | 384 |
| Fuel generation events | 816 |
| Total incremental events | 1,200 |
| Independent API polls | 2 |
| Unchanged events skipped during repoll | 1,200 |
| Additional messages during repoll | 0 |

The incremental dataset does not constitute a continuous
backfill between July 2024 and December 2026.

Incremental weather ingestion is not implemented
in this milestone.

## Delivery and Recovery

The producer records publication intent before sending
a batch to Kafka.

Confirmed delivery receipts are persisted with their
topic, partition and offset.

Uncertain publications remain pending until independent
Kafka reconciliation confirms their delivery.

Unresolved pending publications block automatic retries.

Consumer offsets are committed only after the batch
handler succeeds.

The durable validation sink differentiates repeated
Kafka offsets, duplicate events and changed event versions.

Controlled failure scenarios are executed using
disposable Kafka topics and isolated SQLite databases.

## Recovery Validation

| Scenario | Validated result |
|---|---|
| Consumer failure after persistence | Passed |
| Redelivered Kafka offsets | 3 |
| Duplicate event prevented | 1 |
| Unique persisted test event versions | 6 |
| Producer acknowledgements recovered | 4 |
| Unresolved test publication blocked | 1 |
| Permanent Kafka topics preserved | Passed |
| Permanent publication ledger preserved | Passed |

These results are controlled failure simulations
against real local Kafka infrastructure.

## Final Reconciliation

| Metric | Validated result |
|---|---:|
| Regional energy observations | 6,336 |
| Fuel generation observations | 11,970 |
| Weather observations | 1,780 |
| Unique raw events | 20,086 |
| Verified publication ledger events | 20,086 |
| Verified Kafka messages | 20,086 |
| Missing Kafka events | 0 |
| Duplicate Kafka events | 0 |
| Kafka content mismatches | 0 |
| Pending production publications | 0 |
| Raw publications | 10 |
| Azure Blob files verified using Azurite | 20 |
| Storage bytes verified | 3,680,105 |
| Full local reconciliation duration | 32.067 seconds |
| Streaming and baseline regression tests | 45 |
| Total automated tests passed | 183 |

The recorded reconciliation duration is a local
measurement, not a production performance guarantee.

## Reproduction and Execution

Install the project's Python dependencies using:

    python -m pip install -r requirements.txt

Create a dedicated local Kafka broker using the
configuration in infra/kafka/broker.env.

For an existing configured broker, start it with:

    docker start energygrid-kafka

Initialize and validate the Kafka topics:

    python -m src.streaming.kafka_admin

Inspect the historical replay inventory:

    python -m src.streaming.historical_replay

On a fresh environment with empty Kafka topics and
only historical raw publications, execute replay:

    python -m src.streaming.historical_replay --execute

Create the immutable historical baseline immediately
after the successful historical replay and before
incremental ingestion.

    python -m src.streaming.historical_baseline

Reconcile the historical delivery before publishing
incremental events:

    python -m scripts.reconcile_kafka_history

Initialize the publication ledger:

    python -m src.streaming.publication_ledger

Probe incremental source availability:

    python -m src.streaming.incremental_poll

Persist incremental source records:

    python -m src.streaming.incremental_raw

Use the resulting READY poll identifier for publication:

    python -m src.streaming.incremental_publish --poll-id POLL_ID

Run the independent API repoll validation:

    python -m scripts.validate_incremental_repoll

Run controlled recovery validations:

    python -m scripts.validate_kafka_consumer
    python -m scripts.validate_durable_sink
    python -m scripts.validate_producer_recovery

If necessary, reconcile uncertain publications:

    python -m src.streaming.pending_recovery

Verify the complete current publication inventory:

    python -m scripts.reconcile_kafka_inventory

Run the automated regression suite:

    python -m unittest discover -s tests -q

The integration validation scripts use the documented
benchmark dataset and may require its specific inventory.

## Operational Limitations

- Kafka operates as a local single-node KRaft cluster.
- Replication factor is one.
- Local plaintext networking is restricted to loopback.
- The implementation uses at-least-once delivery with
  application-level deduplication.
- End-to-end exactly-once delivery is not claimed.
- Kafka retention is limited to seven days and configured
  partition storage limits.
- Records removed by retention require explicit recovery
  from verified raw publications into a suitable new scope.
- Publication and consumer recovery use a single-writer model.
- Stale publisher locks require operator verification.
- Unresolved publication intent requires investigation.
- SQLite is used for operational tracking and validation,
  not the final analytical warehouse.
- Azure Blob Storage integration is validated using Azurite.
- Spark Structured Streaming integration is a later milestone.
