# Milestone 7 — Advanced Apache Spark Engineering

## Overview

This milestone extends the EnergyGrid Intelligence Platform
with large-scale historical energy ingestion, distributed
PySpark transformations, advanced temporal analytics,
partitioning experiments, physical execution plan analysis,
and reproducible performance benchmarks.

Processing was performed using Databricks Serverless and
Spark 4.2.0 with Delta Lake tables and Unity Catalog volumes.

## Architecture

```mermaid
flowchart TD
    A[EIA-930 historical bulk CSV files] --> B[Local ingestion and schema validation]
    B --> C[Immutable checksum-verified inventory]
    C --> D[Unity Catalog raw volume]
    D --> E[Spark distributed CSV ingestion]
    E --> F[Bronze hourly source records]
    F --> G[Silver regional observations]
    F --> H[Silver fuel observations]
    G --> I[Hourly analytical dataset]
    H --> I
    J[Weather hourly observations] --> I
    I --> K[Partitioning and skew experiments]
    I --> L[Execution plan analysis]
    I --> M[Performance benchmarking]
    K --> N[Persistent audit evidence]
    L --> N
    M --> N
```

## Source inventory

| Metric | Verified value |
|---|---:|
| EIA bulk CSV files | 4 |
| Source file vintages | 2024–2025 |
| Raw CSV bytes | 185,492,880 |
| Unique source rows | 1,067,976 |
| Balancing authorities | 62 |
| Regional measurements | 3,987,544 |
| Fuel measurements | 5,228,322 |
| Total source measurements | 9,215,866 |
| Duplicate source keys | 0 |

Source-file vintages use local reporting periods; UTC timestamps
can extend beyond the nominal file-period boundaries.

Original unlabelled measurements are preserved in MW.
Adjusted and imputed measurements are not mixed into
the original-measurement Silver inventory.

## Schema evolution

Two source schema versions are supported:

| Version | CSV columns | Fuel categories |
|---|---:|---:|
| Legacy combined fuels | 44 | 9 |
| Expanded storage fuels | 65 | 16 |

The ingestion contract explicitly distinguishes supported
schema versions instead of treating missing, renamed, or
expanded categories as interchangeable.

## Delta Lake tables

| Table | Records | Delta version |
|---|---:|---:|
| energygrid.bronze.eia_bulk_hourly | 1,067,976 | 0 |
| energygrid.silver.eia_bulk_region_observations | 3,987,544 | 0 |
| energygrid.silver.eia_bulk_fuel_observations | 5,228,322 | 0 |
| energygrid.silver.eia_bulk_hourly_analytics | 1,067,976 | 0 |

These tables contain 11,351,818 physical rows across
different processing layers. This is not an independent
source-observation count because derived tables reuse
source information.

The original Milestone 6 Delta snapshots were preserved.

## Distributed transformation and reconciliation

- Native Spark expressions for wide-to-long transformations.
- Version-aware source measurement mappings.
- Deterministic source row and observation identities.
- SHA-256 source-content fingerprints.
- Decimal measurement representation.
- Preserved source lineage columns.
- Exact source-to-persisted observation reconciliation.
- Explicit treatment of missing, zero and negative values.

### Verified results

| Metric | Value |
|---|---:|
| Persisted Silver measurements | 9,215,866 |
| Unique observation identities | 9,215,866 |
| Missing observations | 0 |
| Unexpected observations | 0 |
| Duplicate observation identities | 0 |
| Content mismatches | 0 |
| Invalid numeric measurements | 0 |
| Preserved zero values | 1,140,691 |
| Preserved negative values | 800,668 |

Negative source measurements are not automatically classified
as invalid. Domain-specific anomaly evaluation is separate
from syntactic and content-integrity validation.

## Advanced analytical processing

The hourly analytical table contains 55 columns at the
balancing-authority and UTC-hour grain.

Implemented capabilities:

- Regional energy metric pivoting.
- Demand forecast error analysis.
- MAE, RMSE and MAPE calculations.
- Fuel generation aggregation.
- Energy and fuel coverage reconciliation.
- Gap-aware one-hour and 24-hour demand changes.
- Time-based rolling 24-hour demand statistics.
- Left-joined weather proxy enrichment.
- Temperature-demand correlation analysis.

| Analytical validation | Value |
|---|---:|
| Unique hourly records | 1,067,976 |
| Paired forecast hours | 927,118 |
| Valid hourly demand changes | 928,586 |
| Valid daily demand changes | 926,473 |
| Complete rolling 24-hour windows | 925,627 |
| Temporal interior gaps in observed source spans | 0 |
| Matched weather hours | 1,488 |
| Missing weather hours | 1,066,488 |
| Analytical content mismatches | 0 |

Weather coverage is restricted to two geographic proxy
stations for July 2024: LAX for CISO and DFW for ERCO.
These observations represent approximately 0.1393 percent
of the complete analytical dataset.

Weather correlations are exploratory, not causal or
representative of every balancing authority.

## Partitioning and skew engineering

Five execution partitioning strategies were evaluated.

| Strategy | Nonempty partitions | Largest partition rows |
|---|---:|---:|
| Default Delta scan | 4 | 331,127 |
| Round robin | 16 | 66,749 |
| Authority hash | 16 | 180,577 |
| Weather status hash | 2 | 1,066,488 |
| Salted weather hash | 15 | 200,273 |

Deterministic salting reduced the largest weather-status
partition row count by 81.2213 percent.

This is a partition-distribution improvement, not a
measured runtime speedup.

All strategies preserved the complete source inventory
and produced equivalent analytical results.

## Physical execution plan analysis

Nine execution plans were captured and preserved.

The filtered projection requested 3 of 55 source columns,
a 94.55 percent reduction in requested column count.

The physical plans demonstrated:

- Column pruning.
- Scan-level predicate filtering.
- Automatic broadcast hash join selection.
- Explicit broadcast hash join selection.
- Merge-hinted sort-merge join.
- Photon-supported execution operators.
- Partial and final aggregate operators.
- Additional shuffle stages for salted aggregation.

AdaptiveSparkPlan was present, but the captured explain
outputs did not expose final adaptive physical plans.
No unverified runtime AQE strategy conversion is claimed.

Optimizer statistics were reported as missing in the
captured join plans.

## Performance benchmarking

Benchmark inputs were version-pinned Delta snapshots.

Each of five strategies received one warm-up execution and
five measured executions. Execution order was rotated.
Timing included query execution and result collection.
Result fingerprint validation occurred outside the timed
interval.

| Workload | Strategy | Median seconds | Relative speedup |
|---|---|---:|---:|
| Join | Automatic | 0.9993 | 1.0000 |
| Join | Broadcast | 0.9757 | 1.0242 |
| Join | Merge hint | 1.2246 | 0.8160 |
| Aggregation | Ordinary | 0.5780 | 1.0000 |
| Aggregation | Salted | 0.5874 | 0.9840 |

### Benchmark conclusions

1. Explicit broadcast had the lowest measured join latency.
2. Automatic broadcast selection remained competitive.
3. Sort-merge had 22.54 percent higher median latency
   than the automatic strategy.
4. Salting improved row distribution but did not demonstrate
   a latency benefit for the tested aggregation.
5. Ordinary aggregation remains the simpler implementation
   for this particular workload.

All 30 executions, including five warm-up executions,
passed result fingerprint validation.

These measurements are workload-specific. Serverless
resource variability, runtime-managed caching and the
small sample size limit generalization and statistical
interpretation.

## Audit evidence

Persistent audit artifacts are maintained inside the
Databricks audit volume rather than committing raw
execution plans or bulk data to Git.

| Stage | Evidence identifier |
|---|---|
| 7.1 Baseline | 3775aa2cdc694d5bafb68750fd62a830 |
| 7.2 Bulk inventory | 16d6967403299332f9548b95b1303fbd9a48f0f3932c2a9fc82d3fcb57a89b08 |
| 7.3 Spark transformation | Same bulk export ID |
| 7.4 Advanced analytics | Same bulk export ID |
| 7.5 Partitioning | b611f8dbfa2b41edb44f0bbef0d67402 |
| 7.6 Execution plans | b343888547ae45a2bda7b2d8f3d5aa91 |
| 7.7 Performance benchmark | 6bcb9896e2704b2f82a7f6c1e4605b79 |

Each stage validated and persisted its audit evidence.

## Notebook execution order

1. 07_energygrid_spark_baseline
2. 08_energygrid_bulk_inventory_transfer
3. 09_energygrid_bulk_spark_transformation
4. 10_energygrid_spark_analytics
5. 11_energygrid_spark_partitioning
6. 12_energygrid_spark_execution_plans
7. 13_energygrid_spark_performance_benchmarking

The notebooks depend on the previously initialized lakehouse,
source inventories, Delta snapshots and Unity Catalog volumes.

## Testing

The local Python regression suite contains 227 passing tests
at the Milestone 7.7 implementation checkpoint.

Databricks notebook transformations are separately validated
through executed reconciliation checks, persisted snapshots
and checksum-verified audit evidence.

## Engineering skills demonstrated

- Distributed data ingestion and processing
- Schema evolution
- PySpark DataFrame transformations
- Delta Lake and Unity Catalog
- Data lineage and deterministic identity
- Advanced SQL-style analytical windows
- Execution partitioning
- Data skew and deterministic salting
- Join optimization
- Catalyst physical plan inspection
- Photon execution analysis
- Adaptive query plan inspection
- Reproducible performance benchmarking
- Data reconciliation and auditability
- Git-based development and regression testing
