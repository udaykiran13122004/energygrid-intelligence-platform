# Milestone 8 — Snowflake Data Warehouse and Analytics

## Project

EnergyGrid Intelligence Platform

## Objective

Build a governed Snowflake analytical warehouse using
validated Apache Spark and Databricks data exports,
with traceable ingestion, dimensional modeling,
business analytics, security and performance monitoring.

## Architecture

Databricks Silver Delta Tables
    -> Distributed Parquet Export
    -> SHA-256 Manifest Validation
    -> Local Verified Transfer
    -> Snowflake Internal Stage
    -> Landing Tables
    -> Typed Staging Views
    -> Core Dimensions and Facts
    -> Analytical Marts

## Dataset Reconciliation

| Dataset | Records | Parquet Files |
|---|---:|---:|
| Region observations | 3,987,544 | 8 |
| Fuel observations | 5,228,322 | 12 |
| Hourly analytics | 1,067,976 | 4 |
| Weather | 1,488 | 1 |
| Total | 10,285,330 | 25 |

Total exported bytes: 2,009,463,440 (1.8715 GiB).

The total includes both source observations and
derived analytical records.

All four Databricks source snapshots remained unchanged.

## Transfer Provenance

Transfer run ID:

7f1f9758b5f2473ca577c0727bf23eb2

Source export ID:

16d6967403299332f9548b95b1303fbd9a48f0f3932c2a9fc82d3fcb57a89b08

Manifest SHA-256:

a43bb6fe795f0eeb6e6dbb5faf83c9b193d7869046e53f5ea24074d609cb49b1

Source-to-Parquet reconciliation, file inventory,
manifest validation, staged file reconciliation
and Snowflake ingestion validation passed.

The original manifest, Parquet files and detailed
execution logs are retained outside Git.

## Dimensional Modeling

| Dimension | Records |
|---|---:|
| Balancing authority | 62 |
| UTC hour | 17,547 |
| Measurement | 23 |
| Weather station | 2 |

Four core fact datasets were created and reconciled.

Dimension references and fact content were validated
through explicit SQL checks.

## Analytical Marts

- MART_GRID_RELIABILITY
- MART_DAILY_DEMAND
- MART_FORECAST_ACCURACY
- MART_FUEL_GENERATION
- MART_WEATHER_DEMAND

Business analytics cover regional energy demand,
forecast accuracy, fuel generation, temporal coverage,
weather relationships and anomaly profiling.

## Security

Two custom roles were implemented:

- ENERGYGRID_ENGINEER
- ENERGYGRID_READER

Reader access was restricted to the MART schema.

Five positive mart access checks passed.

Five negative authorization tests passed:

- Landing access denied.
- Staging access denied.
- Core access denied.
- Audit access denied.
- Internal stage access denied.

Secondary roles were disabled during authorization tests.

Both project roles were assigned to the project operator
for testing purposes. Production deployments should use
separately governed identities.

## Performance Benchmark

A function-based timestamp filter was compared with
a timestamp range filter using equivalent query results.

| Metric | Baseline | Range Filter |
|---|---:|---:|
| Average elapsed time | 403.5 ms | 73.5 ms |
| Average execution time | 265 ms | 25 ms |
| Matching records | 45,384 | 45,384 |

Observed elapsed-time improvement: 5.49x.
Observed elapsed-time reduction: approximately 81.78%.

The benchmark used two executions per approach with
the persisted query result cache disabled.

Warehouse caching and query acceleration were not
isolated, and the range filter did not reduce scanned
bytes in these measurements. These results therefore
represent observed performance, not a guaranteed
optimization or causal speedup.

## Data Quality

Source anomalies were investigated using record-level
lineage rather than silently modifying source values.

Source-value confirmation does not establish physical
accuracy. Weather correlations do not imply causation,
and temporal coverage is not an outage or reliability
measurement.

## Cost Management

- X-Small warehouse.
- Auto-suspend after 60 seconds.
- Auto-resume enabled.
- Resource monitor quota: 10 credits.
- Notification threshold: 80 percent.
- Immediate suspension threshold: 100 percent.
- Query acceleration disabled after benchmarking.

Credits reported during verification: 0.65.

Resource monitors do not guarantee a cap on every
Snowflake service or account-level charge.

## Repository Artifacts

- notebooks/databricks/14_energygrid_snowflake_export.ipynb
- scripts/download_snowflake_export.py
- sql/snowflake/milestone_8/

The SQL directory contains 29 SQL scripts covering
environment setup through cost monitoring.

The scripts preserve the implemented workflow and its
validated transfer run. Some contain run-specific
references and administrative worksheet operations.

A separate clean-room deployment has not been tested.
Review roles, run identifiers, existing objects and
administrative statements before executing the scripts
against another Snowflake account.

## Regression Testing

Command:

    TMPDIR=/tmp python -m unittest discover -s tests -q

Results:

- Total tests: 227
- Passed: 227
- Failures: 0
- Errors: 0

Linux temporary storage was used to preserve the
credential permission semantics required by the tests.

The Python regression suite complements the separate
live Snowflake reconciliation and authorization checks.

## Conclusion

The Databricks-to-Snowflake analytical workflow was
implemented and validated for 10,285,330 records,
with traceable ingestion, dimensional modeling,
analytical marts, security validation, performance
benchmarking and warehouse cost monitoring.

Implementation and validation status: PASSED.
