# Milestone 9 - dbt Transformation Platform

## Overview

EnergyGrid Intelligence Platform implements audited,
transfer-aware analytical transformations using dbt Core
and Snowflake.

## Technology

- dbt Core 1.12.8
- dbt Snowflake adapter 1.12.6
- Snowflake
- SQL, Jinja, Python and YAML
- Git and GitHub

## Architecture

Snowflake Landing -> Staging -> Intermediate
-> Core Dimensions and Facts -> Gold Marts
-> Business Analyses

Intermediate models feed incremental history tables.
Core dimensions feed SCD Type 2 snapshots.
The ingestion audit provides an explicit validation gate.

## Resource Inventory

| Resource | Count |
| --- | ---: |
| Staging views | 4 |
| Intermediate views | 4 |
| Core dimensions | 4 |
| Core facts | 4 |
| Gold marts | 5 |
| Incremental history models | 4 |
| Total dbt models | 25 |
| Snapshots | 2 |
| Business analyses | 5 |
| Registered sources | 5 |
| Data quality tests | 159 |
| Documented physical columns | 813 |
| Centralized glossary definitions | 153 |
| DAG resources excluding tests | 37 |
| DAG dependency edges excluding tests | 56 |

## Validated Transfer

Transfer run: 7f1f9758b5f2473ca577c0727bf23eb2

| Dataset | Records |
| --- | ---: |
| Region observations | 3,987,544 |
| Fuel observations | 5,228,322 |
| Hourly analytics | 1,067,976 |
| Weather observations | 1,488 |
| Total | 10,285,330 |

The transfer contains 25 files across four datasets.

## Execution Contract

Every transfer-specific execution requires an explicit
transfer_run_id containing 32 lowercase hexadecimal
characters.

The audit validation macro checks all four datasets,
file counts, record counts, export identifiers,
manifest identifiers and reconciliation errors.

The audit gate must run successfully before builds.

## Development Execution

Run from the repository root:

    TRANSFER_VARS='{"transfer_run_id":"7f1f9758b5f2473ca577c0727bf23eb2"}'

    energygrid_dbt run-operation validate_transfer_run \
        --vars "$TRANSFER_VARS" \
    && energygrid_dbt build \
        --vars "$TRANSFER_VARS"

## Data Quality

- Source freshness checks
- Required field validation
- Composite grain uniqueness
- Referential integrity
- Transfer reconciliation
- Dimension integrity
- Fact reconciliation
- Analytical mart business rules
- History payload parity
- Snapshot temporal integrity

## Incremental History

History models use Snowflake MERGE through dbt.
Composite keys include transfer identifiers and
business-grain columns.

This preserves different transfer versions and
supports idempotent replay.

Full refresh is disabled for history models.

## SCD Type 2 Snapshots

Balancing authority and weather station snapshots
track selected business attribute changes.

Unchanged observations do not create new versions.
Transfer metadata alone does not trigger changes.
Hard deletes are ignored.

Validity timestamps represent observation time,
not necessarily original business-effective time.

## Documentation

All 813 discovered physical columns are documented.
The project maintains 153 centralized glossary definitions.

The interactive lineage graph has been visually verified.
The non-test dependency graph contains 37 resources
and 56 edges with no circular or unresolved dependencies.

Generate documentation:

    energygrid_dbt docs generate --vars "$TRANSFER_VARS"

Serve documentation:

    energygrid_dbt docs serve --port 8085 --vars "$TRANSFER_VARS"

## Security

The dbt service role uses scoped Snowflake privileges.
Administrative privileges are not required for normal builds.

Credentials, private keys, local profiles and generated
artifacts must not be committed.

## Operational Limitations

- Only one genuine audited transfer has been processed.
- Multi-transfer and late-arrival behavior was tested
  using isolated synthetic MERGE fixtures.
- SCD attribute changes were tested using isolated
  actual dbt snapshot materialization.
- Genuine same-transfer replay and payload parity passed.
- Concurrent transfer execution in shared schemas
  remains untested and should be serialized.
- Disaster recovery remains untested.
- Source anomalies are retained and require investigation.
- Documentation coverage does not independently establish
  correctness of every business definition.
- Automated Airflow scheduling is not established
  by this milestone.
- Final regression and legacy parity results remain
  pending until milestone closure.

## Final Validation Results

Validation date: 2026-12-25

| Validation | Result |
| --- | --- |
| Source freshness | 4/4 passed |
| Source records reconciled | 10,285,330 |
| Source files reconciled | 25 |
| dbt transformation models | 25/25 passed |
| dbt data tests | 159/159 passed |
| dbt snapshots | 2/2 passed |
| Full dbt build operations | 186/186 passed |
| Python regression tests | 227/227 passed |
| Python regression duration | 0.521 seconds |
| Combined regression tests | 386/386 passed |
| Combined build and test operations | 413/413 passed |
| Legacy relations compared | 13/13 passed |
| Legacy schema differences | 0 |
| Legacy analytical rows | 10,656,885 |
| dbt analytical rows | 10,656,885 |
| Mismatched row groups | 0 |
| Legacy parity duration | 37 seconds |
| Physical column documentation | 813/813 |
| Centralized glossary definitions | 153 |
| Non-test DAG resources | 37 |
| Non-test DAG dependency edges | 56 |
| Unresolved dependencies | 0 |
| Circular dependencies | 0 |

### Legacy Migration Verification

All four dimensions, four facts and five analytical
marts achieved exact full-row parity with the original
Snowflake transformations.

The validation compared complete row values and
duplicate row multiplicity without numerical rounding
or tolerance.

The reproducible validation SQL is stored in:

    sql/snowflake/milestone_9/05_energygrid_dbt_legacy_parity.sql

### Python Regression Command

    TMPDIR=/tmp .venv/bin/python -m unittest discover -s tests -q

### Technical Completion and Limitations

Milestone 9 implementation and planned validation
are complete for the current audited transfer.

Incremental replay and synthetic multi-transfer
merge scenarios passed.

SCD Type 2 change detection and unchanged replay
were validated using an isolated fixture.

Genuine multi-transfer execution, concurrent execution,
automated Airflow scheduling and disaster recovery
remain outside the verified completion scope.

The audit gate must be executed explicitly before
transfer-specific dbt builds.

GitHub integration is tracked separately.
