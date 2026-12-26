# Milestone 10: Energy Demand and Anomaly Analytics

## 1. Overview

Extends the EnergyGrid Intelligence Platform with reproducible
electricity demand, forecast, grid balance, fuel generation,
weather and anomaly analytics.

## 2. Technology Stack

- Snowflake
- dbt Core
- Advanced SQL
- Python regression testing
- Git and GitHub
- Dimensional modeling
- Statistical analytics

## 3. Analytical Architecture

    Validated dbt Core Facts
        |
        +-- Hourly Analytical Context
        |       |
        |       +-- Demand Temporal Baselines
        |       +-- Hourly Anomaly Signals
        |       |       |
        |       |       +-- Hourly Anomaly Fact
        |       |               |
        |       |               +-- Anomaly Event Fact
        |       |
        |       +-- Demand Intelligence
        |       +-- Weather Demand Features
        |
        +-- Fuel Generation Classification
                |
                +-- Generation Mix

Analytical facts and curated reporting marts support
reusable downstream analytical applications.

## 4. Dataset Coverage

| Metric | Verified value |
|---|---:|
| Hourly authority observations | 1,067,976 |
| Balancing authorities | 62 |
| Fuel observation records | 5,228,322 |
| Fuel codes | 19 |
| Generation categories | 7 |
| Valid weather-demand pairs | 1,488 |
| Weather stations | 2 |

These datasets have different observation grains and
must not be added together as unique records.

## 5. Analytical Components

- Analytical data quality and eligibility classification.
- Historical daily and monthly demand intelligence.
- Historical temporal baselines.
- Peak demand and hourly ramp analytics.
- Statistical anomaly detection.
- Forecast error and bias analytics.
- Grid balance reconciliation.
- Fuel generation classification and composition.
- Weather association and temperature-band profiling.
- Chronological weather model holdout evaluation.
- Unified multi-signal anomaly classification.
- Consecutive anomaly event grouping.

Missing observations are preserved explicitly.
Metric-specific eligibility and temporal safeguards
are applied throughout the analytical layer.

## 6. Permanent dbt Models

### Intermediate Models

- int_hourly_analytical_context
- int_demand_temporal_baseline
- int_hourly_anomaly_signals
- int_fuel_generation_classified
- int_weather_demand_features
- int_weather_demand_holdout_predictions

### Core Analytical Facts

- fct_hourly_anomaly
- fct_anomaly_event

### Analytical Marts

- mart_daily_demand_intelligence
- mart_monthly_demand_intelligence
- mart_demand_ramp_intelligence
- mart_forecast_error_intelligence
- mart_grid_balance_intelligence
- mart_generation_mix
- mart_weather_demand_association
- mart_weather_temperature_bands
- mart_weather_model_evaluation
- mart_anomaly_intelligence
- mart_anomaly_event_intelligence

Total new models: 19.

## 7. Verified Analytical Findings

### Demand Quality

| Classification | Records |
|---|---:|
| Positive demand | 928,250 |
| Missing demand | 139,254 |
| Zero demand | 307 |
| Negative demand | 165 |
| Total | 1,067,976 |

### Unified Anomaly Classification

| Priority | Authority-hours |
|---|---:|
| P1 Extreme | 43,638 |
| P2 Significant | 119,373 |
| P3 Normal | 694,349 |
| P4 Partial coverage | 70,890 |
| Not evaluated | 139,726 |

| Metric | Result |
|---|---:|
| Anomalous authority-hours | 163,011 |
| Multi-signal authority-hours | 9,410 |
| Anomaly events | 25,258 |
| Extreme-priority events | 5,858 |
| Significant-priority events | 19,400 |

These analytical events do not establish confirmed outages.

### Forecast Performance

| Metric | Result |
|---|---:|
| MAE | 389.126 MW |
| RMSE | 10,438.439 MW |
| MAPE | 8.7726% |
| WAPE | 4.2480% |

Metrics use their respective eligibility and denominator rules.

### Selected Generation Composition

| Category | Share |
|---|---:|
| Fossil fuel | 57.2921% |
| Nuclear | 18.4722% |
| Renewable | 16.6958% |
| Unspecified generation breakdown | 5.6895% |

Generation mix uses positive generation as its denominator.
The table represents selected categories, not the complete mix.

### Weather Model Holdout Evaluation

| Authority | Station | Baseline MAE MW | Weather MAE MW | Improvement |
|---|---|---:|---:|---:|
| CISO | LAX | 3370.102 | 3566.267 | -5.8207% |
| ERCO | DFW | 4494.491 | 2496.899 | 44.4453% |

Each authority includes 504 training observations
and 240 chronological holdout observations.

Weather features improved ERCO holdout performance
but degraded CISO performance.

This is retrospective evaluation using observed weather,
not a demonstrated operational day-ahead forecast.

## 8. Performance Benchmark

- Warehouse: ENERGYGRID_WH
- Warehouse size: X-Small
- Role: ENERGYGRID_DBT
- Persisted query result caching: Disabled
- Workloads: 7
- Executions per workload: 2
- Successful executions: 14

| Workload | Avg total ms | Avg execution ms | Avg scanned MiB |
|---|---:|---:|---:|
| Monthly demand | 1102.50 | 645.50 | 300.05 |
| Forecast accuracy | 435.00 | 248.00 | 265.95 |
| Grid balance | 377.00 | 206.50 | 265.95 |
| Generation mix | 1290.50 | 1016.00 | 572.89 |
| Hourly anomaly | 249.50 | 119.50 | 265.95 |
| Anomaly events | 4554.50 | 94.00 | 5.35 |
| Weather evaluation | Not recorded | 136.00 | 286.47 |

All seven workloads passed execution-count validation.

The anomaly event workload requires further investigation
into the difference between elapsed and execution time.

Warehouse-level caching may influence these results.
The limited benchmark does not establish a production SLA.

## 9. Regression Validation

| Component | Result |
|---|---:|
| dbt models | 44 |
| dbt snapshots | 2 |
| dbt data tests | 441/441 |
| dbt build operations | 487/487 |
| Python regression tests | 227/227 |
| Combined regression tests | 668/668 |
| Errors | 0 |
| Warnings | 0 |
| Skipped operations | 0 |

Full dbt build duration: 180.375 seconds.

Milestone 10 introduced 19 analytical models
and 282 additional dbt data tests.

Validation covers grain integrity, uniqueness,
referential integrity, reconciliation, temporal integrity,
metric eligibility and analytical consistency.

## 10. SQL Archival and Reproducibility

Development worksheets are preserved in:

    sql/snowflake/milestone_10/

Archived SQL files: 12.
Total archived SQL lines: 14,312.

Permanent transformations are maintained through dbt.
Archived worksheets preserve analytical exploration,
diagnostics, reconciliation and benchmarking.

Historical regression expectations are specific to
the validated dataset and source transfer run.

## 11. Limitations

- Weather coverage is limited to two proxy stations.
- Correlation does not establish causation.
- Sparse temperature bands require cautious interpretation.
- Anomaly signals do not prove physical outages.
- Grid discrepancies do not measure unserved electricity.
- Performance measurements are not latency guarantees.
- Live orchestration, dashboards and agent-based reporting
  remain separate downstream integration concerns.

## 12. Business Value

- Historical electricity demand monitoring.
- Peak demand investigation.
- Forecast accuracy assessment.
- Generation composition reporting.
- Grid discrepancy investigation.
- Weather sensitivity analysis.
- Prioritized anomaly investigation.
- Governed analytical reporting.

## 13. Completion Criteria

- Snowflake analytical development validated.
- Permanent dbt analytical models implemented.
- Integrated data quality tests passed.
- Full regression suite passed.
- Performance benchmarks passed.
- SQL worksheets archived.
- Technical documentation prepared.
- Git review and pull request integration pending.
