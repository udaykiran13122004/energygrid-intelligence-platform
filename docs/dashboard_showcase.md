# EnergyGrid Dashboard Showcase

[Back to project README](../README.md) | [Dashboard technical documentation](milestone_16_dashboard.md)

## Overview

EnergyGrid provides seven dashboard modules built with Streamlit and Plotly, backed by PostgreSQL operational metadata and Snowflake analytical datasets.

The following screenshots were captured from the implemented platform on January 1, 2027.

## Environment and interpretation

- Operational mode uses the `energygrid_ops` database.
- Demonstration mode uses `energygrid_ops_test`, containing historical test fixtures and investigation results.
- Demonstration incident totals are not production incident totals.
- Snowflake analytical datasets are shared between both modes.
- Analytical anomaly events do not represent confirmed physical electricity outages.
- Historical forecast comparisons are retrospective evaluations.
- The dashboard is read-only and cannot execute recovery actions.
- Missing validation records do not imply successful validation.
- Screenshots represent point-in-time observations, not live SLAs.

## Contents

- [Executive Overview](#executive-overview)
- [Energy Analytics Intelligence](#energy-analytics-intelligence)
- [Pipeline Operations](#pipeline-operations)
- [Data Quality Intelligence](#data-quality-intelligence)
- [Incident Monitoring](#incident-monitoring)
- [AI Investigation Intelligence](#ai-investigation-intelligence)
- [Platform Health](#platform-health)
- [CI/CD Validation Evidence](#cicd-validation-evidence)

## Executive Overview

Centralized visibility into pipeline execution, data quality and operational platform status.

### Operational dashboard and platform-level KPIs

![Operational dashboard and platform-level KPIs](images/dashboard/operational-overview.png)

## Energy Analytics Intelligence

Snowflake-backed analytical datasets expose energy demand, generation, forecast performance and anomalies.

### Energy analytics filters and summary metrics

![Energy analytics filters and summary metrics](images/dashboard/energy-analytics-overview.png)

### Historical electricity demand performance

![Historical electricity demand performance](images/dashboard/energy-demand-performance.png)

### Demand completeness and source coverage

![Demand completeness and source coverage](images/dashboard/energy-demand-completeness.png)

### Consumption analysis and data quality exceptions

![Consumption analysis and data quality exceptions](images/dashboard/energy-consumption-quality-exceptions.png)

### Electricity generation by energy source

![Electricity generation by energy source](images/dashboard/energy-generation-mix.png)

### Historical forecast error analysis

![Historical forecast error analysis](images/dashboard/energy-forecast-errors.png)

### Retrospective forecast performance comparison

![Retrospective forecast performance comparison](images/dashboard/energy-forecast-performance.png)

### Detection of anomalous authority-hours

![Detection of anomalous authority-hours](images/dashboard/energy-anomalous-hours.png)

### Analytical anomaly severity and distribution

![Analytical anomaly severity and distribution](images/dashboard/energy-anomaly-severity.png)

## Pipeline Operations

PostgreSQL operational metadata provides visibility into pipeline runs, task execution and stale-run detection.

### Pipeline execution history and status

![Pipeline execution history and status](images/dashboard/pipeline-execution-explorer.png)

### Task-level execution timeline

![Task-level execution timeline](images/dashboard/pipeline-task-timeline.png)

### Detection of potentially stale pipeline runs

![Detection of potentially stale pipeline runs](images/dashboard/pipeline-stale-run-detection.png)

## Data Quality Intelligence

Recorded validation results support reconciliation, quality monitoring and failure diagnostics.

### Data quality summary and validation results

![Data quality summary and validation results](images/dashboard/data-quality-overview.png)

### Validation attempts grouped by quality check

![Validation attempts grouped by quality check](images/dashboard/data-quality-coverage.png)

### Detailed validation records and failure diagnostics

![Detailed validation records and failure diagnostics](images/dashboard/data-quality-explorer.png)

## Incident Monitoring

Versioned monitoring rules, metric samples, evaluations, alerts and incident lifecycle records support observability.

### Incident and monitoring summary metrics

![Incident and monitoring summary metrics](images/dashboard/incident-monitoring-overview.png)

### Incident severity and lifecycle distribution

![Incident severity and lifecycle distribution](images/dashboard/incident-lifecycle.png)

### Enabled and disabled monitoring rule versions

![Enabled and disabled monitoring rule versions](images/dashboard/monitoring-rule-coverage.png)

### Monitoring evaluation results by source system

![Monitoring evaluation results by source system](images/dashboard/rule-evaluation-intelligence.png)

## AI Investigation Intelligence

Auditable investigation workflows combine deterministic evidence collection with local LLM-assisted analysis and human-reviewed recovery recommendations.

### Investigation cases, model calls and evidence metrics

![Investigation cases, model calls and evidence metrics](images/dashboard/ai-investigation-overview.png)

### Agent execution steps and resource budgets

![Agent execution steps and resource budgets](images/dashboard/ai-agent-execution-timeline.png)

### Evidence hashes, audit events and report integrity

![Evidence hashes, audit events and report integrity](images/dashboard/ai-evidence-audit-trail.png)

### Successful and failed Ollama model calls

![Successful and failed Ollama model calls](images/dashboard/llm-model-observability.png)

## Platform Health

The dashboard verifies PostgreSQL connectivity, database identity and read-only access.

### PostgreSQL 17.12 connectivity and read-only access

![PostgreSQL 17.12 connectivity and read-only access](images/dashboard/platform-health.png)

## CI/CD Validation Evidence

The hosted GitHub Actions workflow validates Python tests, PostgreSQL integration, code quality, secret detection, dependency security, dbt parsing, Airflow DAG imports, dashboard validation and release automation.

![Successful GitHub Actions workflow](images/cicd/github-ci-success.png)

[View CI/CD technical documentation](milestone_15_cicd_devsecops.md)

[View GitHub Actions history](https://github.com/udaykiran13122004/energygrid-intelligence-platform/actions)

Hosted CI validates controlled environments and does not constitute a live production deployment.

## Related documentation

- [Implemented architecture](implemented_architecture.md)
- [Historical validation](historical_validation_summary.md)
- [Setup guide](setup_guide.md)
- [Operational runbook](operational_runbook.md)
- [Troubleshooting](troubleshooting.md)
- [Security policy](../SECURITY.md)

[Back to project README](../README.md)
