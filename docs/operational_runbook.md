# EnergyGrid Operational Runbook

## 1. Operational Scope

This runbook supports controlled local operation
and engineering demonstrations.

It is not a production service-level agreement.

## 2. Service Inventory

| Service | Address or execution environment |
|---|---|
| PostgreSQL | 127.0.0.1:55480 |
| Operational dashboard | 127.0.0.1:8501 |
| Demonstration dashboard | 127.0.0.1:8502 |
| Snowflake | Configured managed warehouse |
| Databricks | Configured workspace |
| Airflow | Dedicated local runtime |
| Ollama | Configured local model runtime |

## 3. Routine Health Checks

Run from the repository root.

    docker ps
    docker inspect --format '{{.State.Health.Status}}' energygrid-postgres
    docker exec energygrid-postgres pg_isready -U energygrid_admin -d energygrid_ops

Check dashboard availability:

    curl --fail --max-time 5 http://127.0.0.1:8501/_stcore/health
    curl --fail --max-time 5 http://127.0.0.1:8502/_stcore/health

A successful HTTP health response establishes process
availability, not complete downstream data availability.

Review the dashboard Platform Health page for
database connectivity and operational context.

## 4. PostgreSQL Service Recovery

Inspect the existing container:

    docker ps -a --filter name=energygrid-postgres
    docker logs --tail 100 energygrid-postgres

If the existing container is stopped, and restarting
it is appropriate:

    docker start energygrid-postgres

Recheck readiness before restarting dependent workloads.

Preserve the existing database volume.

Never use volume deletion as a routine recovery procedure.

## 5. Dashboard Service Management

Start the required mode in a dedicated terminal:

    bash infra/dashboard/dashboard.sh operational

Or:

    bash infra/dashboard/dashboard.sh demo

Stop a foreground dashboard with Ctrl+C in its own terminal.

Do not terminate unrelated Python or Streamlit processes.

The operational and demonstration modes must retain
their separate PostgreSQL database identities.

## 6. Pipeline Operations

Inspect the Pipeline Operations dashboard for:

- Pipeline and task execution states.
- Failed or incomplete runs.
- Checkpoints and historical execution context.
- Recorded quality checks and artifacts.

Review source manifests and audit records before replay.

Follow the documented
[Incremental Integration](milestone_12_incremental_integration.md)
and [Orchestration](milestone_11_production_orchestration.md)
recovery procedures.

Never advance checkpoints manually merely to hide failures.

## 7. Incident Response

1. Identify the affected pipeline or analytical dataset.
2. Establish the time range and execution identity.
3. Review recorded monitoring evaluations.
4. Inspect quality results and relevant evidence.
5. Assess impact and possible causes.
6. Obtain approval for any corrective action.
7. Validate recovery and reconciliation.
8. Record the outcome and remaining uncertainty.

See [Monitoring and Incidents](milestone_13_data_quality_observability.md).

## 8. AI-Assisted Investigation

Use the documented bounded investigation workflow.

AI-generated observations and hypotheses are advisory.

Successful report generation does not establish
the correctness of a proposed root cause.

Recovery recommendations require human approval.

Do not execute destructive actions based only on model output.

See [Investigation Design](milestone_14_investigation_design.md).

## 9. Release and Rollback

Use the verified release manifest, checksums
and expected Git commit when evaluating an artifact.

Follow [DevSecOps](milestone_15_cicd_devsecops.md)
for preflight, controlled activation and rollback.

The implemented rollback rehearsal validates
filesystem release activation and state management.

It does not establish database migration rollback
or production disaster recovery capability.

## 10. Operational Safety

- Preserve database volumes and historical evidence.
- Use least-privilege service accounts.
- Keep credentials out of logs and Git.
- Separate demonstration fixtures from operational records.
- Review cloud compute usage before executing large workloads.
- Require explicit approval for destructive changes.
- Keep the dashboard bound to localhost.

See [Security Policy](../SECURITY.md).
