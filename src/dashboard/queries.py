"""Read-only dashboard analytical queries."""

from src.dashboard.db import dashboard_connection


def get_overview():
    with dashboard_connection() as conn:
        return conn.execute("""
            SELECT
                (
                    SELECT COUNT(*)
                    FROM ops.pipeline_runs
                ) AS pipeline_runs,
                (
                    SELECT COUNT(*)
                    FROM ops.quality_checks
                ) AS quality_checks,
                (
                    SELECT COUNT(*)
                    FROM monitoring.incidents
                ) AS incidents,
                (
                    SELECT COUNT(*)
                    FROM investigation.cases
                ) AS investigation_cases
        """).fetchone()


def get_database_health():
    with dashboard_connection() as conn:
        return conn.execute("""
            SELECT
                current_database() AS database_name,
                current_user AS username,
                current_setting('server_version')
                    AS server_version,
                current_setting('TimeZone') AS timezone,
                current_setting('transaction_read_only')
                    AS read_only,
                CURRENT_TIMESTAMP AS checked_at
        """).fetchone()


def get_operational_summary():
    """Retrieve operational distributions and recent executions."""

    with dashboard_connection() as conn:
        pipeline_status = conn.execute("""
            SELECT status, COUNT(*) AS records
            FROM ops.pipeline_runs
            GROUP BY status
            ORDER BY records DESC, status
        """).fetchall()

        quality_results = conn.execute("""
            SELECT result, COUNT(*) AS records
            FROM ops.quality_checks
            GROUP BY result
            ORDER BY records DESC, result
        """).fetchall()

        recent_runs = conn.execute("""
            SELECT
                pipeline_key,
                status,
                started_at,
                finished_at,
                ROUND(
                    EXTRACT(
                        EPOCH FROM (finished_at - started_at)
                    )::numeric,
                    2
                ) AS duration_seconds
            FROM ops.pipeline_runs
            ORDER BY created_at DESC, run_id
            LIMIT 10
        """).fetchall()

        return {
            "pipeline_status": pipeline_status,
            "quality_results": quality_results,
            "recent_runs": recent_runs,
        }


def get_pipeline_inventory():
    """Retrieve registered pipelines and bounded execution history."""

    with dashboard_connection() as conn:
        pipelines = conn.execute("""
            SELECT pipeline_key, pipeline_name, is_enabled
            FROM ops.pipeline_registry
            ORDER BY pipeline_key
            LIMIT 100
        """).fetchall()

        runs = conn.execute("""
            SELECT
                run_id::text AS run_id,
                pipeline_key,
                status,
                trigger_type,
                created_at,
                started_at,
                finished_at,
                EXTRACT(
                    EPOCH FROM (finished_at - started_at)
                )::double precision AS duration_seconds,
                CASE
                    WHEN status = 'RUNNING'
                    THEN EXTRACT(
                        EPOCH FROM (CURRENT_TIMESTAMP - started_at)
                    )::double precision
                END AS running_age_seconds
            FROM ops.pipeline_runs
            ORDER BY created_at DESC, run_id
            LIMIT 500
        """).fetchall()

        return {
            "pipelines": pipelines,
            "runs": runs,
        }


def get_pipeline_tasks(run_id):
    """Retrieve task attempts for one selected execution."""

    with dashboard_connection() as conn:
        return conn.execute(
            """
            SELECT
                task_key,
                attempt_number,
                status,
                started_at,
                finished_at,
                EXTRACT(
                    EPOCH FROM (finished_at - started_at)
                )::double precision AS duration_seconds,
                records_read,
                records_written
            FROM ops.task_attempts
            WHERE run_id = %s::uuid
            ORDER BY created_at, task_attempt_id
            LIMIT 200
        """,
            (run_id,),
        ).fetchall()


def get_quality_inventory():
    """Retrieve bounded quality validation history."""

    with dashboard_connection() as conn:
        return conn.execute("""
            SELECT
                q.quality_check_id::text AS check_id,
                q.run_id::text AS run_id,
                r.pipeline_key,
                q.check_key,
                q.attempt_number,
                q.result,
                q.severity,
                q.checked_at,
                jsonb_typeof(q.expected_value) AS expected_type,
                jsonb_typeof(q.observed_value) AS observed_type
            FROM ops.quality_checks q
            JOIN ops.pipeline_runs r
                ON q.run_id = r.run_id
            ORDER BY q.checked_at DESC, q.quality_check_id
            LIMIT 2000
        """).fetchall()


def get_monitoring_inventory():
    """Retrieve monitoring totals and bounded operational history."""

    with dashboard_connection() as conn:
        summary = conn.execute("""
            SELECT
                (SELECT COUNT(*) FROM monitoring.rules
                 WHERE is_enabled) AS enabled_rules,
                (SELECT COUNT(*) FROM monitoring.evaluations)
                    AS evaluations,
                (SELECT COUNT(*) FROM monitoring.metric_samples)
                    AS metric_samples,
                (SELECT COUNT(*) FROM monitoring.incidents
                 WHERE status IN ('OPEN', 'ACKNOWLEDGED'))
                    AS active_incidents,
                (SELECT COUNT(*) FROM monitoring.incidents
                 WHERE severity = 'CRITICAL'
                 AND status IN ('OPEN', 'ACKNOWLEDGED'))
                    AS critical_incidents,
                (SELECT COUNT(*) FROM monitoring.incidents
                 WHERE status = 'RESOLVED')
                    AS resolved_incidents,
                (SELECT COUNT(*) FROM monitoring.alerts)
                    AS alerts,
                (SELECT MAX(observed_at)
                 FROM monitoring.evaluations)
                    AS latest_evaluation
        """).fetchone()

        rules = conn.execute("""
            SELECT
                rule_key, rule_version, target_key,
                category, severity, is_enabled
            FROM monitoring.rules
            ORDER BY rule_key, rule_version DESC
            LIMIT 500
        """).fetchall()

        incidents = conn.execute("""
            SELECT
                incident_id::text AS incident_id,
                rule_key, rule_version,
                severity, status, occurrence_count,
                opened_at, updated_at, resolved_at,
                EXTRACT(EPOCH FROM (
                    COALESCE(resolved_at, CURRENT_TIMESTAMP)
                    - opened_at
                )) / 3600 AS lifecycle_hours
            FROM monitoring.incidents
            ORDER BY opened_at DESC, incident_id
            LIMIT 500
        """).fetchall()

        evaluations = conn.execute("""
            SELECT
                rule_key, rule_version,
                result, source_system, observed_at
            FROM monitoring.evaluations
            ORDER BY observed_at DESC, evaluation_id
            LIMIT 2000
        """).fetchall()

        alerts = conn.execute("""
            SELECT
                a.alert_id::text AS alert_id,
                e.incident_id::text AS incident_id,
                a.severity,
                e.event_type,
                a.created_at
            FROM monitoring.alerts a
            JOIN monitoring.incident_events e
                ON a.event_id = e.event_id
            ORDER BY a.created_at DESC, a.alert_id
            LIMIT 500
        """).fetchall()

        return {
            "summary": summary,
            "rules": rules,
            "incidents": incidents,
            "evaluations": evaluations,
            "alerts": alerts,
        }


def get_incident_events(incident_id):
    """Retrieve lifecycle events for a selected incident."""

    with dashboard_connection() as conn:
        return conn.execute(
            """
            SELECT event_type, occurred_at
            FROM monitoring.incident_events
            WHERE incident_id = %s::uuid
            ORDER BY occurred_at, event_id
            LIMIT 500
        """,
            (incident_id,),
        ).fetchall()


def get_investigation_inventory():
    """Retrieve investigation totals and bounded case history."""

    with dashboard_connection() as conn:
        summary = conn.execute("""
            SELECT
                (SELECT COUNT(*) FROM investigation.cases)
                    AS cases,
                (SELECT COUNT(*) FROM investigation.cases
                 WHERE status = 'SUCCEEDED') AS succeeded,
                (SELECT COUNT(*) FROM investigation.cases
                 WHERE status = 'FAILED') AS failed,
                (SELECT COUNT(*) FROM investigation.model_calls)
                    AS model_calls,
                (SELECT COUNT(*) FROM investigation.evidence)
                    AS evidence,
                (SELECT COUNT(*) FROM investigation.reports)
                    AS reports
        """).fetchone()

        cases = conn.execute("""
            SELECT
                case_id::text AS case_id,
                incident_id::text AS incident_id,
                status,
                model_provider,
                model_name,
                tool_calls_used,
                max_tool_calls,
                model_calls_used,
                max_model_calls,
                created_at,
                started_at,
                finished_at,
                EXTRACT(EPOCH FROM (
                    finished_at - started_at
                )) AS duration_seconds
            FROM investigation.cases
            ORDER BY created_at DESC, case_id
            LIMIT 500
        """).fetchall()

        usage = conn.execute("""
            SELECT
                provider,
                model_name,
                status,
                COUNT(*) AS calls,
                SUM(input_tokens) AS input_tokens,
                SUM(output_tokens) AS output_tokens
            FROM investigation.model_calls
            GROUP BY provider, model_name, status
            ORDER BY calls DESC, provider, model_name, status
            LIMIT 500
        """).fetchall()

        return {
            "summary": summary,
            "cases": cases,
            "usage": usage,
        }


def get_investigation_details(case_id):
    """Retrieve selected case audit metadata."""

    with dashboard_connection() as conn:
        steps = conn.execute(
            """
            SELECT
                sequence_number,
                step_key,
                agent_name,
                status,
                started_at,
                finished_at
            FROM investigation.steps
            WHERE case_id = %s::uuid
            ORDER BY sequence_number
            LIMIT 100
        """,
            (case_id,),
        ).fetchall()

        evidence = conn.execute(
            """
            SELECT
                evidence_key,
                source_system,
                observed_at,
                collected_at,
                payload_sha256
            FROM investigation.evidence
            WHERE case_id = %s::uuid
            ORDER BY collected_at, evidence_id
            LIMIT 500
        """,
            (case_id,),
        ).fetchall()

        events = conn.execute(
            """
            SELECT event_type, occurred_at
            FROM investigation.events
            WHERE case_id = %s::uuid
            ORDER BY occurred_at, event_id
            LIMIT 500
        """,
            (case_id,),
        ).fetchall()

        reports = conn.execute(
            """
            SELECT
                report_id::text AS report_id,
                report_sha256,
                created_at
            FROM investigation.reports
            WHERE case_id = %s::uuid
            ORDER BY created_at DESC, report_id
            LIMIT 100
        """,
            (case_id,),
        ).fetchall()

        return {
            "steps": steps,
            "evidence": evidence,
            "events": events,
            "reports": reports,
        }
