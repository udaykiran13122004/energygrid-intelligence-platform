BEGIN;

DO $guard$
BEGIN
    IF current_database() NOT IN (
        'energygrid_ops',
        'energygrid_ops_test'
    ) THEN
        RAISE EXCEPTION 'Unexpected operational database';
    END IF;

    IF current_user <> 'energygrid_admin' THEN
        RAISE EXCEPTION 'Migration requires energygrid_admin';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM ops.schema_migrations
        WHERE version = '001'
    ) THEN
        RAISE EXCEPTION 'Operational schema migration missing';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM ops.schema_migrations
        WHERE version = '002'
          AND description <> 'Monitoring and observability schema'
    ) THEN
        RAISE EXCEPTION 'Conflicting migration version';
    END IF;
END
$guard$;

CREATE SCHEMA IF NOT EXISTS monitoring
    AUTHORIZATION energygrid_admin;

REVOKE ALL ON SCHEMA monitoring FROM PUBLIC;

CREATE TABLE IF NOT EXISTS monitoring.rules (
    rule_key TEXT NOT NULL,
    rule_version INTEGER NOT NULL,
    target_key TEXT NOT NULL,
    category TEXT NOT NULL,
    severity TEXT NOT NULL,
    settings JSONB NOT NULL,
    is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (rule_key, rule_version),

    CHECK (BTRIM(rule_key) <> ''),
    CHECK (BTRIM(target_key) <> ''),
    CHECK (rule_version >= 1),
    CHECK (category IN (
        'FRESHNESS',
        'COMPLETENESS',
        'VOLUME',
        'SCHEMA_DRIFT',
        'PIPELINE_SLA',
        'DBT_TEST',
        'RECONCILIATION'
    )),
    CHECK (severity IN ('WARNING', 'ERROR', 'CRITICAL')),
    CHECK (JSONB_TYPEOF(settings) = 'object')
);

CREATE TABLE IF NOT EXISTS monitoring.metric_samples (
    sample_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    target_key TEXT NOT NULL,
    metric_key TEXT NOT NULL,
    evidence_key TEXT NOT NULL,
    metric_value NUMERIC NOT NULL,
    unit TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    source_run_id UUID REFERENCES ops.pipeline_runs(run_id),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (target_key, metric_key, evidence_key),

    CHECK (BTRIM(target_key) <> ''),
    CHECK (BTRIM(metric_key) <> ''),
    CHECK (BTRIM(evidence_key) <> ''),
    CHECK (BTRIM(unit) <> ''),
    CHECK (metric_value NOT IN (
        'NaN'::NUMERIC,
        'Infinity'::NUMERIC,
        '-Infinity'::NUMERIC
    ))
);

CREATE TABLE IF NOT EXISTS monitoring.evaluations (
    evaluation_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rule_key TEXT NOT NULL,
    rule_version INTEGER NOT NULL,
    evidence_key TEXT NOT NULL,
    source_system TEXT NOT NULL,
    source_run_id UUID REFERENCES ops.pipeline_runs(run_id),
    result TEXT NOT NULL,
    expected_value JSONB,
    observed_value JSONB,
    message TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    FOREIGN KEY (rule_key, rule_version)
        REFERENCES monitoring.rules(rule_key, rule_version),

    UNIQUE (rule_key, rule_version, evidence_key),
    UNIQUE (rule_key, rule_version, evaluation_id),

    CHECK (BTRIM(evidence_key) <> ''),
    CHECK (BTRIM(source_system) <> ''),
    CHECK (BTRIM(message) <> ''),
    CHECK (result IN (
        'PASSED',
        'FAILED',
        'UNKNOWN',
        'ERROR'
    ))
);

CREATE TABLE IF NOT EXISTS monitoring.incidents (
    incident_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rule_key TEXT NOT NULL,
    rule_version INTEGER NOT NULL,
    first_evaluation_id UUID NOT NULL,
    last_evaluation_id UUID NOT NULL,
    severity TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'OPEN',
    occurrence_count BIGINT NOT NULL DEFAULT 1,
    opened_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ,

    FOREIGN KEY (rule_key, rule_version)
        REFERENCES monitoring.rules(rule_key, rule_version),

    FOREIGN KEY (
        rule_key, rule_version, first_evaluation_id
    )
        REFERENCES monitoring.evaluations(
            rule_key, rule_version, evaluation_id
        ),

    FOREIGN KEY (
        rule_key, rule_version, last_evaluation_id
    )
        REFERENCES monitoring.evaluations(
            rule_key, rule_version, evaluation_id
        ),

    CHECK (severity IN ('WARNING', 'ERROR', 'CRITICAL')),
    CHECK (status IN ('OPEN', 'ACKNOWLEDGED', 'RESOLVED')),
    CHECK (occurrence_count >= 1),
    CHECK (updated_at >= opened_at),
    CHECK (
        (status = 'RESOLVED' AND resolved_at IS NOT NULL)
        OR
        (status <> 'RESOLVED' AND resolved_at IS NULL)
    ),
    CHECK (resolved_at IS NULL OR resolved_at >= opened_at)
);

CREATE UNIQUE INDEX IF NOT EXISTS
    idx_monitoring_active_incident
ON monitoring.incidents (rule_key, rule_version)
WHERE status IN ('OPEN', 'ACKNOWLEDGED');

CREATE TABLE IF NOT EXISTS monitoring.incident_events (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    incident_id UUID NOT NULL
        REFERENCES monitoring.incidents(incident_id),
    evaluation_id UUID
        REFERENCES monitoring.evaluations(evaluation_id),
    event_key TEXT NOT NULL,
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (incident_id, event_key),

    CHECK (BTRIM(event_key) <> ''),
    CHECK (BTRIM(message) <> ''),
    CHECK (event_type IN (
        'OPENED',
        'REOBSERVED',
        'ACKNOWLEDGED',
        'RESOLVED'
    ))
);

CREATE TABLE IF NOT EXISTS monitoring.alerts (
    alert_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id UUID NOT NULL UNIQUE
        REFERENCES monitoring.incident_events(event_id),
    severity TEXT NOT NULL,
    message TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CHECK (severity IN ('WARNING', 'ERROR', 'CRITICAL')),
    CHECK (BTRIM(message) <> '')
);

CREATE INDEX IF NOT EXISTS idx_monitoring_metric_history
ON monitoring.metric_samples (
    target_key, metric_key, observed_at DESC
);

CREATE INDEX IF NOT EXISTS idx_monitoring_evaluation_history
ON monitoring.evaluations (
    rule_key, rule_version, observed_at DESC
);

CREATE INDEX IF NOT EXISTS idx_monitoring_incident_status
ON monitoring.incidents (status, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_monitoring_event_history
ON monitoring.incident_events (incident_id, occurred_at);

GRANT USAGE ON SCHEMA monitoring
TO energygrid_ops_writer, energygrid_ops_reader;

GRANT SELECT ON ALL TABLES IN SCHEMA monitoring
TO energygrid_ops_writer, energygrid_ops_reader;

GRANT INSERT ON
    monitoring.rules,
    monitoring.metric_samples,
    monitoring.evaluations,
    monitoring.incidents,
    monitoring.incident_events,
    monitoring.alerts
TO energygrid_ops_writer;

GRANT UPDATE ON monitoring.incidents
TO energygrid_ops_writer;

INSERT INTO ops.schema_migrations (version, description)
VALUES ('002', 'Monitoring and observability schema')
ON CONFLICT (version) DO NOTHING;

COMMIT;
