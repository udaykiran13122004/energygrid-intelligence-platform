BEGIN;

DO $guard$
BEGIN
    IF current_database() NOT IN (
        'energygrid_ops',
        'energygrid_ops_test'
    ) OR current_user <> 'energygrid_admin' THEN
        RAISE EXCEPTION 'Unexpected migration identity';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM ops.schema_migrations
        WHERE version = '003'
          AND description = 'Unique incident evaluation event'
    ) THEN
        RAISE EXCEPTION 'Monitoring migration missing';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM ops.schema_migrations
        WHERE version = '004'
          AND description <> 'Agentic investigation schema'
    ) THEN
        RAISE EXCEPTION 'Conflicting migration version';
    END IF;
END
$guard$;

CREATE SCHEMA IF NOT EXISTS investigation
    AUTHORIZATION energygrid_admin;

REVOKE ALL ON SCHEMA investigation FROM PUBLIC;

CREATE TABLE IF NOT EXISTS investigation.cases (
    case_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    incident_id UUID NOT NULL
        REFERENCES monitoring.incidents(incident_id),

    trigger_evaluation_id UUID NOT NULL
        REFERENCES monitoring.evaluations(evaluation_id),

    request_key TEXT NOT NULL,
    workflow_version INTEGER NOT NULL,
    model_provider TEXT NOT NULL,
    model_name TEXT NOT NULL,

    status TEXT NOT NULL DEFAULT 'QUEUED',

    max_tool_calls INTEGER NOT NULL DEFAULT 12,
    max_model_calls INTEGER NOT NULL DEFAULT 4,
    tool_calls_used INTEGER NOT NULL DEFAULT 0,
    model_calls_used INTEGER NOT NULL DEFAULT 0,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    error_code TEXT,

    UNIQUE (incident_id, request_key),

    CHECK (BTRIM(request_key) <> ''),
    CHECK (workflow_version >= 1),
    CHECK (BTRIM(model_provider) <> ''),
    CHECK (BTRIM(model_name) <> ''),
    CHECK (max_tool_calls BETWEEN 1 AND 50),
    CHECK (max_model_calls BETWEEN 1 AND 10),
    CHECK (tool_calls_used BETWEEN 0 AND max_tool_calls),
    CHECK (model_calls_used BETWEEN 0 AND max_model_calls),

    CHECK (
        (status = 'QUEUED'
            AND started_at IS NULL
            AND finished_at IS NULL)
        OR
        (status = 'RUNNING'
            AND started_at IS NOT NULL
            AND finished_at IS NULL)
        OR
        (status IN ('SUCCEEDED', 'FAILED')
            AND started_at IS NOT NULL
            AND finished_at IS NOT NULL)
    ),

    CHECK (started_at IS NULL OR started_at >= created_at),
    CHECK (finished_at IS NULL OR finished_at >= started_at),
    CHECK (
        (status = 'FAILED' AND error_code IS NOT NULL)
        OR
        (status <> 'FAILED' AND error_code IS NULL)
    )
);

CREATE TABLE IF NOT EXISTS investigation.steps (
    step_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    case_id UUID NOT NULL
        REFERENCES investigation.cases(case_id),

    step_key TEXT NOT NULL,
    sequence_number INTEGER NOT NULL,
    agent_name TEXT NOT NULL,

    status TEXT NOT NULL DEFAULT 'RUNNING',

    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,

    output JSONB,
    error_code TEXT,

    UNIQUE (case_id, step_key),
    UNIQUE (case_id, sequence_number),
    UNIQUE (case_id, step_id),

    CHECK (BTRIM(step_key) <> ''),
    CHECK (BTRIM(agent_name) <> ''),
    CHECK (sequence_number >= 1),

    CHECK (
        (status = 'RUNNING' AND finished_at IS NULL)
        OR
        (status IN ('SUCCEEDED', 'FAILED')
            AND finished_at IS NOT NULL)
    ),

    CHECK (finished_at IS NULL OR finished_at >= started_at),

    CHECK (
        (status = 'FAILED' AND error_code IS NOT NULL)
        OR
        (status <> 'FAILED' AND error_code IS NULL)
    ),

    CHECK (
        output IS NULL OR JSONB_TYPEOF(output) = 'object'
    )
);

CREATE TABLE IF NOT EXISTS investigation.evidence (
    evidence_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    case_id UUID NOT NULL
        REFERENCES investigation.cases(case_id),

    evidence_key TEXT NOT NULL,
    source_system TEXT NOT NULL,
    source_reference TEXT NOT NULL,

    observed_at TIMESTAMPTZ,
    collected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    payload JSONB NOT NULL,
    payload_sha256 TEXT NOT NULL,

    UNIQUE (case_id, evidence_key),

    CHECK (BTRIM(evidence_key) <> ''),
    CHECK (BTRIM(source_system) <> ''),
    CHECK (BTRIM(source_reference) <> ''),
    CHECK (JSONB_TYPEOF(payload) = 'object'),
    CHECK (payload_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE TABLE IF NOT EXISTS investigation.model_calls (
    model_call_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    case_id UUID NOT NULL,
    step_id UUID NOT NULL,

    call_number INTEGER NOT NULL,

    provider TEXT NOT NULL,
    model_name TEXT NOT NULL,
    request_sha256 TEXT NOT NULL,
    response_sha256 TEXT,

    status TEXT NOT NULL DEFAULT 'RUNNING',

    input_tokens INTEGER,
    output_tokens INTEGER,

    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    error_code TEXT,

    FOREIGN KEY (case_id, step_id)
        REFERENCES investigation.steps(case_id, step_id),

    UNIQUE (case_id, call_number),

    CHECK (call_number >= 1),
    CHECK (BTRIM(provider) <> ''),
    CHECK (BTRIM(model_name) <> ''),
    CHECK (request_sha256 ~ '^[0-9a-f]{64}$'),

    CHECK (
        response_sha256 IS NULL
        OR response_sha256 ~ '^[0-9a-f]{64}$'
    ),

    CHECK (input_tokens IS NULL OR input_tokens >= 0),
    CHECK (output_tokens IS NULL OR output_tokens >= 0),

    CHECK (
        (status = 'RUNNING'
            AND finished_at IS NULL
            AND response_sha256 IS NULL
            AND error_code IS NULL)
        OR
        (status = 'SUCCEEDED'
            AND finished_at IS NOT NULL
            AND response_sha256 IS NOT NULL
            AND error_code IS NULL)
        OR
        (status = 'FAILED'
            AND finished_at IS NOT NULL
            AND error_code IS NOT NULL)
    ),

    CHECK (finished_at IS NULL OR finished_at >= started_at)
);

CREATE TABLE IF NOT EXISTS investigation.reports (
    report_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    case_id UUID NOT NULL UNIQUE
        REFERENCES investigation.cases(case_id),

    report JSONB NOT NULL,
    report_sha256 TEXT NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CHECK (JSONB_TYPEOF(report) = 'object'),
    CHECK (report_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE TABLE IF NOT EXISTS investigation.events (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    case_id UUID NOT NULL
        REFERENCES investigation.cases(case_id),

    event_key TEXT NOT NULL,
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,

    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,

    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (case_id, event_key),

    CHECK (BTRIM(event_key) <> ''),
    CHECK (BTRIM(event_type) <> ''),
    CHECK (BTRIM(message) <> ''),
    CHECK (JSONB_TYPEOF(metadata) = 'object')
);

CREATE INDEX IF NOT EXISTS idx_investigation_case_history
ON investigation.cases (incident_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_investigation_case_status
ON investigation.cases (status, created_at);

CREATE INDEX IF NOT EXISTS idx_investigation_evidence_source
ON investigation.evidence (case_id, source_system);

CREATE INDEX IF NOT EXISTS idx_investigation_event_history
ON investigation.events (case_id, occurred_at);

GRANT USAGE ON SCHEMA investigation
TO energygrid_ops_writer, energygrid_ops_reader;

GRANT SELECT ON ALL TABLES IN SCHEMA investigation
TO energygrid_ops_writer, energygrid_ops_reader;

GRANT INSERT ON
    investigation.cases,
    investigation.steps,
    investigation.evidence,
    investigation.model_calls,
    investigation.reports,
    investigation.events
TO energygrid_ops_writer;

GRANT UPDATE ON
    investigation.cases,
    investigation.steps,
    investigation.model_calls
TO energygrid_ops_writer;

INSERT INTO ops.schema_migrations (
    version, description
)
VALUES (
    '004', 'Agentic investigation schema'
)
ON CONFLICT (version) DO NOTHING;

COMMIT;
