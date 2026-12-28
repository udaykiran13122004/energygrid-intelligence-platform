-- ============================================================
-- ENERGYGRID INTELLIGENCE PLATFORM
-- MILESTONE 11: OPERATIONAL METADATA SCHEMA
-- DATABASE: energygrid_ops
-- VERSION: 001
-- ============================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS ops
    AUTHORIZATION energygrid_admin;

REVOKE ALL ON SCHEMA ops FROM PUBLIC;

-- ============================================================
-- 1. SCHEMA MIGRATIONS
-- ============================================================

CREATE TABLE IF NOT EXISTS ops.schema_migrations (

    version TEXT PRIMARY KEY,

    description TEXT NOT NULL,

    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()

);

-- ============================================================
-- 2. PIPELINE REGISTRY
-- ============================================================

CREATE TABLE IF NOT EXISTS ops.pipeline_registry (

    pipeline_key TEXT PRIMARY KEY,

    pipeline_name TEXT NOT NULL,

    description TEXT,

    is_enabled BOOLEAN NOT NULL DEFAULT TRUE,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CHECK (BTRIM(pipeline_key) <> ''),

    CHECK (BTRIM(pipeline_name) <> '')

);

-- ============================================================
-- 3. PIPELINE RUNS
-- ============================================================

CREATE TABLE IF NOT EXISTS ops.pipeline_runs (

    run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    pipeline_key TEXT NOT NULL
        REFERENCES ops.pipeline_registry(pipeline_key),

    idempotency_key TEXT NOT NULL,

    trigger_type TEXT NOT NULL,

    status TEXT NOT NULL DEFAULT 'QUEUED',

    logical_window_start TIMESTAMPTZ,

    logical_window_end TIMESTAMPTZ,

    external_run_id TEXT,

    source_transfer_run_id TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    started_at TIMESTAMPTZ,

    finished_at TIMESTAMPTZ,

    error_code TEXT,

    error_message TEXT,

    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,

    UNIQUE (pipeline_key, idempotency_key),

    UNIQUE (pipeline_key, run_id),

    CHECK (BTRIM(idempotency_key) <> ''),

    CHECK (
        trigger_type IN (
            'MANUAL',
            'SCHEDULED',
            'BACKFILL',
            'REPLAY',
            'RECOVERY'
        )
    ),

    CHECK (
        status IN (
            'QUEUED',
            'RUNNING',
            'SUCCEEDED',
            'FAILED',
            'CANCELLED'
        )
    ),

    CHECK (
        (
            logical_window_start IS NULL
            AND logical_window_end IS NULL
        )
        OR (
            logical_window_start IS NOT NULL
            AND logical_window_end IS NOT NULL
            AND logical_window_end > logical_window_start
        )
    ),

    CHECK (
        finished_at IS NULL
        OR started_at IS NULL
        OR finished_at >= started_at
    ),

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

        OR

        (status = 'CANCELLED'
            AND finished_at IS NOT NULL)
    ),

    CHECK (JSONB_TYPEOF(metadata) = 'object')

);

-- ============================================================
-- 4. TASK ATTEMPTS
-- ============================================================

CREATE TABLE IF NOT EXISTS ops.task_attempts (

    task_attempt_id UUID PRIMARY KEY
        DEFAULT gen_random_uuid(),

    run_id UUID NOT NULL
        REFERENCES ops.pipeline_runs(run_id),

    task_key TEXT NOT NULL,

    attempt_number INTEGER NOT NULL,

    status TEXT NOT NULL DEFAULT 'PENDING',

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    started_at TIMESTAMPTZ,

    finished_at TIMESTAMPTZ,

    records_read BIGINT,

    records_written BIGINT,

    error_code TEXT,

    error_message TEXT,

    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,

    UNIQUE (run_id, task_key, attempt_number),

    UNIQUE (run_id, task_attempt_id),

    CHECK (BTRIM(task_key) <> ''),

    CHECK (attempt_number >= 1),

    CHECK (
        status IN (
            'PENDING',
            'RUNNING',
            'SUCCEEDED',
            'FAILED',
            'SKIPPED',
            'CANCELLED'
        )
    ),

    CHECK (
        records_read IS NULL
        OR records_read >= 0
    ),

    CHECK (
        records_written IS NULL
        OR records_written >= 0
    ),

    CHECK (
        finished_at IS NULL
        OR started_at IS NULL
        OR finished_at >= started_at
    ),

    CHECK (
        (status = 'PENDING'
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

        OR

        (status IN ('SKIPPED', 'CANCELLED')
            AND finished_at IS NOT NULL)
    ),

    CHECK (JSONB_TYPEOF(metadata) = 'object')

);

-- ============================================================
-- 5. RUN EVENTS: APPEND-ONLY APPLICATION AUDIT HISTORY
-- ============================================================

CREATE TABLE IF NOT EXISTS ops.run_events (

    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    run_id UUID NOT NULL
        REFERENCES ops.pipeline_runs(run_id),

    task_attempt_id UUID,

    event_type TEXT NOT NULL,

    severity TEXT NOT NULL DEFAULT 'INFO',

    message TEXT NOT NULL,

    event_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,

    FOREIGN KEY (run_id, task_attempt_id)
        REFERENCES ops.task_attempts(
            run_id,
            task_attempt_id
        ),

    CHECK (BTRIM(event_type) <> ''),

    CHECK (
        severity IN (
            'DEBUG',
            'INFO',
            'WARNING',
            'ERROR'
        )
    ),

    CHECK (JSONB_TYPEOF(metadata) = 'object')

);

-- ============================================================
-- 6. INCREMENTAL CHECKPOINTS
-- ============================================================

CREATE TABLE IF NOT EXISTS ops.checkpoints (

    pipeline_key TEXT NOT NULL
        REFERENCES ops.pipeline_registry(pipeline_key),

    stream_key TEXT NOT NULL,

    partition_key TEXT NOT NULL DEFAULT 'default',

    position JSONB NOT NULL,

    revision BIGINT NOT NULL DEFAULT 1,

    updated_by_run_id UUID NOT NULL,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (
        pipeline_key,
        stream_key,
        partition_key
    ),

    FOREIGN KEY (pipeline_key, updated_by_run_id)
        REFERENCES ops.pipeline_runs(
            pipeline_key,
            run_id
        ),

    CHECK (BTRIM(stream_key) <> ''),

    CHECK (BTRIM(partition_key) <> ''),

    CHECK (revision >= 1),

    CHECK (JSONB_TYPEOF(position) = 'object')

);

-- ============================================================
-- 7. DATA QUALITY CHECKS
-- ============================================================

CREATE TABLE IF NOT EXISTS ops.quality_checks (

    quality_check_id UUID PRIMARY KEY
        DEFAULT gen_random_uuid(),

    run_id UUID NOT NULL
        REFERENCES ops.pipeline_runs(run_id),

    check_key TEXT NOT NULL,

    attempt_number INTEGER NOT NULL DEFAULT 1,

    result TEXT NOT NULL,

    severity TEXT NOT NULL DEFAULT 'ERROR',

    expected_value JSONB,

    observed_value JSONB,

    message TEXT,

    checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,

    UNIQUE (
        run_id,
        check_key,
        attempt_number
    ),

    CHECK (BTRIM(check_key) <> ''),

    CHECK (attempt_number >= 1),

    CHECK (
        result IN (
            'PASSED',
            'FAILED',
            'WARNING',
            'SKIPPED'
        )
    ),

    CHECK (
        severity IN (
            'WARNING',
            'ERROR'
        )
    ),

    CHECK (JSONB_TYPEOF(metadata) = 'object')

);

-- ============================================================
-- 8. PIPELINE ARTIFACTS
-- ============================================================

CREATE TABLE IF NOT EXISTS ops.artifacts (

    artifact_id UUID PRIMARY KEY
        DEFAULT gen_random_uuid(),

    run_id UUID NOT NULL
        REFERENCES ops.pipeline_runs(run_id),

    artifact_key TEXT NOT NULL,

    data_layer TEXT NOT NULL,

    artifact_type TEXT NOT NULL,

    artifact_uri TEXT NOT NULL,

    record_count BIGINT,

    size_bytes BIGINT,

    sha256_checksum TEXT,

    registered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,

    UNIQUE (run_id, artifact_key),

    CHECK (BTRIM(artifact_key) <> ''),

    CHECK (BTRIM(artifact_uri) <> ''),

    CHECK (
        data_layer IN (
            'RAW',
            'BRONZE',
            'SILVER',
            'GOLD',
            'AUDIT'
        )
    ),

    CHECK (
        record_count IS NULL
        OR record_count >= 0
    ),

    CHECK (
        size_bytes IS NULL
        OR size_bytes >= 0
    ),

    CHECK (
        sha256_checksum IS NULL
        OR sha256_checksum ~ '^[0-9a-fA-F]{64}$'
    ),

    CHECK (JSONB_TYPEOF(metadata) = 'object')

);

-- ============================================================
-- OPERATIONAL QUERY INDEXES
-- ============================================================

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status
    ON ops.pipeline_runs(status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_history
    ON ops.pipeline_runs(pipeline_key, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_task_attempts_run_status
    ON ops.task_attempts(run_id, status);

CREATE INDEX IF NOT EXISTS idx_run_events_history
    ON ops.run_events(run_id, event_at DESC);

CREATE INDEX IF NOT EXISTS idx_quality_checks_history
    ON ops.quality_checks(run_id, checked_at DESC);

CREATE INDEX IF NOT EXISTS idx_artifacts_run_layer
    ON ops.artifacts(run_id, data_layer);

CREATE INDEX IF NOT EXISTS idx_checkpoints_updated
    ON ops.checkpoints(updated_at DESC);

-- ============================================================
-- LEAST-PRIVILEGE ACCESS GROUPS
-- ============================================================

DO $roles$
BEGIN

    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'energygrid_ops_writer'
    ) THEN

        CREATE ROLE energygrid_ops_writer NOLOGIN;

    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'energygrid_ops_reader'
    ) THEN

        CREATE ROLE energygrid_ops_reader NOLOGIN;

    END IF;

END
$roles$;

GRANT CONNECT ON DATABASE energygrid_ops
    TO energygrid_ops_writer, energygrid_ops_reader;

GRANT USAGE ON SCHEMA ops
    TO energygrid_ops_writer, energygrid_ops_reader;

GRANT SELECT ON ALL TABLES IN SCHEMA ops
    TO energygrid_ops_writer, energygrid_ops_reader;

GRANT INSERT, UPDATE ON

    ops.pipeline_registry,
    ops.pipeline_runs,
    ops.task_attempts,
    ops.checkpoints

TO energygrid_ops_writer;

GRANT INSERT ON

    ops.run_events,
    ops.quality_checks,
    ops.artifacts

TO energygrid_ops_writer;

-- ============================================================
-- REGISTER BASELINE SCHEMA MIGRATION
-- ============================================================

INSERT INTO ops.schema_migrations (
    version,
    description
)
VALUES (
    '001',
    'Initial EnergyGrid operational metadata schema'
)
ON CONFLICT (version) DO NOTHING;

COMMIT;
