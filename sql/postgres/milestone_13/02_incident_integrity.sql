BEGIN;

DO $guard$
BEGIN
    IF current_database() NOT IN (
        'energygrid_ops', 'energygrid_ops_test'
    ) OR current_user <> 'energygrid_admin' THEN

        RAISE EXCEPTION 'Unexpected migration identity';

    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM ops.schema_migrations
        WHERE version = '002'
          AND description = 'Monitoring and observability schema'
    ) THEN
        RAISE EXCEPTION 'Monitoring schema migration missing';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM ops.schema_migrations
        WHERE version = '003'
          AND description <> 'Unique incident evaluation event'
    ) THEN
        RAISE EXCEPTION 'Conflicting migration version';
    END IF;
END
$guard$;

CREATE UNIQUE INDEX IF NOT EXISTS idx_monitoring_evaluation_event
ON monitoring.incident_events (evaluation_id)
WHERE evaluation_id IS NOT NULL;

INSERT INTO ops.schema_migrations (
    version, description
)
VALUES ('003', 'Unique incident evaluation event')
ON CONFLICT (version) DO NOTHING;

COMMIT;
