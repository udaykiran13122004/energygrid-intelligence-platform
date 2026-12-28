-- ENERGYGRID INTELLIGENCE PLATFORM
-- MILESTONE 11: OPERATIONAL LIFECYCLE VALIDATION

BEGIN;

SET LOCAL ROLE energygrid_ops_writer;

DO $validation$
DECLARE
    v_pipeline TEXT := '__m11_fixture_' || gen_random_uuid()::TEXT;
    v_run UUID;
    v_attempt_one UUID;
    v_attempt_two UUID;
    v_affected INTEGER;
BEGIN

    INSERT INTO ops.pipeline_registry (
        pipeline_key,
        pipeline_name,
        description
    )
    VALUES (
        v_pipeline,
        'Lifecycle Validation Fixture',
        'Temporary operational metadata test'
    );

    INSERT INTO ops.pipeline_runs (
        pipeline_key,
        idempotency_key,
        trigger_type
    )
    VALUES (
        v_pipeline,
        'validation-run-001',
        'MANUAL'
    )
    RETURNING run_id INTO v_run;

    RAISE NOTICE 'PASS 01: Pipeline registration and run creation';

    INSERT INTO ops.pipeline_runs (
        pipeline_key,
        idempotency_key,
        trigger_type
    )
    VALUES (
        v_pipeline,
        'validation-run-001',
        'MANUAL'
    )
    ON CONFLICT (
        pipeline_key,
        idempotency_key
    )
    DO NOTHING;

    GET DIAGNOSTICS v_affected = ROW_COUNT;

    IF v_affected <> 0 THEN
        RAISE EXCEPTION 'Duplicate run was created';
    END IF;

    RAISE NOTICE 'PASS 02: Duplicate run prevention';

    UPDATE ops.pipeline_runs
    SET
        status = 'RUNNING',
        started_at = clock_timestamp()
    WHERE run_id = v_run
      AND status = 'QUEUED';

    INSERT INTO ops.run_events (
        run_id,
        event_type,
        message
    )
    VALUES (
        v_run,
        'PIPELINE_STARTED',
        'Fixture pipeline started'
    );

    RAISE NOTICE 'PASS 03: Pipeline execution tracking';

    INSERT INTO ops.task_attempts (
        run_id,
        task_key,
        attempt_number,
        status,
        started_at
    )
    VALUES (
        v_run,
        'extract_data',
        1,
        'RUNNING',
        clock_timestamp()
    )
    RETURNING task_attempt_id
    INTO v_attempt_one;

    UPDATE ops.task_attempts
    SET
        status = 'FAILED',
        finished_at = clock_timestamp(),
        error_code = 'FIXTURE_FAILURE',
        error_message = 'Simulated retryable failure'
    WHERE task_attempt_id = v_attempt_one;

    INSERT INTO ops.run_events (
        run_id,
        task_attempt_id,
        event_type,
        severity,
        message
    )
    VALUES (
        v_run,
        v_attempt_one,
        'TASK_FAILED',
        'ERROR',
        'Simulated task failure'
    );

    RAISE NOTICE 'PASS 04: Failed task attempt tracking';

    INSERT INTO ops.task_attempts (
        run_id,
        task_key,
        attempt_number,
        status,
        started_at
    )
    VALUES (
        v_run,
        'extract_data',
        2,
        'RUNNING',
        clock_timestamp()
    )
    RETURNING task_attempt_id
    INTO v_attempt_two;

    UPDATE ops.task_attempts
    SET
        status = 'SUCCEEDED',
        finished_at = clock_timestamp(),
        records_read = 100,
        records_written = 100
    WHERE task_attempt_id = v_attempt_two;

    INSERT INTO ops.run_events (
        run_id,
        task_attempt_id,
        event_type,
        message
    )
    VALUES (
        v_run,
        v_attempt_two,
        'TASK_SUCCEEDED',
        'Fixture retry completed'
    );

    IF (
        SELECT COUNT(*)
        FROM ops.task_attempts
        WHERE run_id = v_run
          AND task_key = 'extract_data'
    ) <> 2 THEN
        RAISE EXCEPTION 'Retry history mismatch';
    END IF;

    RAISE NOTICE 'PASS 05: Successful retry and attempt history';

    INSERT INTO ops.quality_checks (
        run_id,
        check_key,
        result,
        severity,
        expected_value,
        observed_value,
        message
    )
    VALUES (
        v_run,
        'row_count_reconciliation',
        'PASSED',
        'ERROR',
        '100'::JSONB,
        '100'::JSONB,
        'Synthetic fixture counts reconciled'
    );

    RAISE NOTICE 'PASS 06: Quality check registration';

    INSERT INTO ops.artifacts (
        run_id,
        artifact_key,
        data_layer,
        artifact_type,
        artifact_uri,
        record_count
    )
    VALUES (
        v_run,
        'fixture_output',
        'RAW',
        'JSON',
        'fixture://energygrid/lifecycle-validation',
        100
    );

    RAISE NOTICE 'PASS 07: Artifact metadata registration';

    UPDATE ops.pipeline_runs
    SET
        status = 'SUCCEEDED',
        finished_at = clock_timestamp()
    WHERE run_id = v_run
      AND status = 'RUNNING';

    INSERT INTO ops.checkpoints (
        pipeline_key,
        stream_key,
        partition_key,
        position,
        updated_by_run_id
    )
    VALUES (
        v_pipeline,
        'fixture_stream',
        'default',
        '{"offset": 100}'::JSONB,
        v_run
    );

    INSERT INTO ops.run_events (
        run_id,
        event_type,
        message
    )
    VALUES (
        v_run,
        'PIPELINE_SUCCEEDED',
        'Fixture pipeline completed'
    );

    RAISE NOTICE 'PASS 08: Pipeline completion and checkpoint';

    BEGIN

        INSERT INTO ops.task_attempts (
            run_id,
            task_key,
            attempt_number
        )
        VALUES (
            v_run,
            'invalid_attempt',
            0
        );

        RAISE EXCEPTION 'Invalid attempt was accepted';

    EXCEPTION
        WHEN check_violation THEN
            RAISE NOTICE 'PASS 09: Invalid attempt rejected';
    END;

    BEGIN

        UPDATE ops.run_events
        SET message = 'Unauthorized modification'
        WHERE run_id = v_run;

        RAISE EXCEPTION 'Audit modification was accepted';

    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS 10: Audit modification blocked';
    END;

    IF (
        SELECT COUNT(*)
        FROM ops.run_events
        WHERE run_id = v_run
    ) <> 4 THEN
        RAISE EXCEPTION 'Audit event count mismatch';
    END IF;

    RAISE NOTICE 'PASS 11: Audit event reconciliation';

END
$validation$;

RESET ROLE;

SET LOCAL ROLE energygrid_ops_reader;

DO $reader_validation$
BEGIN

    PERFORM 1 FROM ops.pipeline_runs LIMIT 1;

    RAISE NOTICE 'PASS 12: Reader access validated';

    BEGIN

        INSERT INTO ops.pipeline_registry (
            pipeline_key,
            pipeline_name
        )
        VALUES (
            '__m11_fixture_reader',
            'Unauthorized reader fixture'
        );

        RAISE EXCEPTION 'Reader write was accepted';

    EXCEPTION
        WHEN insufficient_privilege THEN
            RAISE NOTICE 'PASS 13: Unauthorized reader write blocked';
    END;

END
$reader_validation$;

RESET ROLE;

ROLLBACK;

SELECT
    COUNT(*) AS remaining_fixture_records,
    CASE
        WHEN COUNT(*) = 0 THEN 'PASSED'
        ELSE 'FAILED'
    END AS cleanup_status
FROM ops.pipeline_registry
WHERE starts_with(
    pipeline_key,
    '__m11_fixture_'
);
