
WITH expected AS (
    SELECT
        COLUMN1 AS dataset,
        COLUMN2 AS file_name,
        COLUMN3 AS expected_records
    FROM VALUES
    ('region', 'part-00000-tid-4915231263568122030-720de95a-e274-4aba-bc1c-c22c542cef2b-139-1.c000.snappy.parquet', 498442),
('region', 'part-00001-tid-4915231263568122030-720de95a-e274-4aba-bc1c-c22c542cef2b-135-1.c000.snappy.parquet', 498442),
('region', 'part-00002-tid-4915231263568122030-720de95a-e274-4aba-bc1c-c22c542cef2b-136-1.c000.snappy.parquet', 498444),
('region', 'part-00003-tid-4915231263568122030-720de95a-e274-4aba-bc1c-c22c542cef2b-137-1.c000.snappy.parquet', 498444),
('region', 'part-00004-tid-4915231263568122030-720de95a-e274-4aba-bc1c-c22c542cef2b-140-1.c000.snappy.parquet', 498443),
('region', 'part-00005-tid-4915231263568122030-720de95a-e274-4aba-bc1c-c22c542cef2b-138-1.c000.snappy.parquet', 498443),
('region', 'part-00006-tid-4915231263568122030-720de95a-e274-4aba-bc1c-c22c542cef2b-141-1.c000.snappy.parquet', 498443),
('region', 'part-00007-tid-4915231263568122030-720de95a-e274-4aba-bc1c-c22c542cef2b-142-1.c000.snappy.parquet', 498443),
('fuel', 'part-00000-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-146-1.c000.snappy.parquet', 435693),
('fuel', 'part-00001-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-150-1.c000.snappy.parquet', 435693),
('fuel', 'part-00002-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-151-1.c000.snappy.parquet', 435693),
('fuel', 'part-00003-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-147-1.c000.snappy.parquet', 435693),
('fuel', 'part-00004-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-152-1.c000.snappy.parquet', 435694),
('fuel', 'part-00005-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-153-1.c000.snappy.parquet', 435694),
('fuel', 'part-00006-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-154-1.c000.snappy.parquet', 435694),
('fuel', 'part-00007-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-148-1.c000.snappy.parquet', 435694),
('fuel', 'part-00008-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-155-1.c000.snappy.parquet', 435693),
('fuel', 'part-00009-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-156-1.c000.snappy.parquet', 435694),
('fuel', 'part-00010-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-149-1.c000.snappy.parquet', 435694),
('fuel', 'part-00011-tid-409003430934742072-594a6c43-2255-41b8-9112-a9a1e8bbcae9-157-1.c000.snappy.parquet', 435693),
('hourly_analytics', 'part-00000-tid-2328995577814534421-9a311546-c596-4945-9822-817e417a4406-162-1.c000.snappy.parquet', 266993),
('hourly_analytics', 'part-00001-tid-2328995577814534421-9a311546-c596-4945-9822-817e417a4406-163-1.c000.snappy.parquet', 266994),
('hourly_analytics', 'part-00002-tid-2328995577814534421-9a311546-c596-4945-9822-817e417a4406-164-1.c000.snappy.parquet', 266994),
('hourly_analytics', 'part-00003-tid-2328995577814534421-9a311546-c596-4945-9822-817e417a4406-165-1.c000.snappy.parquet', 266995),
('weather', 'part-00000-tid-7834565953458659898-9f5b17e7-c828-4b8a-a563-239953c0f29e-167-1.c000.snappy.parquet', 1488)
),
actual AS (

    SELECT
        'region' AS dataset,
        SPLIT_PART(METADATA$FILENAME, '/', -1) AS file_name,
        COUNT(*) AS staged_records
    FROM
        '@ENERGYGRID.LANDING.ENERGYGRID_TRANSFER_STAGE/run=7f1f9758b5f2473ca577c0727bf23eb2/region/'
        (
            FILE_FORMAT =>
            'ENERGYGRID.LANDING.ENERGYGRID_PARQUET_FORMAT'
        )
    GROUP BY 1, 2

UNION ALL

    SELECT
        'fuel' AS dataset,
        SPLIT_PART(METADATA$FILENAME, '/', -1) AS file_name,
        COUNT(*) AS staged_records
    FROM
        '@ENERGYGRID.LANDING.ENERGYGRID_TRANSFER_STAGE/run=7f1f9758b5f2473ca577c0727bf23eb2/fuel/'
        (
            FILE_FORMAT =>
            'ENERGYGRID.LANDING.ENERGYGRID_PARQUET_FORMAT'
        )
    GROUP BY 1, 2

UNION ALL

    SELECT
        'hourly_analytics' AS dataset,
        SPLIT_PART(METADATA$FILENAME, '/', -1) AS file_name,
        COUNT(*) AS staged_records
    FROM
        '@ENERGYGRID.LANDING.ENERGYGRID_TRANSFER_STAGE/run=7f1f9758b5f2473ca577c0727bf23eb2/hourly_analytics/'
        (
            FILE_FORMAT =>
            'ENERGYGRID.LANDING.ENERGYGRID_PARQUET_FORMAT'
        )
    GROUP BY 1, 2

UNION ALL

    SELECT
        'weather' AS dataset,
        SPLIT_PART(METADATA$FILENAME, '/', -1) AS file_name,
        COUNT(*) AS staged_records
    FROM
        '@ENERGYGRID.LANDING.ENERGYGRID_TRANSFER_STAGE/run=7f1f9758b5f2473ca577c0727bf23eb2/weather/'
        (
            FILE_FORMAT =>
            'ENERGYGRID.LANDING.ENERGYGRID_PARQUET_FORMAT'
        )
    GROUP BY 1, 2

),
reconciliation AS (
    SELECT
        COALESCE(e.dataset, a.dataset) AS dataset,
        e.file_name AS expected_file,
        a.file_name AS staged_file,
        e.expected_records,
        a.staged_records,
        IFF(
            e.file_name IS NOT NULL
            AND a.file_name IS NOT NULL
            AND e.expected_records = a.staged_records,
            0, 1
        ) AS mismatch
    FROM expected e
    FULL OUTER JOIN actual a
        ON e.dataset = a.dataset
        AND e.file_name = a.file_name
)
SELECT
    dataset,
    COUNT(expected_file) AS expected_files,
    COUNT(staged_file) AS staged_files,
    SUM(expected_records) AS expected_records,
    SUM(staged_records) AS staged_records,
    SUM(mismatch) AS mismatched_files,
    IFF(SUM(mismatch) = 0, 'PASSED', 'FAILED') AS status
FROM reconciliation
GROUP BY dataset
ORDER BY dataset;
