import hashlib
import json
import sqlite3

from src.settings import get_storage_path

from src.streaming.event_contract import encode_json

from src.streaming.historical_baseline import (
    iter_baseline_events
)


def connect_ledger(config=None):

    path = (
        get_storage_path("checkpoint_directory", config)
        / "kafka_publication.sqlite3"
    )

    connection = sqlite3.connect(
        path,
        timeout=15
    )

    connection.execute("PRAGMA journal_mode=DELETE")

    connection.execute("PRAGMA synchronous=FULL")

    connection.execute("""
        CREATE TABLE IF NOT EXISTS publication_ledger (
            event_id TEXT PRIMARY KEY,
            observation_id TEXT NOT NULL,
            dataset TEXT NOT NULL,
            ingestion_mode TEXT NOT NULL,
            content_sha256 TEXT NOT NULL,
            topic TEXT NOT NULL,
            partition_id INTEGER,
            kafka_offset INTEGER,
            state TEXT NOT NULL CHECK (
                state IN ('PENDING', 'ACKNOWLEDGED')
            ),
            UNIQUE (topic, partition_id, kafka_offset),
            CHECK (
                (
                    state = 'PENDING'
                    AND partition_id IS NULL
                    AND kafka_offset IS NULL
                )
                OR
                (
                    state = 'ACKNOWLEDGED'
                    AND partition_id IS NOT NULL
                    AND partition_id >= 0
                    AND kafka_offset IS NOT NULL
                    AND kafka_offset >= 0
                )
            )
        )
    """)

    connection.execute("""
        CREATE INDEX IF NOT EXISTS idx_observation_id
        ON publication_ledger(observation_id)
    """)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS ledger_metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
    """)

    connection.commit()

    return connection


def seed_historical_ledger(config=None):

    directory = (
        get_storage_path("audit_directory", config)
        / "kafka_replay"
    )

    journals = list(
        directory.glob("historical-replay-*.jsonl")
    )

    if len(journals) != 1:

        raise ValueError("Historical replay audit unavailable")

    content = journals[0].read_bytes()

    journal_hash = hashlib.sha256(content).hexdigest()

    journal = [
        json.loads(line)
        for line in content.splitlines()
    ]

    if journal[-1]["status"] != "COMPLETED":

        raise ValueError("Historical replay incomplete")

    baseline = journal[-1]

    verified = False

    for path in directory.glob(
        "historical-reconciliation-*.json"
    ):

        evidence = json.loads(path.read_text())

        if (
            evidence["status"] == "PASSED"
            and evidence["replay_run_id"] == baseline["run_id"]
            and evidence["replay_audit_sha256"] == journal_hash
            and evidence["consumed_records"]
            == baseline["acknowledged_records"]
        ):

            verified = True

            break

    if not verified:

        raise ValueError(
            "Historical delivery reconciliation unavailable"
        )

    receipts = {}

    for item in journal[1:-1]:

        if item["status"] != "BATCH_ACKNOWLEDGED":

            raise ValueError("Unexpected historical audit status")

        for receipt in item["report"]["receipts"]:

            event_id = receipt["event_id"]

            if event_id in receipts:

                raise ValueError("Duplicate historical receipt")

            receipts[event_id] = receipt

    rows = []

    for event in iter_baseline_events(config):

        receipt = receipts[event["event_id"]]

        rows.append((
            event["event_id"],
            event["observation_id"],
            event["dataset"],
            event["ingestion_mode"],
            hashlib.sha256(
                encode_json(event)
            ).hexdigest(),
            receipt["topic"],
            receipt["partition"],
            receipt["offset"],
            "ACKNOWLEDGED"
        ))

    if not (
        len(rows)
        == len(receipts)
        == baseline["acknowledged_records"]
    ):

        raise ValueError("Historical ledger inventory mismatch")

    connection = connect_ledger(config)

    try:

        with connection:

            connection.execute("BEGIN IMMEDIATE")

            previous = connection.execute("""
                SELECT value FROM ledger_metadata
                WHERE key = 'historical_replay_run_id'
            """).fetchone()

            if previous is None:

                existing = connection.execute("""
                    SELECT COUNT(*) FROM publication_ledger
                """).fetchone()[0]

                if existing != 0:

                    raise ValueError("Uninitialized nonempty ledger")

                connection.executemany("""
                    INSERT INTO publication_ledger
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, rows)

                connection.execute("""
                    INSERT INTO ledger_metadata
                    VALUES ('historical_replay_run_id', ?)
                """, (baseline["run_id"],))

                status = "INITIALIZED"

            else:

                if previous[0] != baseline["run_id"]:

                    raise ValueError("Historical replay identity mismatch")

                existing_rows = connection.execute("""
                    SELECT *
                    FROM publication_ledger
                    WHERE ingestion_mode = 'historical_replay'
                """).fetchall()

                if set(existing_rows) != set(rows):

                    raise ValueError("Historical ledger content mismatch")

                status = "REUSED"

        print("Ledger status:", status)

        print("Verified historical acknowledgements:", len(rows))

        print("HISTORICAL PUBLICATION LEDGER: PASSED")

    finally:

        connection.close()


if __name__ == "__main__":

    seed_historical_ledger()
