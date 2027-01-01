import hashlib
import json
import sqlite3

from src.streaming.event_contract import encode_json, validate_event


def connect_sink(path):

    connection = sqlite3.connect(path, timeout=15)

    connection.execute("PRAGMA journal_mode=DELETE")
    connection.execute("PRAGMA synchronous=FULL")
    connection.execute("PRAGMA foreign_keys=ON")

    connection.execute("""
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id TEXT PRIMARY KEY,
            observation_id TEXT NOT NULL,
            dataset TEXT NOT NULL,
            event_json BLOB NOT NULL
        )
    """)

    connection.execute("""
        CREATE INDEX IF NOT EXISTS idx_sink_observation
        ON processed_events(observation_id)
    """)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS processed_receipts (
            topic TEXT NOT NULL,
            partition_id INTEGER NOT NULL CHECK(partition_id >= 0),
            kafka_offset INTEGER NOT NULL CHECK(kafka_offset >= 0),
            event_id TEXT NOT NULL,
            content_sha256 TEXT NOT NULL,
            PRIMARY KEY(topic, partition_id, kafka_offset),
            FOREIGN KEY(event_id)
                REFERENCES processed_events(event_id)
        )
    """)

    connection.commit()

    return connection


def event_identity(event):

    return encode_json(
        {
            "schema_version": event["schema_version"],
            "observation_id": event["observation_id"],
            "dataset": event["dataset"],
            "payload": event["payload"],
        }
    )


def persist_batch(connection, batch, config=None):

    if not 1 <= len(batch) <= 500:
        raise ValueError("Invalid sink batch size")

    report = {
        "processed_records": len(batch),
        "new_events": 0,
        "duplicate_events": 0,
        "redelivered_offsets": 0,
        "new_receipts": 0,
    }

    with connection:
        connection.execute("BEGIN IMMEDIATE")

        for row in batch:
            event = validate_event(row["event"], config)

            content = encode_json(event)

            digest = hashlib.sha256(content).hexdigest()

            position = (row["topic"], row["partition"], row["offset"])

            existing_receipt = connection.execute(
                """
                SELECT event_id, content_sha256
                FROM processed_receipts
                WHERE topic = ?
                AND partition_id = ?
                AND kafka_offset = ?
            """,
                position,
            ).fetchone()

            if existing_receipt is not None:
                if existing_receipt != (event["event_id"], digest):
                    raise ValueError("Kafka position content mismatch")

                report["redelivered_offsets"] += 1

                continue

            existing_event = connection.execute(
                """
                SELECT event_json
                FROM processed_events
                WHERE event_id = ?
            """,
                (event["event_id"],),
            ).fetchone()

            if existing_event is None:
                connection.execute(
                    """
                    INSERT INTO processed_events
                    VALUES (?, ?, ?, ?)
                """,
                    (
                        event["event_id"],
                        event["observation_id"],
                        event["dataset"],
                        content,
                    ),
                )

                report["new_events"] += 1

            else:
                original = json.loads(existing_event[0])

                if event_identity(original) != event_identity(event):
                    raise ValueError("Duplicate event identity mismatch")

                report["duplicate_events"] += 1

            connection.execute(
                """
                INSERT INTO processed_receipts
                VALUES (?, ?, ?, ?, ?)
            """,
                (*position, event["event_id"], digest),
            )

            report["new_receipts"] += 1

    return report
