import argparse
import hashlib
import json
import re
import uuid

from collections import Counter

from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from src.settings import load_config, get_storage_path

from src.streaming.kafka_config import load_kafka_config

from src.streaming.raw_events import iter_raw_events

from src.streaming.event_contract import encode_json

from src.streaming.publication_ledger import connect_ledger

from src.streaming.event_producer import (
    MAX_BATCH_SIZE,
    KafkaPublishError,
    create_producer,
    prepare_batch,
    publish_batch
)

from src.streaming.historical_replay import (
    read_topic_offsets,
    write_audit
)


def load_poll_events(poll_id, config):

    if not re.fullmatch(r"[0-9a-f]{32}", poll_id):
        raise ValueError("Invalid poll identifier")

    directory = (
        get_storage_path("audit_directory", config)
        / "incremental_poll"
    )

    path = directory / f"poll-{poll_id}.json"

    report = json.loads(path.read_text())

    if (
        report["run_id"] != poll_id
        or report["status"] != "READY"
        or report["ingestion_mode"] != "incremental_poll"
    ):
        raise ValueError("Poll is not ready for publication")

    publications = report["publications"]

    if (
        len(publications) != 2
        or {item["dataset"] for item in publications}
        != {"region_data", "fuel_data"}
    ):
        raise ValueError("Unexpected poll publications")

    events = list(iter_raw_events(
        config,
        publication_paths=[
            item["publication_path"]
            for item in publications
        ],
        mode="incremental_poll"
    ))

    ids = {event["event_id"] for event in events}

    digest = hashlib.sha256(
        "\n".join(sorted(ids)).encode("utf-8")
    ).hexdigest()

    if not (
        len(events)
        == len(ids)
        == report["record_count"]
        == report["unique_event_ids"]
        and digest == report["event_id_sha256"]
    ):
        raise ValueError("Poll inventory mismatch")

    expected = Counter({
        (
            f"eia_{item['dataset']}",
            item["content_sha256"]
        ): item["record_count"]
        for item in publications
    })

    actual = Counter(
        (
            event["dataset"],
            event["source"]["revision_sha256"]
        )
        for event in events
    )

    if expected != actual:
        raise ValueError("Poll publication evidence mismatch")

    events.sort(key=lambda event: (
        event["dataset"],
        event["partition_key"],
        event["event_time_utc"],
        event["event_id"]
    ))

    return events


def require_ready_ledger(connection):

    initialized = connection.execute("""
        SELECT value FROM ledger_metadata
        WHERE key = 'historical_replay_run_id'
    """).fetchone()

    if initialized is None:
        raise RuntimeError("Historical ledger not initialized")

    pending = connection.execute("""
        SELECT COUNT(*) FROM publication_ledger
        WHERE state = 'PENDING'
    """).fetchone()[0]

    if pending:
        raise RuntimeError(
            "Unresolved pending publications require reconciliation"
        )


def ledger_offsets(connection, settings):

    offsets = {
        f"{topic}:{partition}": 0
        for topic in settings["topics"].values()
        for partition in range(settings["partitions"])
    }

    rows = connection.execute("""
        SELECT topic, partition_id,
               COUNT(*), MIN(kafka_offset), MAX(kafka_offset)
        FROM publication_ledger
        WHERE state = 'ACKNOWLEDGED'
        GROUP BY topic, partition_id
    """).fetchall()

    for topic, partition, count, low, high in rows:

        key = f"{topic}:{partition}"

        if key not in offsets:
            raise ValueError("Unexpected ledger partition")

        if low != 0 or high + 1 != count:
            raise ValueError("Noncontiguous ledger offsets")

        offsets[key] = high + 1

    return offsets


def verify_broker(connection, admin, settings):

    expected = ledger_offsets(connection, settings)

    actual = read_topic_offsets(admin, settings)

    if expected != actual:
        raise RuntimeError("Ledger and broker offsets disagree")

    requests = {
        TopicPartition(topic, partition): OffsetSpec.earliest()
        for topic in settings["topics"].values()
        for partition in range(settings["partitions"])
    }

    earliest = admin.list_offsets(
        requests,
        request_timeout=15
    )

    for future in earliest.values():

        if future.result(timeout=20).offset != 0:
            raise RuntimeError("Kafka retention removed baseline data")

    return actual


def select_events(connection, events):

    selected = []

    skipped = 0
    new_observations = 0
    revised_observations = 0

    observations = set()

    for event in events:

        observation_id = event["observation_id"]

        if observation_id in observations:
            raise ValueError("Duplicate observation within poll")

        observations.add(observation_id)

        existing = connection.execute("""
            SELECT observation_id, dataset, state
            FROM publication_ledger
            WHERE event_id = ?
        """, (event["event_id"],)).fetchone()

        if existing is not None:

            if existing != (
                observation_id,
                event["dataset"],
                "ACKNOWLEDGED"
            ):
                raise ValueError("Existing event identity mismatch")

            skipped += 1
            continue

        previous = connection.execute("""
            SELECT 1 FROM publication_ledger
            WHERE observation_id = ?
            LIMIT 1
        """, (observation_id,)).fetchone()

        if previous is None:
            new_observations += 1
        else:
            revised_observations += 1

        selected.append(event)

    return selected, {
        "input_events": len(events),
        "skipped_events": skipped,
        "new_observations": new_observations,
        "revised_observations": revised_observations,
        "selected_events": len(selected)
    }


def reserve_batch(connection, batch, config):

    prepare_batch(batch, config)

    settings = load_kafka_config(config)

    rows = [
        (
            event["event_id"],
            event["observation_id"],
            event["dataset"],
            event["ingestion_mode"],
            hashlib.sha256(encode_json(event)).hexdigest(),
            settings["topics"][event["dataset"]],
            None,
            None,
            "PENDING"
        )
        for event in batch
    ]

    with connection:

        connection.execute("BEGIN IMMEDIATE")

        require_ready_ledger(connection)

        connection.executemany("""
            INSERT INTO publication_ledger
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, rows)


def acknowledge_batch(
    connection, batch, report, positions, settings
):

    receipts = report["receipts"]

    if (
        report["acknowledged"] != len(batch)
        or len(receipts) != len(batch)
    ):
        raise RuntimeError("Incomplete delivery acknowledgement")

    updated = dict(positions)

    with connection:

        connection.execute("BEGIN IMMEDIATE")

        for event, receipt in zip(batch, receipts):

            topic = settings["topics"][event["dataset"]]

            key = (
                f"{receipt['topic']}:"
                f"{receipt['partition']}"
            )

            if (
                receipt["event_id"] != event["event_id"]
                or receipt["topic"] != topic
                or key not in updated
                or receipt["offset"] != updated[key]
            ):
                raise RuntimeError("Invalid delivery receipt")

            result = connection.execute("""
                UPDATE publication_ledger
                SET partition_id = ?,
                    kafka_offset = ?,
                    state = 'ACKNOWLEDGED'
                WHERE event_id = ?
                AND state = 'PENDING'
            """, (
                receipt["partition"],
                receipt["offset"],
                event["event_id"]
            ))

            if result.rowcount != 1:
                raise RuntimeError("Ledger acknowledgement failed")

            updated[key] += 1

    return updated


def execute_poll(poll_id):

    config = load_config()

    settings = load_kafka_config(config)

    directory = (
        get_storage_path("audit_directory", config)
        / "incremental_poll"
    )

    lock = (
        get_storage_path("checkpoint_directory", config)
        / "kafka_incremental.lock"
    )

    run_id = uuid.uuid4().hex

    with lock.open("x", encoding="utf-8") as marker:
        marker.write(run_id + "\n")

    try:

        events = load_poll_events(poll_id, config)

        connection = connect_ledger(config)

        try:

            require_ready_ledger(connection)

            admin = AdminClient({
                "bootstrap.servers": settings["bootstrap_servers"]
            })

            before = verify_broker(
                connection, admin, settings
            )

            selected, plan = select_events(
                connection, events
            )

            path = directory / f"publish-{run_id}.jsonl"

            positions = dict(before)

            acknowledged = 0

            with path.open("x", encoding="utf-8") as journal:

                write_audit(
                    journal,
                    "STARTED",
                    run_id=run_id,
                    poll_id=poll_id,
                    plan=plan,
                    initial_offsets=before
                )

                try:

                    if selected:

                        producer = create_producer(config)

                        for index in range(
                            0, len(selected), MAX_BATCH_SIZE
                        ):

                            batch = selected[
                                index:index + MAX_BATCH_SIZE
                            ]

                            reserve_batch(
                                connection, batch, config
                            )

                            report = publish_batch(
                                producer, batch, config
                            )

                            positions = acknowledge_batch(
                                connection,
                                batch,
                                report,
                                positions,
                                settings
                            )

                            acknowledged += len(batch)

                            write_audit(
                                journal,
                                "BATCH_ACKNOWLEDGED",
                                acknowledged_total=acknowledged,
                                report=report
                            )

                            print(
                                "Acknowledged:",
                                acknowledged,
                                "/",
                                len(selected),
                                flush=True
                            )

                    require_ready_ledger(connection)

                    after = verify_broker(
                        connection, admin, settings
                    )

                    if (
                        after != positions
                        or acknowledged != len(selected)
                    ):
                        raise RuntimeError(
                            "Final publication reconciliation failed"
                        )

                    result = {
                        "run_id": run_id,
                        "poll_id": poll_id,
                        **plan,
                        "acknowledged_records": acknowledged,
                        "initial_offsets": before,
                        "final_offsets": after,
                        "status": "COMPLETED"
                    }

                    write_audit(
                        journal,
                        "COMPLETED",
                        result=result
                    )

                except Exception as error:

                    details = {
                        "error_type": type(error).__name__
                    }

                    if isinstance(error, KafkaPublishError):
                        details["report"] = error.report

                    write_audit(journal, "FAILED", **details)

                    raise

            print(json.dumps(result, indent=4))

            print("Publication audit:", path)

            print("INCREMENTAL KAFKA PUBLICATION: PASSED")

            return result

        finally:

            connection.close()

    finally:

        lock.unlink()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument("--poll-id", required=True)

    arguments = parser.parse_args()

    execute_poll(arguments.poll_id)
