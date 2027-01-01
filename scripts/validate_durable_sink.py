import json
import os
import tempfile
import uuid
from collections import Counter
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from confluent_kafka import OFFSET_INVALID, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from scripts.validate_kafka_consumer import managed_consumer
from src.settings import get_storage_path
from src.streaming.durable_sink import connect_sink, persist_batch
from src.streaming.event_consumer import consume_snapshot, read_committed_offsets
from src.streaming.event_contract import build_event
from src.streaming.event_producer import create_producer, publish_batch
from src.streaming.historical_baseline import iter_baseline_events
from src.streaming.historical_replay import read_topic_offsets
from src.streaming.kafka_config import load_kafka_config


class ControlledFailure(RuntimeError):
    pass


def select_test_events():

    events = []

    for event in iter_baseline_events():
        if event["dataset"] != "eia_region_data":
            continue

        if event["payload"]["type"] != "D":
            continue

        if event["payload"]["value"] in (None, ""):
            continue

        if events and (event["partition_key"] != events[0]["partition_key"]):
            continue

        events.append(event)

        if len(events) == 5:
            break

    if not len(events) == 5:
        raise AssertionError()

    payload = deepcopy(events[0]["payload"])

    payload["value"] = str(Decimal(payload["value"]) + 1)

    revision = build_event(
        events[0]["dataset"],
        payload,
        events[0]["source"],
        mode=events[0]["ingestion_mode"],
    )

    if not revision["observation_id"] == events[0]["observation_id"]:
        raise AssertionError()

    if not revision["event_id"] != events[0]["event_id"]:
        raise AssertionError()

    return events, revision


def validate_recovery(path, group, topic, partition, events):

    connection = connect_sink(path)

    try:

        def failing_handler(batch):

            report = persist_batch(connection, batch)

            if not report["new_events"] == 3:
                raise AssertionError()

            print("Persisted before failure: 3")

            raise ControlledFailure("Intentional failure after persistence")

        with managed_consumer(group) as consumer:
            try:
                consume_snapshot(consumer, failing_handler, batch_size=3)

            except ControlledFailure:
                print("Controlled post-persistence failure: VERIFIED")

            else:
                raise AssertionError("Expected failure not observed")

    finally:
        connection.close()

    connection = connect_sink(path)

    totals = Counter()

    try:
        if (
            not connection.execute(
                "\n            SELECT COUNT(*) FROM processed_events\n        "
            ).fetchone()[0]
            == 3
        ):
            raise AssertionError()

        if (
            not connection.execute(
                "\n            SELECT COUNT(*) FROM processed_receipts\n        "
            ).fetchone()[0]
            == 3
        ):
            raise AssertionError()

        with managed_consumer(group) as consumer:
            offsets = read_committed_offsets(
                consumer, [TopicPartition(topic, partition)]
            )

            if not offsets[0].offset == OFFSET_INVALID:
                raise AssertionError()

            print("Offset commit before failure: NOT PERFORMED")

            def recover_batch(batch):

                totals.update(persist_batch(connection, batch))

            report = consume_snapshot(consumer, recover_batch, batch_size=3)

            if not report["processed_records"] == 7:
                raise AssertionError()

        if not totals["redelivered_offsets"] == 3:
            raise AssertionError()
        if not totals["duplicate_events"] == 1:
            raise AssertionError()
        if not totals["new_events"] == 3:
            raise AssertionError()
        if not totals["new_receipts"] == 4:
            raise AssertionError()

        with managed_consumer(group) as consumer:
            offsets = read_committed_offsets(
                consumer, [TopicPartition(topic, partition)]
            )

            if not offsets[0].offset == 7:
                raise AssertionError()

            def unexpected_handler(batch):

                raise AssertionError("Committed messages were redelivered")

            report = consume_snapshot(consumer, unexpected_handler)

            if not report["processed_records"] == 0:
                raise AssertionError()

        event_count = connection.execute("""
            SELECT COUNT(*) FROM processed_events
        """).fetchone()[0]

        observation_count = connection.execute("""
            SELECT COUNT(DISTINCT observation_id)
            FROM processed_events
        """).fetchone()[0]

        receipt_count = connection.execute("""
            SELECT COUNT(*) FROM processed_receipts
        """).fetchone()[0]

        if not event_count == 6:
            raise AssertionError()
        if not observation_count == 5:
            raise AssertionError()
        if not receipt_count == 7:
            raise AssertionError()

        stored = {
            event_id: json.loads(content)
            for event_id, content in connection.execute("""
                SELECT event_id, event_json
                FROM processed_events
            """)
        }

        expected = {event["event_id"]: event for event in events}

        if not stored == expected:
            raise AssertionError()

        if not connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok":
            raise AssertionError()

        return {
            "published_test_messages": 7,
            "redelivered_offsets": totals["redelivered_offsets"],
            "duplicate_events_skipped": totals["duplicate_events"],
            "unique_persisted_events": event_count,
            "unique_observations": observation_count,
            "persisted_receipts": receipt_count,
            "final_committed_offset": 7,
            "content_reconciled": True,
        }

    finally:
        connection.close()


def main():

    settings = load_kafka_config()

    admin = AdminClient({"bootstrap.servers": settings["bootstrap_servers"]})

    before = read_topic_offsets(admin, settings)

    run_id = uuid.uuid4().hex

    topic = "energygrid.sink-test." + run_id
    group = "energygrid.sink-test." + run_id

    events, revision = select_test_events()

    test_settings = {**settings, "topics": {events[0]["dataset"]: topic}}

    admin.create_topics(
        [NewTopic(topic, num_partitions=3, replication_factor=1)], request_timeout=15
    )[topic].result(timeout=20)

    producer = create_producer()

    with patch(
        "src.streaming.event_producer.load_kafka_config", return_value=test_settings
    ):
        first = publish_batch(producer, events)

        second = publish_batch(producer, [events[0], revision])

    if not first["acknowledged"] == 5:
        raise AssertionError()

    if not second["acknowledged"] == 2:
        raise AssertionError()

    receipts = first["receipts"] + second["receipts"]

    partitions = {item["partition"] for item in receipts}

    if not len(partitions) == 1:
        raise AssertionError()

    partition = next(iter(partitions))

    if not [item["offset"] for item in receipts] == list(range(7)):
        raise AssertionError()

    print("Disposable Kafka test messages: 7")

    with tempfile.TemporaryDirectory(
        prefix="sink-recovery-", dir=get_storage_path("temporary_directory")
    ) as directory:
        path = Path(directory) / "sink.sqlite3"

        with patch(
            "src.streaming.event_consumer.load_kafka_config", return_value=test_settings
        ):
            evidence = validate_recovery(
                path, group, topic, partition, events + [revision]
            )

    admin.delete_consumer_groups([group], request_timeout=15)[group].result(timeout=20)

    print("Disposable consumer group: DELETED")

    admin.delete_topics([topic], operation_timeout=15, request_timeout=15)[
        topic
    ].result(timeout=20)

    print("Disposable topic: DELETED")

    after = read_topic_offsets(admin, settings)

    if not before == after:
        raise AssertionError()

    evidence.update(
        {
            "run_id": run_id,
            "test_type": "controlled_failure_simulation",
            "permanent_topics_preserved": True,
            "status": "PASSED",
        }
    )

    directory = get_storage_path("audit_directory") / "kafka_recovery"

    directory.mkdir(parents=True, exist_ok=True)

    path = directory / f"consumer-{run_id}.json"

    with path.open("x", encoding="utf-8") as file:
        json.dump(evidence, file, indent=4)

        file.write("\n")
        file.flush()
        os.fsync(file.fileno())

    print(json.dumps(evidence, indent=4))

    print("Recovery evidence:", path)

    print("DURABLE CONSUMER RECOVERY: PASSED")


if __name__ == "__main__":
    main()
