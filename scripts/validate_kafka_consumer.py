import json
import os
import tempfile
import uuid

from pathlib import Path
from contextlib import contextmanager
from unittest.mock import patch

from confluent_kafka import TopicPartition

from confluent_kafka.admin import (
    AdminClient,
    NewTopic,
    OffsetSpec
)

from src.settings import get_storage_path

from src.streaming.kafka_config import load_kafka_config

from src.streaming.raw_events import iter_raw_events

from src.streaming.event_producer import (
    create_producer,
    publish_batch
)

from src.streaming.event_consumer import (
    create_consumer,
    consume_snapshot,
    read_committed_offsets
)


class ControlledProcessingFailure(RuntimeError):
    pass


@contextmanager
def managed_consumer(group):

    consumer = create_consumer(group)

    try:

        yield consumer

    finally:

        consumer.close()


def select_events():

    events = []

    for event in iter_raw_events():

        if not events or (
            event["dataset"] == events[0]["dataset"]
            and event["partition_key"]
            == events[0]["partition_key"]
        ):

            events.append(event)

        if len(events) == 5:

            break

    assert len(events) == 5

    return events


def latest_offsets(admin, settings):

    requests = {
        TopicPartition(topic, partition):
            OffsetSpec.latest()

        for topic in settings["topics"].values()
        for partition in range(settings["partitions"])
    }

    results = admin.list_offsets(
        requests,
        request_timeout=15
    )

    return {
        (item.topic, item.partition):
            future.result(timeout=20).offset

        for item, future in results.items()
    }


def append_batch(path, batch):

    with path.open("a", encoding="utf-8") as file:

        for record in batch:

            file.write(
                json.dumps(record, sort_keys=True) + "\n"
            )

        file.flush()

        os.fsync(file.fileno())


def validate_recovery(path, group, topic, partition, events):

    def failing_handler(batch):

        if batch[0]["offset"] == 3:

            raise ControlledProcessingFailure(
                "Intentional second batch failure"
            )

        append_batch(path, batch)

    with managed_consumer(group) as consumer:

        try:

            consume_snapshot(
                consumer,
                failing_handler,
                batch_size=3
            )

        except ControlledProcessingFailure:

            print("Controlled processing failure: VERIFIED")

        else:

            raise AssertionError(
                "Expected processing failure not observed"
            )

    partial = path.read_text().splitlines()

    assert len(partial) == 3

    with managed_consumer(group) as consumer:

        offsets = read_committed_offsets(
            consumer,
            [TopicPartition(topic, partition)]
        )

        assert offsets[0].offset == 3

        print("Durably processed records before failure: 3")

        print("Committed offset after failure: 3")

        report = consume_snapshot(
            consumer,
            lambda batch: append_batch(path, batch),
            batch_size=3
        )

        assert report["processed_records"] == 2

        scope = next(
            item for item in report["partitions"]
            if item["partition"] == partition
        )

        assert scope["start_offset"] == 3

        assert scope["next_offset"] == 5

        print("Recovered records: 2")

    with managed_consumer(group) as consumer:

        offsets = read_committed_offsets(
            consumer,
            [TopicPartition(topic, partition)]
        )

        assert offsets[0].offset == 5

        def unexpected_handler(batch):

            raise AssertionError(
                "Already committed records were delivered"
            )

        report = consume_snapshot(
            consumer,
            unexpected_handler
        )

        assert report["processed_records"] == 0

        print("Final committed offset: 5")

        print("Repeated consumption: 0 records")

    records = [
        json.loads(line)
        for line in path.read_text().splitlines()
    ]

    assert len(records) == 5

    assert [row["offset"] for row in records] == list(range(5))

    assert [
        row["event"] for row in records
    ] == events

    assert len({
        row["event"]["event_id"]
        for row in records
    }) == 5

    print("Persisted records: 5")

    print("Duplicate persisted records: 0")

    print("Event content reconciliation: PASSED")


def main():

    settings = load_kafka_config()

    admin = AdminClient({
        "bootstrap.servers": settings["bootstrap_servers"]
    })

    run_id = uuid.uuid4().hex

    topic = "energygrid.consumer-test." + run_id

    group = "energygrid.consumer-test." + run_id

    before = latest_offsets(admin, settings)

    events = select_events()

    test_settings = {
        **settings,
        "topics": {
            events[0]["dataset"]: topic
        }
    }

    created = False

    try:

        admin.create_topics([
            NewTopic(
                topic,
                num_partitions=3,
                replication_factor=1
            )
        ], request_timeout=15)[topic].result(timeout=20)

        created = True

        print("Disposable consumer topic: CREATED")

        producer = create_producer()

        with patch(
            "src.streaming.event_producer.load_kafka_config",
            return_value=test_settings
        ):

            report = publish_batch(producer, events)

        assert report["acknowledged"] == 5

        partitions = {
            item["partition"]
            for item in report["receipts"]
        }

        assert len(partitions) == 1

        partition = next(iter(partitions))

        print("Published test records: 5")

        with tempfile.TemporaryDirectory(
            prefix="consumer-validation-",
            dir=get_storage_path("temporary_directory")
        ) as directory:

            path = Path(directory) / "processed.jsonl"

            with patch(
                "src.streaming.event_consumer.load_kafka_config",
                return_value=test_settings
            ):

                validate_recovery(
                    path,
                    group,
                    topic,
                    partition,
                    events
                )

        admin.delete_consumer_groups(
            [group],
            request_timeout=15
        )[group].result(timeout=20)

        print("Disposable consumer group deletion: ACKNOWLEDGED")

    finally:

        if created:

            admin.delete_topics(
                [topic],
                operation_timeout=15,
                request_timeout=15
            )[topic].result(timeout=20)

            print("Disposable topic deletion: ACKNOWLEDGED")

    after = latest_offsets(admin, settings)

    assert before == after

    print("Permanent topic preservation: VERIFIED")

    print("=" * 60)

    print("KAFKA CONSUMER FAILURE RECOVERY: PASSED")

    print("=" * 60)


if __name__ == "__main__":

    main()
