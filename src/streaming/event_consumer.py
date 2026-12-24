import json
import re
import time

from confluent_kafka import (
    Consumer,
    TopicPartition,
    OFFSET_INVALID,
    KafkaError,
    KafkaException
)

from src.settings import load_config

from src.streaming.kafka_config import load_kafka_config

from src.streaming.event_contract import validate_event


class KafkaConsumptionError(RuntimeError):
    pass


def create_consumer(group_id, config=None):

    if not isinstance(group_id, str) or not re.fullmatch(
        r"energygrid\.[a-z0-9._-]{1,100}",
        group_id
    ):

        raise ValueError("Invalid consumer group ID")

    settings = load_kafka_config(config)

    return Consumer({
        "bootstrap.servers": settings["bootstrap_servers"],
        "group.id": group_id,
        "client.id": "energygrid-event-consumer",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "error",
        "allow.auto.create.topics": False,
        "enable.partition.eof": False,
        "session.timeout.ms": 15000,
        "max.poll.interval.ms": 300000,
        "queued.max.messages.kbytes": 8192,
        "isolation.level": "read_committed"
    })


def decode_message(message, config=None):

    if config is None:

        config = load_config()

    settings = load_kafka_config(config)

    if message.error():

        raise KafkaConsumptionError(
            f"Kafka message error: {message.error().code()}"
        )

    if message.value() is None:

        raise ValueError("Missing event content")

    if len(message.value()) > 65536:

        raise ValueError("Oversized event content")

    event = json.loads(
        message.value().decode("utf-8")
    )

    validate_event(event, config)

    expected_topic = settings["topics"][event["dataset"]]

    if message.topic() != expected_topic:

        raise ValueError("Event topic mismatch")

    expected_key = event["partition_key"].encode("utf-8")

    if message.key() != expected_key:

        raise ValueError("Event partition key mismatch")

    if message.offset() < 0:

        raise ValueError("Invalid message offset")

    return {
        "topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
        "event": event
    }


def read_committed_offsets(consumer, partitions):

    retryable = {
        KafkaError.NOT_COORDINATOR,
        KafkaError.COORDINATOR_NOT_AVAILABLE,
        KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
        KafkaError.REQUEST_TIMED_OUT,
        KafkaError._TIMED_OUT
    }

    for attempt in range(5):

        try:

            result = consumer.committed(
                partitions,
                timeout=10
            )

            errors = [
                item.error
                for item in result
                if item.error is not None
            ]

            if not errors:

                return result

            if any(
                error.code() not in retryable
                for error in errors
            ):

                raise KafkaConsumptionError(
                    "Non-retryable committed offset error"
                )

        except KafkaException as exc:

            error = exc.args[0]

            if (
                not isinstance(error, KafkaError)
                or error.code() not in retryable
            ):

                raise KafkaConsumptionError(
                    "Committed offset request failed"
                ) from exc

        if attempt < 4:

            time.sleep(min(2 ** attempt, 4))

    raise KafkaConsumptionError(
        "Group coordinator unavailable after five attempts"
    )


def build_snapshot(consumer, config=None):

    settings = load_kafka_config(config)

    partitions = [
        TopicPartition(topic, partition)

        for topic in sorted(settings["topics"].values())

        for partition in range(settings["partitions"])
    ]

    committed = read_committed_offsets(
        consumer, partitions
    )

    offsets = {}

    for item in committed:

        if item.error:

            raise KafkaConsumptionError(
                "Committed offset discovery failed"
            )

        offsets[(item.topic, item.partition)] = item.offset

    snapshot = []

    for item in partitions:

        low, high = consumer.get_watermark_offsets(
            item,
            timeout=15,
            cached=False
        )

        if not 0 <= low <= high:

            raise KafkaConsumptionError(
                "Invalid broker offset boundaries"
            )

        previous = offsets[(item.topic, item.partition)]

        if previous == OFFSET_INVALID:

            if low != 0:

                raise KafkaConsumptionError(
                    "Initial records no longer available"
                )

            start = low

        else:

            start = previous

        if not low <= start <= high:

            raise KafkaConsumptionError(
                "Committed offset outside available log"
            )

        snapshot.append({
            "topic": item.topic,
            "partition": item.partition,
            "low_offset": low,
            "start_offset": start,
            "end_offset": high
        })

    return snapshot


def commit_offset(consumer, topic, partition, offset):

    result = consumer.commit(
        offsets=[
            TopicPartition(topic, partition, offset)
        ],
        asynchronous=False
    )

    if not result or len(result) != 1:

        raise KafkaConsumptionError(
            "Unexpected offset commit response"
        )

    committed = result[0]

    if (
        committed.error
        or committed.topic != topic
        or committed.partition != partition
        or committed.offset != offset
    ):

        raise KafkaConsumptionError(
            "Offset commit could not be confirmed"
        )


def consume_snapshot(
    consumer,
    handler,
    config=None,
    *,
    batch_size=100
):

    if type(batch_size) is not int or not 1 <= batch_size <= 500:

        raise ValueError("Invalid consumer batch size")

    if not callable(handler):

        raise ValueError("Invalid event handler")

    if config is None:

        config = load_config()

    snapshot = build_snapshot(consumer, config)

    processed = 0

    reports = []

    for scope in snapshot:

        topic = scope["topic"]

        partition = scope["partition"]

        start = scope["start_offset"]

        end = scope["end_offset"]

        next_offset = start

        batch = []

        if start < end:

            consumer.assign([
                TopicPartition(topic, partition, start)
            ])

            deadline = time.monotonic() + 30

            try:

                while next_offset < end:

                    message = consumer.poll(1.0)

                    if message is None:

                        if time.monotonic() >= deadline:

                            raise KafkaConsumptionError(
                                "Snapshot consumption timed out"
                            )

                        continue

                    record = decode_message(
                        message, config
                    )

                    if (
                        record["topic"] != topic
                        or record["partition"] != partition
                        or record["offset"] != next_offset
                    ):

                        raise KafkaConsumptionError(
                            "Unexpected partition or offset"
                        )

                    batch.append(record)

                    next_offset += 1

                    if (
                        len(batch) >= batch_size
                        or next_offset == end
                    ):

                        handler(batch)

                        commit_offset(
                            consumer,
                            topic,
                            partition,
                            next_offset
                        )

                        processed += len(batch)

                        batch = []

                    deadline = time.monotonic() + 30

            finally:

                consumer.unassign()

        reports.append({
            **scope,
            "processed_records": next_offset - start,
            "next_offset": next_offset
        })

    return {
        "processed_records": processed,
        "partitions": reports
    }
