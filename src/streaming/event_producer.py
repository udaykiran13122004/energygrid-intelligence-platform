import time

from itertools import islice

from confluent_kafka import Producer, KafkaException

from src.settings import load_config

from src.streaming.kafka_config import load_kafka_config

from src.streaming.event_contract import (
    validate_event,
    encode_json
)


MAX_BATCH_SIZE = 500

MAX_EVENT_BYTES = 65536


class KafkaPublishError(RuntimeError):

    def __init__(self, report):

        super().__init__(
            "Kafka batch delivery was not fully confirmed"
        )

        self.report = report


def create_producer(config=None):

    settings = load_kafka_config(config)

    return Producer({
        "bootstrap.servers": settings["bootstrap_servers"],
        "client.id": "energygrid-event-producer",
        "enable.idempotence": True,
        "acks": "all",
        "max.in.flight.requests.per.connection": 5,
        "allow.auto.create.topics": False,
        "partitioner": "murmur2_random",
        "compression.type": "gzip",
        "linger.ms": 5,
        "queue.buffering.max.messages": 1000,
        "queue.buffering.max.kbytes": 8192,
        "message.timeout.ms": 30000,
        "request.timeout.ms": 10000,
        "socket.timeout.ms": 15000
    })


def prepare_batch(events, config=None):

    if config is None:
        config = load_config()

    settings = load_kafka_config(config)

    batch = list(islice(
        events,
        MAX_BATCH_SIZE + 1
    ))

    if not batch or len(batch) > MAX_BATCH_SIZE:

        raise ValueError("Invalid event batch size")

    prepared = []

    seen = set()

    for event in batch:

        validate_event(event, config)

        event_id = event["event_id"]

        if event_id in seen:

            raise ValueError(
                "Duplicate event ID within batch"
            )

        seen.add(event_id)

        topic = settings["topics"][event["dataset"]]

        content = encode_json(event)

        if len(content) > MAX_EVENT_BYTES:

            raise ValueError(
                "Event exceeds maximum permitted size"
            )

        prepared.append({
            "event_id": event_id,
            "topic": topic,
            "key": event["partition_key"].encode("utf-8"),
            "value": content
        })

    return prepared


def publish_batch(producer, events, config=None):

    prepared = prepare_batch(events, config)

    if len(producer) != 0:

        raise ValueError(
            "Producer contains pending work"
        )

    receipts = {}

    failures = {}

    enqueued = set()

    runtime_failure = None

    def delivery_callback(event_id):

        def callback(error, message):

            if error is not None:

                failures[event_id] = error.code()

                return

            receipts[event_id] = {
                "event_id": event_id,
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset()
            }

        return callback

    try:

        for item in prepared:

            deadline = time.monotonic() + 10

            while True:

                try:

                    producer.produce(
                        topic=item["topic"],
                        key=item["key"],
                        value=item["value"],
                        on_delivery=delivery_callback(
                            item["event_id"]
                        )
                    )

                    enqueued.add(item["event_id"])

                    break

                except BufferError:

                    if time.monotonic() >= deadline:

                        runtime_failure = (
                            "PRODUCER_QUEUE_TIMEOUT"
                        )

                        break

                    producer.poll(0.1)

            if runtime_failure:

                break

            producer.poll(0)

    except KafkaException:

        runtime_failure = "KAFKA_PUBLISH_ERROR"

    remaining = None

    try:

        remaining = producer.flush(40)

    except KafkaException:

        runtime_failure = "KAFKA_FLUSH_ERROR"

    expected = {
        item["event_id"]
        for item in prepared
    }

    unconfirmed = (
        enqueued - set(receipts) - set(failures)
    )

    report = {
        "attempted": len(prepared),
        "enqueued": len(enqueued),
        "acknowledged": len(receipts),
        "failed": len(failures),
        "unconfirmed": sorted(unconfirmed),
        "not_enqueued": sorted(expected - enqueued),
        "remaining_queue": remaining,
        "runtime_failure": runtime_failure,
        "receipts": [
            receipts[item["event_id"]]
            for item in prepared
            if item["event_id"] in receipts
        ],
        "failure_codes": failures
    }

    if (
        runtime_failure
        or remaining != 0
        or failures
        or unconfirmed
        or set(receipts) != expected
    ):

        raise KafkaPublishError(report)

    return report
