import argparse
import hashlib
import json
import os
import time
import uuid

from collections import Counter
from datetime import datetime, timezone
from itertools import islice

from confluent_kafka import TopicPartition

from confluent_kafka.admin import AdminClient, OffsetSpec

from src.settings import load_config, get_storage_path

from src.streaming.kafka_config import load_kafka_config

from src.streaming.raw_events import iter_raw_events

from src.streaming.event_producer import (
    MAX_BATCH_SIZE,
    create_producer,
    publish_batch
)


MAX_HISTORY_EVENTS = 100000


class ReplayError(RuntimeError):
    pass


def utc_now():

    return datetime.now(timezone.utc).isoformat()


def plan_replay(config=None):

    if config is None:

        config = load_config()

    directory = (
        get_storage_path("audit_directory", config)
        / "kafka_replay"
    )

    baseline = directory / "historical-baseline.json"

    if baseline.exists():

        from src.streaming.historical_baseline import (
            iter_baseline_events
        )

        source_events = iter_baseline_events(config)

    else:

        if any(directory.glob("historical-replay-*.jsonl")):

            raise ReplayError(
                "Previous replay exists without frozen baseline"
            )

        source_events = iter_raw_events(config)

    events = list(islice(
        source_events,
        MAX_HISTORY_EVENTS + 1
    ))

    if not events or len(events) > MAX_HISTORY_EVENTS:

        raise ReplayError("Invalid historical replay size")

    if any(
        event["ingestion_mode"] != "historical_replay"
        for event in events
    ):

        raise ReplayError("Unexpected ingestion mode")

    event_ids = {
        event["event_id"]
        for event in events
    }

    if len(event_ids) != len(events):

        raise ReplayError("Duplicate historical event IDs")

    events.sort(key=lambda event: (
        event["dataset"],
        event["partition_key"],
        event["event_time_utc"],
        event["event_id"]
    ))

    counts = Counter(
        event["dataset"]
        for event in events
    )

    digest = hashlib.sha256(
        "\n".join(sorted(event_ids)).encode("utf-8")
    ).hexdigest()

    return events, {
        "event_count": len(events),
        "unique_event_ids": len(event_ids),
        "dataset_counts": dict(counts),
        "event_id_sha256": digest,
        "batch_size": MAX_BATCH_SIZE,
        "planned_batches": (
            len(events) + MAX_BATCH_SIZE - 1
        ) // MAX_BATCH_SIZE
    }


def read_topic_offsets(admin, settings):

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

    offsets = {
        f"{item.topic}:{item.partition}":
            future.result(timeout=20).offset

        for item, future in results.items()
    }

    if (
        len(offsets) != len(requests)
        or any(offset < 0 for offset in offsets.values())
    ):

        raise ReplayError("Invalid broker offset inventory")

    return offsets


def write_audit(file, status, **details):

    record = {
        "timestamp_utc": utc_now(),
        "status": status,
        **details
    }

    file.write(
        json.dumps(record, sort_keys=True) + "\n"
    )

    file.flush()

    os.fsync(file.fileno())


def execute_replay(events, plan, config, admin, settings):

    directory = (
        get_storage_path("audit_directory", config)
        / "kafka_replay"
    )

    directory.mkdir(parents=True, exist_ok=True)

    lock = directory / "historical_replay.lock"

    with lock.open("x", encoding="utf-8") as marker:

        marker.write(utc_now() + "\n")

    try:

        if any(directory.glob("historical-replay-*.jsonl")):

            raise ReplayError(
                "Previous historical replay audit exists"
            )

        before = read_topic_offsets(admin, settings)

        if any(before.values()):

            raise ReplayError(
                "Permanent Kafka topics are not empty"
            )

        run_id = uuid.uuid4().hex

        path = directory / (
            f"historical-replay-{run_id}.jsonl"
        )

        positions = dict.fromkeys(before, 0)

        acknowledged = 0

        started = time.perf_counter()

        with path.open("x", encoding="utf-8") as journal:

            write_audit(
                journal,
                "STARTED",
                run_id=run_id,
                plan=plan,
                initial_offsets=before
            )

            try:

                producer = create_producer(config)

                for start in range(
                    0, len(events), MAX_BATCH_SIZE
                ):

                    batch = events[
                        start:start + MAX_BATCH_SIZE
                    ]

                    report = publish_batch(
                        producer, batch, config
                    )

                    receipts = report["receipts"]

                    if (
                        report["acknowledged"] != len(batch)
                        or len(receipts) != len(batch)
                    ):

                        raise ReplayError(
                            "Incomplete batch acknowledgement"
                        )

                    for event, receipt in zip(
                        batch, receipts
                    ):

                        topic = settings["topics"][
                            event["dataset"]
                        ]

                        key = (
                            f"{receipt['topic']}:"
                            f"{receipt['partition']}"
                        )

                        if (
                            receipt["event_id"]
                            != event["event_id"]
                            or receipt["topic"] != topic
                            or key not in positions
                            or receipt["offset"] != positions[key]
                        ):

                            raise ReplayError(
                                "Unexpected delivery receipt"
                            )

                        positions[key] += 1

                    acknowledged += len(batch)

                    write_audit(
                        journal,
                        "BATCH_ACKNOWLEDGED",
                        batch_number=start // MAX_BATCH_SIZE + 1,
                        acknowledged_total=acknowledged,
                        report=report
                    )

                    print(
                        "Acknowledged:",
                        acknowledged,
                        "/",
                        len(events),
                        flush=True
                    )

                after = read_topic_offsets(admin, settings)

                if after != positions:

                    raise ReplayError(
                        "Broker offsets do not match receipts"
                    )

                if acknowledged != len(events):

                    raise ReplayError(
                        "Historical replay count mismatch"
                    )

                elapsed = time.perf_counter() - started

                result = {
                    "run_id": run_id,
                    "acknowledged_records": acknowledged,
                    "final_offsets": after,
                    "elapsed_seconds": round(elapsed, 3),
                    "events_per_second": round(
                        acknowledged / elapsed, 2
                    )
                }

                write_audit(
                    journal,
                    "COMPLETED",
                    **result
                )

                return result

            except Exception as error:

                write_audit(
                    journal,
                    "FAILED",
                    error_type=type(error).__name__,
                    completed_batch_records=acknowledged,
                    partial_delivery=getattr(
                        error, "report", None
                    )
                )

                raise

    finally:

        lock.unlink()


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--execute",
        action="store_true",
        help="Publish verified historical events to Kafka"
    )

    args = parser.parse_args()

    config = load_config()

    settings = load_kafka_config(config)

    admin = AdminClient({
        "bootstrap.servers": settings["bootstrap_servers"]
    })

    events, plan = plan_replay(config)

    offsets = read_topic_offsets(admin, settings)

    print(json.dumps({
        **plan,
        "current_offsets": offsets
    }, indent=4))

    if not args.execute:

        print("HISTORICAL REPLAY PLAN: COMPLETED")

        return

    result = execute_replay(
        events,
        plan,
        config,
        admin,
        settings
    )

    print(json.dumps(result, indent=4))

    print("HISTORICAL KAFKA REPLAY: COMPLETED")


if __name__ == "__main__":

    main()
