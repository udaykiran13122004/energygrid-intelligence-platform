import hashlib
import json
import os
import time
import uuid

from collections import Counter

from confluent_kafka.admin import AdminClient

from src.settings import get_storage_path

from src.streaming.kafka_config import load_kafka_config

from src.streaming.historical_baseline import iter_baseline_events

from src.streaming.event_contract import encode_json

from src.streaming.historical_replay import read_topic_offsets

from src.streaming.event_consumer import (
    create_consumer,
    build_snapshot,
    consume_snapshot
)


def main():

    directory = (
        get_storage_path("audit_directory")
        / "kafka_replay"
    )

    files = list(
        directory.glob("historical-replay-*.jsonl")
    )

    assert len(files) == 1

    journal = [
        json.loads(line)
        for line in files[0].read_text().splitlines()
    ]

    assert journal[0]["status"] == "STARTED"

    assert journal[-1]["status"] == "COMPLETED"

    baseline = journal[-1]

    expected = {}

    expected_counts = Counter()

    for event in iter_baseline_events():

        event_id = event["event_id"]

        assert event_id not in expected

        expected[event_id] = hashlib.sha256(
            encode_json(event)
        ).hexdigest()

        expected_counts[event["dataset"]] += 1

    assert len(expected) == baseline["acknowledged_records"]

    assert dict(expected_counts) == (
        journal[0]["plan"]["dataset_counts"]
    )

    inventory_hash = hashlib.sha256(
        "\n".join(sorted(expected)).encode("utf-8")
    ).hexdigest()

    assert inventory_hash == (
        journal[0]["plan"]["event_id_sha256"]
    )

    receipts = {}

    for item in journal[1:-1]:

        assert item["status"] == "BATCH_ACKNOWLEDGED"

        for receipt in item["report"]["receipts"]:

            position = (
                receipt["topic"],
                receipt["partition"],
                receipt["offset"]
            )

            assert position not in receipts

            receipts[position] = receipt["event_id"]

    assert len(receipts) == len(expected)

    assert Counter(receipts.values()) == Counter(
        expected.keys()
    )

    print("Verified source events:", len(expected))

    print("Verified delivery receipts:", len(receipts))

    settings = load_kafka_config()

    admin = AdminClient({
        "bootstrap.servers": settings["bootstrap_servers"]
    })

    before = read_topic_offsets(admin, settings)

    assert before == baseline["final_offsets"]

    seen = set()

    consumed_counts = Counter()

    partition_by_key = {}

    latest_time_by_key = {}

    def reconcile_batch(batch):

        for row in batch:

            event = row["event"]

            event_id = event["event_id"]

            assert event_id in expected

            assert event_id not in seen

            position = (
                row["topic"],
                row["partition"],
                row["offset"]
            )

            assert receipts[position] == event_id

            digest = hashlib.sha256(
                encode_json(event)
            ).hexdigest()

            assert digest == expected[event_id]

            key = (
                event["dataset"],
                event["partition_key"]
            )

            if key in partition_by_key:

                assert partition_by_key[key] == row["partition"]

                assert (
                    event["event_time_utc"]
                    >= latest_time_by_key[key]
                )

            partition_by_key[key] = row["partition"]

            latest_time_by_key[key] = event["event_time_utc"]

            seen.add(event_id)

            consumed_counts[event["dataset"]] += 1

        if len(seen) % 1000 < len(batch) or len(seen) == len(expected):

            print(
                "Reconciled:",
                len(seen),
                "/",
                len(expected),
                flush=True
            )

    run_id = uuid.uuid4().hex

    group = "energygrid.history-reconciliation." + run_id

    started = time.perf_counter()

    consumer = create_consumer(group)

    try:

        snapshot = build_snapshot(consumer)

        assert all(
            item["start_offset"] == 0
            and item["low_offset"] == 0
            for item in snapshot
        )

        result = consume_snapshot(
            consumer,
            reconcile_batch,
            batch_size=500
        )

        assert result["processed_records"] == len(expected)

        assert seen == set(expected)

        assert consumed_counts == expected_counts

        assert all(
            item["next_offset"] == item["end_offset"]
            for item in result["partitions"]
        )

    finally:

        consumer.close()

    after = read_topic_offsets(admin, settings)

    assert before == after

    elapsed = time.perf_counter() - started

    evidence = {
        "run_id": run_id,
        "replay_run_id": baseline["run_id"],
        "expected_records": len(expected),
        "consumed_records": len(seen),
        "unique_events": len(seen),
        "content_mismatches": 0,
        "missing_events": 0,
        "duplicate_events": 0,
        "logical_partition_keys": len(partition_by_key),
        "dataset_counts": dict(consumed_counts),
        "partition_offsets": after,
        "event_id_sha256": inventory_hash,
        "replay_audit_sha256": hashlib.sha256(
            files[0].read_bytes()
        ).hexdigest(),
        "elapsed_seconds": round(elapsed, 3),
        "status": "PASSED"
    }

    path = directory / (
        f"historical-reconciliation-{run_id}.json"
    )

    with path.open("x", encoding="utf-8") as file:

        json.dump(evidence, file, indent=4)

        file.write("\n")

        file.flush()

        os.fsync(file.fileno())

    admin.delete_consumer_groups(
        [group],
        request_timeout=15
    )[group].result(timeout=20)

    print("Audit consumer group deletion: ACKNOWLEDGED")

    print(json.dumps(evidence, indent=4))

    print("Persistent reconciliation evidence:", path)

    print("SOURCE TO KAFKA RECONCILIATION: PASSED")


if __name__ == "__main__":

    main()
