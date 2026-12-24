import hashlib
import json
import os
import time
import uuid

from collections import Counter, defaultdict

from confluent_kafka.admin import AdminClient

from src.settings import load_config, get_storage_path

from src.storage.raw_sync import plan_raw_publications

from src.streaming.kafka_config import load_kafka_config

from src.streaming.event_contract import encode_json

from src.streaming.historical_baseline import (
    iter_baseline_events
)

from src.streaming.raw_events import iter_raw_events

from src.streaming.incremental_publish import (
    load_poll_events,
    require_ready_ledger
)

from src.streaming.publication_ledger import connect_ledger

from src.streaming.pending_recovery import reconcile_ledger

from src.streaming.event_consumer import create_consumer


def source_signature(event):

    return (
        event["observation_id"],
        event["dataset"],
        event["ingestion_mode"],
        hashlib.sha256(
            encode_json(event)
        ).hexdigest()
    )


def build_source_inventory(config):

    expected = defaultdict(set)

    historical_ids = set()

    for event in iter_baseline_events(config):

        event_id = event["event_id"]

        assert event_id not in historical_ids

        historical_ids.add(event_id)

        expected[event_id].add(
            source_signature(event)
        )

    directory = (
        get_storage_path("audit_directory", config)
        / "incremental_poll"
    )

    incremental_ids = set()

    poll_count = 0

    for path in sorted(directory.glob("poll-*.json")):

        report = json.loads(path.read_text())

        if report["status"] != "READY":
            continue

        events = load_poll_events(
            report["run_id"],
            config
        )

        poll_count += 1

        for event in events:

            incremental_ids.add(event["event_id"])

            expected[event["event_id"]].add(
                source_signature(event)
            )

    raw_ids = set()

    raw_counts = Counter()

    for event in iter_raw_events(config):

        raw_ids.add(event["event_id"])

        raw_counts[event["dataset"]] += 1

    plan = plan_raw_publications(config)

    assert raw_ids == set(expected)

    assert sum(raw_counts.values()) == plan["record_count"]

    evidence = {
        "historical_unique_events": len(historical_ids),
        "incremental_poll_unique_events": len(incremental_ids),
        "historical_incremental_overlap": len(
            historical_ids & incremental_ids
        ),
        "validated_incremental_polls": poll_count,
        "raw_publications": plan["publication_count"],
        "raw_record_count": plan["record_count"],
        "raw_unique_events": len(raw_ids),
        "raw_dataset_counts": dict(raw_counts)
    }

    return expected, evidence


def verify_source_to_ledger(connection, expected):

    require_ready_ledger(connection)

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    rows = connection.execute("""
        SELECT event_id, observation_id,
               dataset, ingestion_mode,
               content_sha256, state
        FROM publication_ledger
    """)

    seen = set()

    dataset_counts = Counter()

    mode_counts = Counter()

    for row in rows:

        event_id = row[0]

        assert event_id not in seen

        assert event_id in expected

        assert row[1:5] in expected[event_id]

        assert row[5] == "ACKNOWLEDGED"

        seen.add(event_id)

        dataset_counts[row[2]] += 1

        mode_counts[row[3]] += 1

    assert seen == set(expected)

    digest = hashlib.sha256(
        "\n".join(sorted(seen)).encode("utf-8")
    ).hexdigest()

    return {
        "verified_ledger_records": len(seen),
        "ledger_dataset_counts": dict(dataset_counts),
        "ledger_ingestion_modes": dict(mode_counts),
        "event_id_sha256": digest,
        "source_content_mismatches": 0,
        "missing_ledger_events": 0,
        "unexpected_ledger_events": 0,
        "duplicate_ledger_events": 0
    }


def main():

    started = time.perf_counter()

    config = load_config()

    settings = load_kafka_config(config)

    run_id = uuid.uuid4().hex

    lock = (
        get_storage_path("checkpoint_directory", config)
        / "kafka_incremental.lock"
    )

    with lock.open("x", encoding="utf-8") as marker:

        marker.write(run_id + "\n")

    try:

        expected, source = build_source_inventory(config)

        print(
            "Verified source events:",
            len(expected),
            flush=True
        )

        connection = connect_ledger(config)

        try:

            ledger = verify_source_to_ledger(
                connection, expected
            )

            print(
                "Verified ledger events:",
                ledger["verified_ledger_records"],
                flush=True
            )

            admin = AdminClient({
                "bootstrap.servers": settings["bootstrap_servers"]
            })

            group = "energygrid.final-reconciliation." + run_id

            consumer = create_consumer(group, config)

            try:

                broker = reconcile_ledger(
                    connection,
                    admin,
                    settings,
                    consumer,
                    config
                )

            finally:

                consumer.close()

            assert broker["status"] == "COMPLETED"

            assert broker["pending_before"] == 0

            assert broker["pending_after"] == 0

            assert broker["recovered_acknowledgements"] == 0

            assert (
                broker["verified_kafka_records"]
                == ledger["verified_ledger_records"]
                == len(expected)
            )

            assert broker["dataset_counts"] == (
                ledger["ledger_dataset_counts"]
            )

            assert verify_source_to_ledger(
                connection, expected
            ) == ledger

            admin.delete_consumer_groups(
                [group],
                request_timeout=15
            )[group].result(timeout=20)

            print(
                "Verified Kafka messages:",
                broker["verified_kafka_records"]
            )

            print("Temporary audit consumer group: DELETED")

            evidence = {
                "run_id": run_id,
                **source,
                **ledger,
                "kafka": broker,
                "kafka_content_mismatches": 0,
                "missing_kafka_events": 0,
                "duplicate_kafka_events": 0,
                "elapsed_seconds": round(
                    time.perf_counter() - started, 3
                ),
                "status": "PASSED"
            }

            directory = (
                get_storage_path("audit_directory", config)
                / "kafka_recovery"
            )

            directory.mkdir(parents=True, exist_ok=True)

            path = directory / (
                f"final-reconciliation-{run_id}.json"
            )

            with path.open("x", encoding="utf-8") as file:

                json.dump(evidence, file, indent=4)

                file.write("\n")
                file.flush()
                os.fsync(file.fileno())

            print(json.dumps(evidence, indent=4))

            print("Final reconciliation evidence:", path)

            print("=" * 60)
            print("FULL SOURCE-LEDGER-KAFKA RECONCILIATION: PASSED")
            print("=" * 60)

        finally:

            connection.close()

    finally:

        lock.unlink()


if __name__ == "__main__":

    main()
