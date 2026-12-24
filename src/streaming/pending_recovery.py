import hashlib
import json
import uuid

from collections import Counter

from confluent_kafka.admin import AdminClient

from src.settings import load_config, get_storage_path

from src.streaming.kafka_config import load_kafka_config

from src.streaming.event_contract import encode_json

from src.streaming.publication_ledger import connect_ledger

from src.streaming.incremental_publish import ledger_offsets

from src.streaming.historical_replay import (
    read_topic_offsets,
    write_audit
)

from src.streaming.event_consumer import (
    create_consumer,
    build_snapshot,
    consume_snapshot
)


def reconcile_ledger(
    connection, admin, settings, consumer, config=None
):

    initialized = connection.execute("""
        SELECT value FROM ledger_metadata
        WHERE key = 'historical_replay_run_id'
    """).fetchone()

    if initialized is None:
        raise RuntimeError("Publication ledger not initialized")

    before = read_topic_offsets(admin, settings)

    snapshot = build_snapshot(consumer, config)

    if any(
        item["low_offset"] != 0
        or item["start_offset"] != 0
        for item in snapshot
    ):
        raise RuntimeError("Recovery requires a complete fresh snapshot")

    boundaries = {
        f"{item['topic']}:{item['partition']}":
            item["end_offset"]
        for item in snapshot
    }

    if boundaries != before:
        raise RuntimeError("Broker snapshot mismatch")

    seen = set()

    recovered = []

    counts = Counter()

    with connection:

        connection.execute("BEGIN IMMEDIATE")

        acknowledged_before = connection.execute("""
            SELECT COUNT(*) FROM publication_ledger
            WHERE state = 'ACKNOWLEDGED'
        """).fetchone()[0]

        pending_before = connection.execute("""
            SELECT COUNT(*) FROM publication_ledger
            WHERE state = 'PENDING'
        """).fetchone()[0]

        def inspect_batch(batch):

            for row in batch:

                event = row["event"]

                event_id = event["event_id"]

                if event_id in seen:
                    raise RuntimeError("Duplicate Kafka event detected")

                stored = connection.execute("""
                    SELECT observation_id, dataset,
                           ingestion_mode, content_sha256,
                           topic, partition_id,
                           kafka_offset, state
                    FROM publication_ledger
                    WHERE event_id = ?
                """, (event_id,)).fetchone()

                if stored is None:
                    raise RuntimeError("Unknown Kafka event detected")

                digest = hashlib.sha256(
                    encode_json(event)
                ).hexdigest()

                if stored[:5] != (
                    event["observation_id"],
                    event["dataset"],
                    event["ingestion_mode"],
                    digest,
                    row["topic"]
                ):
                    raise RuntimeError("Kafka event content mismatch")

                if stored[7] == "ACKNOWLEDGED":

                    if stored[5:7] != (
                        row["partition"], row["offset"]
                    ):
                        raise RuntimeError("Acknowledged offset mismatch")

                elif stored[7] == "PENDING":

                    recovered.append((
                        row["partition"],
                        row["offset"],
                        event_id
                    ))

                else:
                    raise RuntimeError("Unexpected ledger state")

                seen.add(event_id)

                counts[event["dataset"]] += 1

        result = consume_snapshot(
            consumer,
            inspect_batch,
            config,
            batch_size=500
        )

        if (
            result["processed_records"] != len(seen)
            or len(seen) != sum(before.values())
            or len(seen) - len(recovered)
            != acknowledged_before
        ):
            raise RuntimeError("Incomplete recovery inventory")

        after = read_topic_offsets(admin, settings)

        if before != after:
            raise RuntimeError("Broker changed during reconciliation")

        for partition, offset, event_id in recovered:

            updated = connection.execute("""
                UPDATE publication_ledger
                SET partition_id = ?,
                    kafka_offset = ?,
                    state = 'ACKNOWLEDGED'
                WHERE event_id = ?
                AND state = 'PENDING'
            """, (partition, offset, event_id))

            if updated.rowcount != 1:
                raise RuntimeError("Recovery update failed")

        pending_after = connection.execute("""
            SELECT COUNT(*) FROM publication_ledger
            WHERE state = 'PENDING'
        """).fetchone()[0]

        if pending_after != pending_before - len(recovered):
            raise RuntimeError("Recovered count mismatch")

        if ledger_offsets(connection, settings) != after:
            raise RuntimeError("Recovered ledger offsets mismatch")

    return {
        "verified_kafka_records": len(seen),
        "acknowledged_before": acknowledged_before,
        "pending_before": pending_before,
        "recovered_acknowledgements": len(recovered),
        "pending_after": pending_after,
        "dataset_counts": dict(counts),
        "broker_offsets": after,
        "status": "BLOCKED" if pending_after else "COMPLETED"
    }


def recover_pending():

    config = load_config()

    settings = load_kafka_config(config)

    directory = (
        get_storage_path("audit_directory", config)
        / "kafka_recovery"
    )

    directory.mkdir(parents=True, exist_ok=True)

    lock = (
        get_storage_path("checkpoint_directory", config)
        / "kafka_incremental.lock"
    )

    run_id = uuid.uuid4().hex

    group = "energygrid.pending-recovery." + run_id

    with lock.open("x", encoding="utf-8") as marker:

        marker.write(run_id + "\n")

    try:

        connection = connect_ledger(config)

        try:

            admin = AdminClient({
                "bootstrap.servers": settings["bootstrap_servers"]
            })

            consumer = create_consumer(group, config)

            path = directory / f"producer-{run_id}.jsonl"

            try:

                with path.open("x", encoding="utf-8") as journal:

                    write_audit(
                        journal,
                        "STARTED",
                        run_id=run_id
                    )

                    try:

                        result = reconcile_ledger(
                            connection,
                            admin,
                            settings,
                            consumer,
                            config
                        )

                        write_audit(
                            journal,
                            result["status"],
                            result=result
                        )

                    except Exception as error:

                        write_audit(
                            journal,
                            "FAILED",
                            error_type=type(error).__name__
                        )

                        raise

            finally:

                consumer.close()

            admin.delete_consumer_groups(
                [group],
                request_timeout=15
            )[group].result(timeout=20)

            print(json.dumps(result, indent=4))

            print("Recovery audit:", path)

            return result

        finally:

            connection.close()

    finally:

        lock.unlink()


if __name__ == "__main__":

    result = recover_pending()

    if result["status"] != "COMPLETED":

        raise SystemExit(
            "Unresolved pending events require investigation"
        )

    print("PRODUCER ACKNOWLEDGEMENT RECOVERY: PASSED")
