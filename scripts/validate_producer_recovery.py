import json
import os
import tempfile
import uuid

from pathlib import Path
from unittest.mock import patch

from confluent_kafka.admin import AdminClient, NewTopic

from src.settings import get_storage_path

from src.streaming.kafka_config import load_kafka_config

from src.streaming.historical_replay import read_topic_offsets

from src.streaming.publication_ledger import connect_ledger

from src.streaming.incremental_publish import (
    reserve_batch,
    require_ready_ledger
)

from src.streaming.event_producer import (
    create_producer,
    publish_batch
)

from src.streaming.pending_recovery import reconcile_ledger

from scripts.validate_kafka_consumer import managed_consumer

from scripts.validate_durable_sink import select_test_events


def assert_blocked(connection):

    try:

        require_ready_ledger(connection)

    except RuntimeError as error:

        assert "Unresolved pending" in str(error)

    else:

        raise AssertionError("Pending publication was not blocked")


def run_recovery(connection, admin, settings):

    group = "energygrid.producer-test." + uuid.uuid4().hex

    with managed_consumer(group) as consumer:

        result = reconcile_ledger(
            connection, admin, settings, consumer
        )

    admin.delete_consumer_groups(
        [group],
        request_timeout=15
    )[group].result(timeout=20)

    return result


def validate_scenarios(connection, admin, settings, events):

    with connection:

        connection.execute("""
            INSERT INTO ledger_metadata
            VALUES ('historical_replay_run_id', 'isolated-test')
        """)

    producer = create_producer()

    reserve_batch(connection, events[:3], None)

    report = publish_batch(producer, events[:3])

    assert report["acknowledged"] == 3

    # Intentionally omit the acknowledgement update.

    assert_blocked(connection)

    print("Scenario 1 uncertain acknowledgement: VERIFIED")

    first = run_recovery(connection, admin, settings)

    assert first["pending_before"] == 3
    assert first["recovered_acknowledgements"] == 3
    assert first["pending_after"] == 0
    assert first["status"] == "COMPLETED"

    require_ready_ledger(connection)

    print("Scenario 1 recovered acknowledgements: 3")

    reserve_batch(connection, events[3:], None)

    report = publish_batch(producer, events[3:4])

    assert report["acknowledged"] == 1

    # One reserved event has intentionally not been sent.

    second = run_recovery(connection, admin, settings)

    assert second["pending_before"] == 2
    assert second["recovered_acknowledgements"] == 1
    assert second["pending_after"] == 1
    assert second["status"] == "BLOCKED"

    assert_blocked(connection)

    print("Scenario 2 recovered acknowledgement: 1")
    print("Scenario 2 unresolved event: 1")
    print("Automatic retry correctly blocked")

    assert sum(
        read_topic_offsets(admin, settings).values()
    ) == 4

    return {
        "fully_recovered_batch": first,
        "partially_recovered_batch": second,
        "published_test_messages": 4,
        "recovered_acknowledgements": 4,
        "unresolved_test_events": 1,
        "unsafe_automatic_retries": 0
    }


def main():

    settings = load_kafka_config()

    admin = AdminClient({
        "bootstrap.servers": settings["bootstrap_servers"]
    })

    before = read_topic_offsets(admin, settings)

    run_id = uuid.uuid4().hex

    topic = "energygrid.producer-recovery." + run_id

    events, _ = select_test_events()

    test_settings = {
        **settings,
        "topics": {
            events[0]["dataset"]: topic
        }
    }

    admin.create_topics([
        NewTopic(
            topic,
            num_partitions=3,
            replication_factor=1
        )
    ], request_timeout=15)[topic].result(timeout=20)

    print("Disposable producer recovery topic: CREATED")

    with tempfile.TemporaryDirectory(
        prefix="producer-recovery-",
        dir=get_storage_path("temporary_directory")
    ) as directory:

        with patch(
            "src.streaming.publication_ledger.get_storage_path",
            return_value=Path(directory)
        ):

            connection = connect_ledger()

        try:

            with (
                patch(
                    "src.streaming.event_producer.load_kafka_config",
                    return_value=test_settings
                ),
                patch(
                    "src.streaming.event_consumer.load_kafka_config",
                    return_value=test_settings
                ),
                patch(
                    "src.streaming.incremental_publish.load_kafka_config",
                    return_value=test_settings
                )
            ):

                evidence = validate_scenarios(
                    connection,
                    admin,
                    test_settings,
                    events
                )

        finally:

            connection.close()

    admin.delete_topics(
        [topic],
        operation_timeout=15,
        request_timeout=15
    )[topic].result(timeout=20)

    print("Disposable producer recovery topic: DELETED")

    assert before == read_topic_offsets(admin, settings)

    connection = connect_ledger()

    try:

        rows = connection.execute("""
            SELECT state, COUNT(*)
            FROM publication_ledger
            GROUP BY state
        """).fetchall()

        assert rows == [("ACKNOWLEDGED", 20086)]

    finally:

        connection.close()

    evidence.update({
        "run_id": run_id,
        "test_type": "controlled_failure_simulation",
        "permanent_topics_preserved": True,
        "permanent_ledger_preserved": True,
        "status": "PASSED"
    })

    directory = (
        get_storage_path("audit_directory")
        / "kafka_recovery"
    )

    directory.mkdir(parents=True, exist_ok=True)

    path = directory / f"producer-test-{run_id}.json"

    with path.open("x", encoding="utf-8") as file:

        json.dump(evidence, file, indent=4)

        file.write("\n")
        file.flush()
        os.fsync(file.fileno())

    print(json.dumps(evidence, indent=4))

    print("Recovery evidence:", path)

    print("CONTROLLED PRODUCER RECOVERY: PASSED")


if __name__ == "__main__":

    main()
