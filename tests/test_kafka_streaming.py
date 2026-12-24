import tempfile
import unittest

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from src.settings import load_config

from src.streaming.kafka_config import load_kafka_config

from src.streaming.event_contract import (
    build_event,
    validate_event,
    encode_json
)

from src.streaming.incremental_poll import get_poll_config

from src.streaming.event_producer import (
    prepare_batch,
    publish_batch,
    KafkaPublishError
)

from src.streaming.event_consumer import (
    decode_message,
    consume_snapshot
)

from src.streaming.durable_sink import (
    connect_sink,
    persist_batch
)

from src.streaming.publication_ledger import connect_ledger

from src.streaming.incremental_publish import (
    require_ready_ledger,
    reserve_batch,
    acknowledge_batch,
    select_events,
    ledger_offsets
)

from src.streaming.pending_recovery import reconcile_ledger


TOPIC = "energygrid.region.v1"


def make_event(
    value="1000",
    period="2024-07-01T01",
    mode="historical_replay",
    source=None
):

    payload = {
        "period": period,
        "respondent": "CISO",
        "respondent-name": "California Independent System Operator",
        "type": "D",
        "type-name": "Demand",
        "value": value,
        "value-units": "megawatthours"
    }

    if source is None:

        source = {
            "scope_sha256": "a" * 64,
            "revision_sha256": "b" * 64,
            "publication_created_at_utc": "2024-07-08T00:00:00Z"
        }

    return build_event(
        "eia_region_data",
        payload,
        source,
        mode=mode
    )


def make_row(event, offset=0):

    return {
        "topic": TOPIC,
        "partition": 0,
        "offset": offset,
        "event": event
    }


class EventContractTests(unittest.TestCase):

    def test_valid_event(self):

        event = make_event()

        self.assertEqual(validate_event(event), event)

        self.assertEqual(event["partition_key"], "CISO|D")

        self.assertEqual(
            event["event_time_utc"],
            "2024-07-01T01:00:00Z"
        )

    def test_deterministic_identity(self):

        self.assertEqual(make_event(), make_event())

    def test_mode_independent_event_identity(self):

        first = make_event()

        second = make_event(mode="incremental_poll")

        self.assertEqual(first["event_id"], second["event_id"])

    def test_provenance_independent_event_identity(self):

        first = make_event()

        source = deepcopy(first["source"])

        source["revision_sha256"] = "c" * 64

        second = make_event(source=source)

        self.assertEqual(first["event_id"], second["event_id"])

    def test_changed_value_creates_revision(self):

        first = make_event()

        second = make_event(value="2000")

        self.assertEqual(
            first["observation_id"],
            second["observation_id"]
        )

        self.assertNotEqual(
            first["event_id"],
            second["event_id"]
        )

    def test_changed_hour_creates_observation(self):

        first = make_event()

        second = make_event(period="2024-07-01T02")

        self.assertNotEqual(
            first["observation_id"],
            second["observation_id"]
        )

    def test_tampered_payload_rejected(self):

        event = make_event()

        event["payload"]["value"] = "9999"

        with self.assertRaises(ValueError):

            validate_event(event)

    def test_invalid_timestamp_rejected(self):

        with self.assertRaises(ValueError):

            make_event(period="invalid")

    def test_invalid_mode_rejected(self):

        with self.assertRaises(ValueError):

            make_event(mode="unknown")

    def test_invalid_source_hash_rejected(self):

        source = deepcopy(make_event()["source"])

        source["scope_sha256"] = "invalid"

        with self.assertRaises(ValueError):

            make_event(source=source)


class KafkaConfigurationTests(unittest.TestCase):

    def test_valid_settings(self):

        config = load_kafka_config()

        self.assertEqual(config["partitions"], 3)

        self.assertEqual(len(config["topics"]), 3)

    def test_invalid_broker_rejected(self):

        config = load_config()

        config["kafka"]["bootstrap_servers"] = "example.com:9092"

        with self.assertRaises(ValueError):

            load_kafka_config(config)

    def test_invalid_topic_configuration_rejected(self):

        config = load_config()

        config["kafka"]["topics"]["eia_region_data"] = "unexpected"

        with self.assertRaises(ValueError):

            load_kafka_config(config)

    def test_incremental_window(self):

        config = get_poll_config(
            now=datetime(
                2026, 12, 24, 8, 0,
                tzinfo=timezone.utc
            )
        )

        self.assertEqual(
            config["historical_window"],
            {
                "start_date_inclusive": "2026-12-20",
                "end_date_exclusive": "2026-12-22"
            }
        )

    def test_incremental_window_utc_conversion(self):

        config = get_poll_config(
            now=datetime(
                2026, 12, 25, 1, 0,
                tzinfo=timezone(
                    timedelta(hours=5, minutes=30)
                )
            )
        )

        self.assertEqual(
            config["historical_window"]["end_date_exclusive"],
            "2026-12-22"
        )

    def test_naive_poll_time_rejected(self):

        with self.assertRaises(ValueError):

            get_poll_config(now=datetime(2026, 12, 24))


class FakeProducer:

    def __init__(self, fail_index=None):

        self.queue = []

        self.fail_index = fail_index

    def __len__(self):

        return len(self.queue)

    def produce(self, **kwargs):

        self.queue.append(kwargs)

    def poll(self, timeout):

        return 0

    def flush(self, timeout):

        for index, item in enumerate(self.queue):

            if index == self.fail_index:

                error = SimpleNamespace(
                    code=lambda: -192
                )

                item["on_delivery"](error, None)

            else:

                message = SimpleNamespace(
                    topic=lambda: item["topic"],
                    partition=lambda: 0,
                    offset=lambda: index
                )

                item["on_delivery"](None, message)

        self.queue.clear()

        return 0


class ProducerTests(unittest.TestCase):

    def test_prepare_valid_batch(self):

        event = make_event()

        result = prepare_batch([event])

        self.assertEqual(len(result), 1)

        self.assertEqual(result[0]["topic"], TOPIC)

        self.assertEqual(
            result[0]["value"],
            encode_json(event)
        )

    def test_empty_batch_rejected(self):

        with self.assertRaises(ValueError):

            prepare_batch([])

    def test_duplicate_batch_rejected(self):

        event = make_event()

        with self.assertRaises(ValueError):

            prepare_batch([event, event])

    def test_oversized_batch_rejected(self):

        with self.assertRaises(ValueError):

            prepare_batch([make_event()] * 501)

    def test_successful_delivery_receipts(self):

        events = [
            make_event(),
            make_event(value="2000")
        ]

        report = publish_batch(FakeProducer(), events)

        self.assertEqual(report["acknowledged"], 2)

        self.assertEqual(
            [item["offset"] for item in report["receipts"]],
            [0, 1]
        )

    def test_partial_delivery_failure(self):

        events = [
            make_event(),
            make_event(value="2000")
        ]

        with self.assertRaises(KafkaPublishError) as context:

            publish_batch(
                FakeProducer(fail_index=1),
                events
            )

        report = context.exception.report

        self.assertEqual(report["acknowledged"], 1)

        self.assertEqual(report["failed"], 1)


def fake_message(event, offset=0):

    return SimpleNamespace(
        error=lambda: None,
        value=lambda: encode_json(event),
        key=lambda: event["partition_key"].encode("utf-8"),
        topic=lambda: TOPIC,
        partition=lambda: 0,
        offset=lambda: offset
    )


class ConsumerTests(unittest.TestCase):

    def test_decode_valid_event(self):

        event = make_event()

        row = decode_message(fake_message(event))

        self.assertEqual(row["event"], event)

        self.assertEqual(row["topic"], TOPIC)

    def test_wrong_partition_key_rejected(self):

        message = fake_message(make_event())

        message.key = lambda: b"incorrect"

        with self.assertRaises(ValueError):

            decode_message(message)

    def test_wrong_topic_rejected(self):

        message = fake_message(make_event())

        message.topic = lambda: "unexpected-topic"

        with self.assertRaises(ValueError):

            decode_message(message)

    def test_handler_executes_before_commit(self):

        consumer = MagicMock()

        consumer.poll.return_value = fake_message(make_event())

        snapshot = [{
            "topic": TOPIC,
            "partition": 0,
            "low_offset": 0,
            "start_offset": 0,
            "end_offset": 1
        }]

        operations = []

        with (
            patch(
                "src.streaming.event_consumer.build_snapshot",
                return_value=snapshot
            ),
            patch(
                "src.streaming.event_consumer.commit_offset",
                side_effect=lambda *args: operations.append("commit")
            )
        ):

            result = consume_snapshot(
                consumer,
                lambda batch: operations.append("persist")
            )

        self.assertEqual(operations, ["persist", "commit"])

        self.assertEqual(result["processed_records"], 1)

    def test_failed_handler_does_not_commit(self):

        consumer = MagicMock()

        consumer.poll.return_value = fake_message(make_event())

        snapshot = [{
            "topic": TOPIC,
            "partition": 0,
            "low_offset": 0,
            "start_offset": 0,
            "end_offset": 1
        }]

        handler = MagicMock(
            side_effect=RuntimeError("Controlled failure")
        )

        with (
            patch(
                "src.streaming.event_consumer.build_snapshot",
                return_value=snapshot
            ),
            patch(
                "src.streaming.event_consumer.commit_offset"
            ) as commit
        ):

            with self.assertRaises(RuntimeError):

                consume_snapshot(consumer, handler)

            commit.assert_not_called()

        consumer.unassign.assert_called_once()


class DurableSinkTests(unittest.TestCase):

    def setUp(self):

        directory = tempfile.TemporaryDirectory()

        self.addCleanup(directory.cleanup)

        self.connection = connect_sink(
            Path(directory.name) / "sink.sqlite3"
        )

        self.addCleanup(self.connection.close)

    def count(self, table):

        return self.connection.execute(
            f"SELECT COUNT(*) FROM {table}"
        ).fetchone()[0]

    def test_new_event_persistence(self):

        result = persist_batch(
            self.connection,
            [make_row(make_event())]
        )

        self.assertEqual(result["new_events"], 1)

        self.assertEqual(self.count("processed_events"), 1)

    def test_redelivered_offset(self):

        row = make_row(make_event())

        persist_batch(self.connection, [row])

        result = persist_batch(self.connection, [row])

        self.assertEqual(result["redelivered_offsets"], 1)

        self.assertEqual(self.count("processed_events"), 1)

        self.assertEqual(self.count("processed_receipts"), 1)

    def test_duplicate_event_different_offset(self):

        event = make_event()

        persist_batch(
            self.connection,
            [make_row(event, 0)]
        )

        result = persist_batch(
            self.connection,
            [make_row(event, 1)]
        )

        self.assertEqual(result["duplicate_events"], 1)

        self.assertEqual(self.count("processed_events"), 1)

        self.assertEqual(self.count("processed_receipts"), 2)

    def test_revised_observation_preserved(self):

        persist_batch(
            self.connection,
            [
                make_row(make_event(), 0),
                make_row(make_event(value="2000"), 1)
            ]
        )

        self.assertEqual(self.count("processed_events"), 2)

        observations = self.connection.execute("""
            SELECT COUNT(DISTINCT observation_id)
            FROM processed_events
        """).fetchone()[0]

        self.assertEqual(observations, 1)

    def test_conflicting_position_rolls_back_batch(self):

        with self.assertRaises(ValueError):

            persist_batch(
                self.connection,
                [
                    make_row(make_event(), 0),
                    make_row(make_event(value="2000"), 0)
                ]
            )

        self.assertEqual(self.count("processed_events"), 0)

        self.assertEqual(self.count("processed_receipts"), 0)


class PublicationLedgerTests(unittest.TestCase):

    def setUp(self):

        directory = tempfile.TemporaryDirectory()

        self.addCleanup(directory.cleanup)

        with patch(
            "src.streaming.publication_ledger.get_storage_path",
            return_value=Path(directory.name)
        ):

            self.connection = connect_ledger()

        self.addCleanup(self.connection.close)

        with self.connection:

            self.connection.execute("""
                INSERT INTO ledger_metadata
                VALUES ('historical_replay_run_id', 'unit-test')
            """)

        self.settings = load_kafka_config()

    def event(self):

        return make_event(mode="incremental_poll")

    def acknowledge(self, event):

        positions = ledger_offsets(
            self.connection,
            self.settings
        )

        report = {
            "acknowledged": 1,
            "receipts": [{
                "event_id": event["event_id"],
                "topic": TOPIC,
                "partition": 0,
                "offset": 0
            }]
        }

        return acknowledge_batch(
            self.connection,
            [event],
            report,
            positions,
            self.settings
        )

    def test_pending_publications_block_retry(self):

        reserve_batch(
            self.connection,
            [self.event()],
            None
        )

        with self.assertRaises(RuntimeError):

            require_ready_ledger(self.connection)

    def test_successful_acknowledgement(self):

        event = self.event()

        reserve_batch(self.connection, [event], None)

        positions = self.acknowledge(event)

        self.assertEqual(positions[f"{TOPIC}:0"], 1)

        require_ready_ledger(self.connection)

    def test_acknowledged_event_skipped(self):

        event = self.event()

        reserve_batch(self.connection, [event], None)

        self.acknowledge(event)

        selected, report = select_events(
            self.connection, [event]
        )

        self.assertEqual(selected, [])

        self.assertEqual(report["skipped_events"], 1)

    def test_revision_selected(self):

        event = self.event()

        reserve_batch(self.connection, [event], None)

        self.acknowledge(event)

        revision = make_event(
            value="2000",
            mode="incremental_poll"
        )

        selected, report = select_events(
            self.connection, [revision]
        )

        self.assertEqual(selected, [revision])

        self.assertEqual(
            report["revised_observations"], 1
        )

    def test_invalid_receipt_keeps_event_pending(self):

        event = self.event()

        reserve_batch(self.connection, [event], None)

        positions = ledger_offsets(
            self.connection,
            self.settings
        )

        report = {
            "acknowledged": 1,
            "receipts": [{
                "event_id": event["event_id"],
                "topic": TOPIC,
                "partition": 0,
                "offset": 99
            }]
        }

        with self.assertRaises(RuntimeError):

            acknowledge_batch(
                self.connection,
                [event],
                report,
                positions,
                self.settings
            )

        with self.assertRaises(RuntimeError):

            require_ready_ledger(self.connection)

    def test_duplicate_observation_in_poll_rejected(self):

        with self.assertRaises(ValueError):

            select_events(
                self.connection,
                [
                    self.event(),
                    make_event(
                        value="2000",
                        mode="incremental_poll"
                    )
                ]
            )


class PendingRecoveryTests(unittest.TestCase):

    def setUp(self):

        directory = tempfile.TemporaryDirectory()

        self.addCleanup(directory.cleanup)

        with patch(
            "src.streaming.publication_ledger.get_storage_path",
            return_value=Path(directory.name)
        ):

            self.connection = connect_ledger()

        self.addCleanup(self.connection.close)

        with self.connection:

            self.connection.execute("""
                INSERT INTO ledger_metadata
                VALUES ('historical_replay_run_id', 'unit-test')
            """)

        self.settings = load_kafka_config()

        self.event = make_event(mode="incremental_poll")

        reserve_batch(
            self.connection,
            [self.event],
            None
        )

    def recover(self, rows):

        offsets = ledger_offsets(
            self.connection,
            self.settings
        )

        offsets[f"{TOPIC}:0"] = len(rows)

        snapshot = [{
            "topic": topic,
            "partition": partition,
            "low_offset": 0,
            "start_offset": 0,
            "end_offset": offsets[f"{topic}:{partition}"]
        }
            for topic in self.settings["topics"].values()
            for partition in range(self.settings["partitions"])
        ]

        def consume(consumer, handler, config, **kwargs):

            if rows:

                handler(rows)

            return {
                "processed_records": len(rows)
            }

        with (
            patch(
                "src.streaming.pending_recovery.read_topic_offsets",
                return_value=offsets
            ),
            patch(
                "src.streaming.pending_recovery.build_snapshot",
                return_value=snapshot
            ),
            patch(
                "src.streaming.pending_recovery.consume_snapshot",
                side_effect=consume
            )
        ):

            return reconcile_ledger(
                self.connection,
                MagicMock(),
                self.settings,
                MagicMock()
            )

    def test_pending_acknowledgement_recovered(self):

        result = self.recover([make_row(self.event)])

        self.assertEqual(
            result["recovered_acknowledgements"], 1
        )

        self.assertEqual(result["pending_after"], 0)

        self.assertEqual(result["status"], "COMPLETED")

    def test_unresolved_pending_event_remains_blocked(self):

        result = self.recover([])

        self.assertEqual(result["pending_after"], 1)

        self.assertEqual(result["status"], "BLOCKED")

    def test_unknown_kafka_event_rejected(self):

        with self.assertRaises(RuntimeError):

            self.recover([
                make_row(make_event(value="9999"))
            ])

        with self.assertRaises(RuntimeError):

            require_ready_ledger(self.connection)


if __name__ == "__main__":

    unittest.main()
