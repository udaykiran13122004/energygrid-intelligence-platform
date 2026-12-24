import hashlib
import io
import json
import tempfile
import unittest

from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from scripts import export_databricks_inventory as exporter


class InventoryTests(unittest.TestCase):

    def setUp(self):

        self.historical = [
            {
                "event_id": f"h-{dataset}-{i}",
                "dataset": dataset
            }
            for dataset, count in {
                "eia_region_data": 5952,
                "eia_fuel_data": 11154,
                "iem_weather": 1780
            }.items()
            for i in range(count)
        ]

        self.incremental = [
            {
                "event_id": f"i-{dataset}-{i}",
                "dataset": dataset
            }
            for dataset, count in {
                "eia_region_data": 384,
                "eia_fuel_data": 816
            }.items()
            for i in range(count)
        ]

    def load(self):

        with mock.patch.object(
            exporter,
            "iter_baseline_events",
            return_value=self.historical
        ), mock.patch.object(
            exporter,
            "load_poll_events",
            return_value=self.incremental
        ):

            return exporter.load_inventory({})

    def test_valid_inventory(self):

        events = self.load()

        self.assertEqual(len(events), 20086)

        self.assertEqual(
            len({event["event_id"] for event in events}),
            20086
        )

        self.assertEqual(
            Counter(event["dataset"] for event in events),
            exporter.EXPECTED_COUNTS
        )

    def test_historical_count_mismatch(self):

        self.historical.pop()

        with self.assertRaisesRegex(
            ValueError, "Historical inventory mismatch"
        ):
            self.load()

    def test_incremental_count_mismatch(self):

        self.incremental.pop()

        with self.assertRaisesRegex(
            ValueError, "Incremental inventory mismatch"
        ):
            self.load()

    def test_duplicate_event_rejected(self):

        self.incremental[0]["event_id"] = (
            self.historical[0]["event_id"]
        )

        with self.assertRaisesRegex(
            ValueError, "Duplicate event identity"
        ):
            self.load()

    def test_dataset_count_mismatch(self):

        self.historical[0]["dataset"] = "unexpected"

        with self.assertRaisesRegex(
            ValueError, "Dataset count mismatch"
        ):
            self.load()


class DeliveryLedgerTests(unittest.TestCase):

    def receipt(
        self,
        event_id="event-1",
        partition=0,
        offset=0,
        state="ACKNOWLEDGED"
    ):

        return (
            event_id,
            f"observation-{event_id}",
            "eia_region_data",
            "historical_replay",
            "a" * 64,
            "energygrid.region.v1",
            partition,
            offset,
            state
        )

    def load(self, rows):

        connection = mock.Mock()

        connection.execute.return_value.fetchall.return_value = (
            rows
        )

        with mock.patch.object(
            exporter,
            "connect_ledger",
            return_value=connection
        ):
            try:

                return exporter.load_delivery_ledger({})

            finally:

                connection.close.assert_called_once()

    def test_valid_delivery_ledger(self):

        ledger = self.load([
            self.receipt("event-1", offset=0),
            self.receipt("event-2", offset=1)
        ])

        self.assertEqual(len(ledger), 2)

        self.assertEqual(ledger["event-2"]["offset"], 1)

    def test_unacknowledged_publication_rejected(self):

        with self.assertRaisesRegex(
            ValueError, "Unacknowledged publication"
        ):
            self.load([
                self.receipt(state="PENDING")
            ])

    def test_duplicate_ledger_event_rejected(self):

        with self.assertRaisesRegex(
            ValueError, "Duplicate ledger event"
        ):
            self.load([
                self.receipt(offset=0),
                self.receipt(offset=1)
            ])

    def test_duplicate_delivery_position_rejected(self):

        with self.assertRaisesRegex(
            ValueError, "Duplicate Kafka delivery position"
        ):
            self.load([
                self.receipt("event-1"),
                self.receipt("event-2")
            ])

    def test_invalid_delivery_position_rejected(self):

        for partition, offset in [
            (-1, 0),
            (0, -1),
            (0, None)
        ]:

            with self.subTest(
                partition=partition,
                offset=offset
            ):

                with self.assertRaisesRegex(
                    ValueError, "Invalid Kafka delivery position"
                ):

                    self.load([
                        self.receipt(
                            partition=partition,
                            offset=offset
                        )
                    ])

    def test_connection_closed_after_query_failure(self):

        connection = mock.Mock()

        connection.execute.side_effect = RuntimeError(
            "controlled query failure"
        )

        with mock.patch.object(
            exporter,
            "connect_ledger",
            return_value=connection
        ):

            with self.assertRaises(RuntimeError):
                exporter.load_delivery_ledger({})

        connection.close.assert_called_once()


class ImmutableFileTests(unittest.TestCase):

    def test_create_and_reuse(self):

        with tempfile.TemporaryDirectory() as directory:

            path = Path(directory) / "export.jsonl"

            content = b'{"test":true}\n'

            self.assertEqual(
                exporter.write_once(path, content),
                "CREATED"
            )

            self.assertEqual(
                exporter.write_once(path, content),
                "REUSED"
            )

            self.assertEqual(
                path.read_bytes(),
                content
            )

    def test_conflicting_content_preserves_original(self):

        with tempfile.TemporaryDirectory() as directory:

            path = Path(directory) / "export.jsonl"

            exporter.write_once(path, b"original")

            with self.assertRaisesRegex(
                ValueError, "Existing export content mismatch"
            ):
                exporter.write_once(path, b"modified")

            self.assertEqual(
                path.read_bytes(),
                b"original"
            )


class ExportExecutionTests(unittest.TestCase):

    def setUp(self):

        temporary = tempfile.TemporaryDirectory()

        self.addCleanup(temporary.cleanup)

        self.root = Path(temporary.name)

        self.key = "SYNTHETIC_TEST_CREDENTIAL_ONLY"

        self.events = []

        self.ledger = {}

        for event_id, dataset, offset in [
            ("r2", "eia_region_data", 1),
            ("w1", "iem_weather", 0),
            ("r1", "eia_region_data", 0),
            ("f1", "eia_fuel_data", 0)
        ]:

            event = {
                "event_id": event_id,
                "observation_id": f"obs-{event_id}",
                "dataset": dataset,
                "ingestion_mode": "historical_replay",
                "payload": {"value": 100}
            }

            self.events.append(event)

            self.ledger[event_id] = {
                "observation_id": event["observation_id"],
                "dataset": dataset,
                "ingestion_mode": event["ingestion_mode"],
                "content_sha256": exporter.sha256(
                    exporter.encode_json(event)
                ),
                "topic": f"test.{dataset}",
                "partition": 0,
                "offset": offset
            }

        patcher = mock.patch.multiple(
            exporter,
            load_config=mock.Mock(return_value={}),
            load_inventory=mock.Mock(
                side_effect=lambda config: list(self.events)
            ),
            load_delivery_ledger=mock.Mock(
                return_value=self.ledger
            ),
            read_eia_api_key=mock.Mock(
                return_value=self.key
            ),
            get_storage_path=mock.Mock(
                return_value=self.root
            ),
            EXPECTED_COUNTS={
                "eia_region_data": 2,
                "eia_fuel_data": 1,
                "iem_weather": 1
            }
        )

        patcher.start()

        self.addCleanup(patcher.stop)

    def run_export(self):

        output = io.StringIO()

        with redirect_stdout(output):
            exporter.main()

        return output.getvalue()

    def test_export_manifest_and_idempotency(self):

        first_output = self.run_export()

        directories = list(
            self.root.glob("databricks_transfer/export=*")
        )

        self.assertEqual(len(directories), 1)

        directory = directories[0]

        manifest = json.loads(
            (directory / "manifest.json").read_bytes()
        )

        export_id = manifest.pop("export_id")

        self.assertEqual(
            export_id,
            hashlib.sha256(
                exporter.encode_json(manifest)
            ).hexdigest()
        )

        self.assertEqual(
            directory.name,
            f"export={export_id}"
        )

        self.assertEqual(
            manifest["record_count"], 4
        )

        self.assertEqual(
            manifest["unique_event_ids"], 4
        )

        for filename, metadata in manifest["files"].items():

            content = (directory / filename).read_bytes()

            self.assertEqual(
                hashlib.sha256(content).hexdigest(),
                metadata["sha256"]
            )

            self.assertEqual(
                len(content),
                metadata["byte_count"]
            )

            self.assertEqual(
                len(content.splitlines()),
                metadata["record_count"]
            )

            self.assertNotIn(
                self.key.encode("utf-8"),
                content
            )

        region = [
            json.loads(line)
            for line in (
                directory / "eia_region_data.jsonl"
            ).read_bytes().splitlines()
        ]

        self.assertEqual(
            [row["offset"] for row in region],
            [0, 1]
        )

        before = {
            path.name: path.read_bytes()
            for path in directory.iterdir()
        }

        second_output = self.run_export()

        after = {
            path.name: path.read_bytes()
            for path in directory.iterdir()
        }

        self.assertEqual(before, after)

        self.assertEqual(len(after), 4)

        self.assertIn(
            "Manifest status: CREATED",
            first_output
        )

        self.assertIn(
            "Manifest status: REUSED",
            second_output
        )

    def test_inventory_ledger_mismatch_rejected(self):

        self.ledger.pop("r1")

        with self.assertRaisesRegex(
            ValueError, "Source-to-ledger inventory mismatch"
        ):
            self.run_export()

    def test_checksum_mismatch_rejected(self):

        self.ledger["r1"]["content_sha256"] = "0" * 64

        with self.assertRaisesRegex(
            ValueError, "Event content checksum mismatch"
        ):
            self.run_export()

    def test_metadata_mismatch_rejected(self):

        self.ledger["r1"]["observation_id"] = "wrong"

        with self.assertRaisesRegex(
            ValueError, "Event metadata mismatch"
        ):
            self.run_export()

    def test_credentials_in_export_rejected(self):

        event = self.events[0]

        event["payload"]["unexpected_secret"] = self.key

        self.ledger[event["event_id"]]["content_sha256"] = (
            exporter.sha256(exporter.encode_json(event))
        )

        with self.assertRaisesRegex(
            ValueError, "Credential detected in export"
        ):
            self.run_export()

        self.assertFalse(
            (self.root / "databricks_transfer").exists()
        )


if __name__ == "__main__":

    unittest.main()
