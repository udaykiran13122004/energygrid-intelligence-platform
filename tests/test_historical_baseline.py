import hashlib
import json
import tempfile
import unittest

from pathlib import Path
from unittest.mock import patch

from src.streaming.historical_baseline import (
    freeze_historical_baseline
)


class HistoricalBaselineTests(unittest.TestCase):

    def setUp(self):

        directory = tempfile.TemporaryDirectory()

        self.addCleanup(directory.cleanup)

        self.root = Path(directory.name)

        self.audit = self.root / "kafka_replay"

        self.audit.mkdir()

        self.event = {"event_id": "a" * 64}

        digest = hashlib.sha256(
            self.event["event_id"].encode("utf-8")
        ).hexdigest()

        self.entries = [
            {
                "name": "dataset/publication/records.json",
                "path": self.root / "publication/records.json",
                "sha256": "b" * 64
            },
            {
                "name": "dataset/publication/manifest.json",
                "path": self.root / "publication/manifest.json",
                "sha256": "c" * 64
            }
        ]

        journal = [
            {
                "status": "STARTED",
                "run_id": "test-run",
                "plan": {
                    "event_count": 1,
                    "event_id_sha256": digest
                }
            },
            {
                "status": "COMPLETED",
                "run_id": "test-run",
                "acknowledged_records": 1
            }
        ]

        path = self.audit / "historical-replay-test.jsonl"

        path.write_text(
            "\n".join(json.dumps(row) for row in journal)
            + "\n"
        )

    def freeze(self, events):

        with (
            patch(
                "src.streaming.historical_baseline.get_storage_path",
                return_value=self.root
            ),
            patch(
                "src.streaming.historical_baseline.plan_raw_publications",
                return_value={"entries": self.entries}
            ),
            patch(
                "src.streaming.historical_baseline.iter_raw_events",
                side_effect=lambda *args, **kwargs: iter(events)
            )
        ):

            return freeze_historical_baseline()

    def test_initial_baseline_created(self):

        report, status = self.freeze([self.event])

        self.assertEqual(status, "CREATED")

        self.assertEqual(report["record_count"], 1)

        self.assertEqual(len(report["files"]), 2)

    def test_existing_baseline_reused(self):

        first, _ = self.freeze([self.event])

        path = self.audit / "historical-baseline.json"

        before = path.read_bytes()

        second, status = self.freeze([self.event])

        self.assertEqual(status, "REUSED")

        self.assertEqual(first, second)

        self.assertEqual(before, path.read_bytes())

    def test_unexpected_source_event_rejected(self):

        with self.assertRaises(ValueError):

            self.freeze([
                self.event,
                {"event_id": "d" * 64}
            ])

        self.assertFalse(
            (self.audit / "historical-baseline.json").exists()
        )

    def test_changed_baseline_checksum_rejected(self):

        self.freeze([self.event])

        self.entries[0]["sha256"] = "e" * 64

        with self.assertRaises(ValueError):

            self.freeze([self.event])


if __name__ == "__main__":

    unittest.main()
