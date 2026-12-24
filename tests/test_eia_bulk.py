import csv
import json
import tempfile
import unittest

from datetime import timezone
from decimal import Decimal
from pathlib import Path

from src.ingestion.eia_bulk import (
    REGION_COLUMNS,
    FUEL_COLUMNS,
    FUEL_COLUMNS_V2,
    KEY_COLUMNS,
    parse_measurement,
    parse_hour_ending,
    resolve_balance_schema,
    profile_balance_csv,
    sha256_file
)

from src.ingestion.eia_bulk_inventory import (
    build_inventory,
    publish_inventory
)


class TestEIABulk(unittest.TestCase):

    def setUp(self):

        temporary = tempfile.TemporaryDirectory()

        self.addCleanup(temporary.cleanup)

        self.root = Path(temporary.name)

    def header(self, expanded=False):

        fuels = (
            FUEL_COLUMNS_V2
            if expanded
            else FUEL_COLUMNS
        )

        return [
            *KEY_COLUMNS,
            *REGION_COLUMNS.values(),
            *fuels.values()
        ]

    def make_csv(
        self,
        filename="EIA930_BALANCE_2024_Jan_Jun.csv",
        expanded=False,
        rows=None,
        extra_columns=()
    ):

        path = self.root / filename

        fields = self.header(expanded)

        fields.extend(extra_columns)

        default = {
            KEY_COLUMNS[0]: "CISO",
            KEY_COLUMNS[1]: "01/01/2024 1:00:00 AM",
            REGION_COLUMNS["D"]: "-1,234.50",
            FUEL_COLUMNS["COL"]: "0"
        }

        if rows is None:
            rows = [{}]

        with path.open(
            "w",
            encoding="utf-8",
            newline=""
        ) as file:

            writer = csv.DictWriter(
                file,
                fieldnames=fields
            )

            writer.writeheader()

            for overrides in rows:

                writer.writerow({
                    **default,
                    **overrides
                })

        return path

    def make_inventory(self):

        first = self.make_csv()

        second = self.make_csv(
            filename="EIA930_BALANCE_2024_Jul_Dec.csv",
            expanded=True,
            rows=[{
                KEY_COLUMNS[1]:
                    "07/01/2024 1:00:00 AM"
            }]
        )

        paths = [first, second]

        checksums = {
            path.name: sha256_file(path)
            for path in paths
        }

        inventory = build_inventory(
            paths,
            checksums
        )

        return paths, checksums, inventory

    def test_numeric_measurements(self):

        self.assertEqual(
            parse_measurement("-1,234.50"),
            Decimal("-1234.50")
        )

        self.assertEqual(
            parse_measurement("0"),
            Decimal("0")
        )

        self.assertIsNone(parse_measurement(""))

    def test_invalid_numeric_measurements(self):

        for value in (
            "NaN", "Infinity", "abc", "12,34"
        ):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    parse_measurement(value)

    def test_utc_timestamp(self):

        midnight = parse_hour_ending(
            "01/01/2024 12:00:00 AM"
        )

        noon = parse_hour_ending(
            "01/01/2024 12:00:00 PM"
        )

        self.assertEqual(midnight.hour, 0)
        self.assertEqual(noon.hour, 12)
        self.assertEqual(noon.tzinfo, timezone.utc)

    def test_invalid_timestamp(self):

        with self.assertRaises(ValueError):

            parse_hour_ending(
                "01/01/2024 1:30:00 AM"
            )

    def test_legacy_schema(self):

        version, mapping = resolve_balance_schema(
            self.header()
        )

        self.assertEqual(
            version,
            "legacy_combined_fuels"
        )

        self.assertEqual(len(mapping), 9)

    def test_expanded_schema(self):

        version, mapping = resolve_balance_schema(
            self.header(expanded=True)
        )

        self.assertEqual(
            version,
            "expanded_storage_fuels"
        )

        self.assertEqual(len(mapping), 16)

    def test_unknown_schema(self):

        header = self.header()

        header.append(
            "Net Generation (MW) from Unexpected Fuel"
        )

        with self.assertRaises(ValueError):

            resolve_balance_schema(header)

    def test_mixed_schema(self):

        header = self.header()

        header.append(FUEL_COLUMNS_V2["BAT"])

        with self.assertRaises(ValueError):

            resolve_balance_schema(header)

    def test_missing_required_column(self):

        header = self.header()

        header.remove(KEY_COLUMNS[0])

        with self.assertRaises(ValueError):

            resolve_balance_schema(header)

    def test_duplicate_header(self):

        header = self.header()

        header.append(KEY_COLUMNS[0])

        with self.assertRaises(ValueError):

            resolve_balance_schema(header)

    def test_original_measurement_profile(self):

        adjusted = "Demand (MW) (Adjusted)"

        imputed = (
            "Net Generation (MW) from Coal (Imputed)"
        )

        path = self.make_csv(
            rows=[{
                adjusted: "9999",
                imputed: "9999"
            }],
            extra_columns=[adjusted, imputed]
        )

        profile = profile_balance_csv(path)

        self.assertEqual(profile["source_rows"], 1)
        self.assertEqual(profile["region_observations"], 1)
        self.assertEqual(profile["fuel_observations"], 1)
        self.assertEqual(profile["total_observations"], 2)

        self.assertNotIn(
            adjusted,
            profile["measurement_counts"]
        )

    def test_expanded_measurement_profile(self):

        path = self.make_csv(
            expanded=True,
            rows=[{
                FUEL_COLUMNS_V2["BAT"]: "-20",
                FUEL_COLUMNS_V2["GEO"]: "10"
            }]
        )

        profile = profile_balance_csv(path)

        self.assertEqual(profile["fuel_observations"], 3)

        self.assertEqual(profile["total_observations"], 4)

    def test_duplicate_source_key(self):

        path = self.make_csv(rows=[{}, {}])

        with self.assertRaisesRegex(
            ValueError, "Duplicate source key"
        ):

            profile_balance_csv(path)

    def test_invalid_source_measurement(self):

        path = self.make_csv(
            rows=[{
                REGION_COLUMNS["D"]: "invalid"
            }]
        )

        with self.assertRaises(ValueError):

            profile_balance_csv(path)

    def test_malformed_csv_row(self):

        path = self.make_csv()

        with path.open("a", encoding="utf-8") as file:

            file.write("CISO,invalid\n")

        with self.assertRaisesRegex(
            ValueError, "Malformed CSV"
        ):

            profile_balance_csv(path)

    def test_empty_source(self):

        path = self.make_csv(rows=[])

        with self.assertRaisesRegex(
            ValueError, "no records"
        ):

            profile_balance_csv(path)

    def test_missing_authority(self):

        path = self.make_csv(
            rows=[{KEY_COLUMNS[0]: ""}]
        )

        with self.assertRaisesRegex(
            ValueError, "Missing balancing authority"
        ):

            profile_balance_csv(path)

    def test_inventory_reconciliation(self):

        paths, checksums, inventory = (
            self.make_inventory()
        )

        self.assertEqual(inventory["source_rows"], 2)
        self.assertEqual(inventory["unique_source_keys"], 2)
        self.assertEqual(inventory["total_observations"], 4)

        self.assertEqual(
            inventory,
            build_inventory(
                list(reversed(paths)),
                checksums
            )
        )

    def test_source_checksum_conflict(self):

        paths, checksums, inventory = (
            self.make_inventory()
        )

        checksums[paths[0].name] = "0" * 64

        with self.assertRaisesRegex(
            ValueError, "checksum mismatch"
        ):

            build_inventory(paths, checksums)

    def test_missing_inventory_file(self):

        paths, checksums, inventory = (
            self.make_inventory()
        )

        with self.assertRaisesRegex(
            ValueError, "Unexpected source file inventory"
        ):

            build_inventory(paths[:1], checksums)

    def test_cross_file_duplicate(self):

        first = self.make_csv()

        second = self.make_csv(
            filename="second.csv"
        )

        paths = [first, second]

        checksums = {
            path.name: sha256_file(path)
            for path in paths
        }

        with self.assertRaisesRegex(
            ValueError, "Cross-file duplicate key"
        ):

            build_inventory(paths, checksums)

    def test_publication_and_reuse(self):

        paths, checksums, inventory = (
            self.make_inventory()
        )

        output = self.root / "published"

        destination, export_id, status = publish_inventory(
            paths, inventory, output
        )

        self.assertEqual(status, "CREATED")

        manifest = json.loads(
            (destination / "manifest.json").read_text()
        )

        self.assertEqual(manifest["export_id"], export_id)

        self.assertEqual(
            manifest["inventory"],
            inventory
        )

        reused = publish_inventory(
            paths, inventory, output
        )

        self.assertEqual(
            reused,
            (destination, export_id, "REUSED")
        )

    def test_corrupted_data_rejected(self):

        paths, checksums, inventory = (
            self.make_inventory()
        )

        output = self.root / "published"

        destination, _, _ = publish_inventory(
            paths, inventory, output
        )

        target = destination / paths[0].name

        data = target.read_bytes()

        target.write_bytes(b"X" + data[1:])

        with self.assertRaisesRegex(
            ValueError, "Published checksum mismatch"
        ):

            publish_inventory(
                paths, inventory, output
            )

    def test_corrupted_manifest_rejected(self):

        paths, checksums, inventory = (
            self.make_inventory()
        )

        output = self.root / "published"

        destination, _, _ = publish_inventory(
            paths, inventory, output
        )

        (destination / "manifest.json").write_text("{}")

        with self.assertRaisesRegex(
            ValueError, "Published manifest mismatch"
        ):

            publish_inventory(
                paths, inventory, output
            )

    def test_failed_publication_cleanup(self):

        paths, checksums, inventory = (
            self.make_inventory()
        )

        paths[0].write_text("corrupted source")

        output = self.root / "published"

        with self.assertRaises(ValueError):

            publish_inventory(
                paths, inventory, output
            )

        self.assertEqual(
            list(output.iterdir()),
            []
        )

    def test_unexpected_published_file(self):

        paths, checksums, inventory = (
            self.make_inventory()
        )

        output = self.root / "published"

        destination, _, _ = publish_inventory(
            paths, inventory, output
        )

        (destination / "unexpected.txt").write_text("x")

        with self.assertRaisesRegex(
            ValueError, "inventory mismatch"
        ):

            publish_inventory(
                paths, inventory, output
            )


if __name__ == "__main__":
    unittest.main()
