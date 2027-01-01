"""Regression tests for Snowflake SQL literal construction."""

import sys
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"

sys.path.insert(0, str(SCRIPTS_DIR))

from load_incremental_snowflake import (  # noqa: E402
    generate_copy_statement,
)
from reconcile_incremental_snowflake import (  # noqa: E402
    generate_reconciliation,
    sql_literal,
)


class SnowflakeSQLLiteralTests(unittest.TestCase):
    def test_ordinary_text(self):
        self.assertEqual(
            sql_literal("energygrid"),
            "'energygrid'",
        )

    def test_empty_string(self):
        self.assertEqual(sql_literal(""), "''")

    def test_single_quote_escaping(self):
        self.assertEqual(
            sql_literal("O'Brien"),
            "'O''Brien'",
        )

    def test_backslash_escaping(self):
        self.assertEqual(
            sql_literal(r"a\b"),
            r"'a\\b'",
        )

    def test_trailing_backslash_escaping(self):
        self.assertEqual(
            sql_literal("abc\\"),
            "'abc\\\\'",
        )

    def test_combined_quote_and_backslash_escaping(self):
        self.assertEqual(
            sql_literal("a\\'b"),
            r"'a\\''b'",
        )

    def test_integer_compatibility(self):
        self.assertEqual(sql_literal(12345), "'12345'")

    def test_none_compatibility(self):
        self.assertEqual(sql_literal(None), "'None'")


class SnowflakeGeneratorSecurityTests(unittest.TestCase):
    def setUp(self):
        self.run_id = "82c11e32-d5e9-439f-8683-83a61ab1c10d"

        self.entry = {
            "dataset": "fuel_observations",
            "record_count": 1,
            "size_bytes": 24,
            "columns": [
                {"name": "record_key", "type": "string"},
                {"name": "value", "type": "double"},
            ],
        }

        self.manifest = {
            "source_run_id": self.run_id,
            "batch_key": ("energygrid_incremental_pipeline:2024-07-01:2024-07-02"),
            "source_manifest_sha256": "a" * 64,
        }

        self.path = Path("part-00000.parquet")

    def generators(self):
        return {
            "COPY": generate_copy_statement,
            "Reconciliation": lambda rid, entry, path: generate_reconciliation(
                rid, self.manifest, entry, path
            ),
        }

    def verify_rejection(self, run_id, entry, path, message):
        for name, generator in self.generators().items():
            with (
                self.subTest(generator=name),
                self.assertRaisesRegex((RuntimeError, ValueError), message),
            ):
                generator(run_id, entry, path)

    def test_valid_generator_inputs(self):
        for name, generator in self.generators().items():
            with self.subTest(generator=name):
                query = generator(self.run_id, self.entry, self.path)

                self.assertIsInstance(query, str)
                self.assertTrue(query.strip())
                self.assertIn(self.run_id, query)

    def test_invalid_run_id_rejected(self):
        self.verify_rejection(
            "invalid",
            self.entry,
            self.path,
            "UUID|Invalid canonical run ID",
        )

    def test_unknown_dataset_rejected(self):
        self.entry["dataset"] = "unknown"

        self.verify_rejection(
            self.run_id,
            self.entry,
            self.path,
            "Unexpected export dataset",
        )

    def test_unsafe_filename_rejected(self):
        self.verify_rejection(
            self.run_id,
            self.entry,
            Path("invalid;file.parquet"),
            "Unsafe Parquet filename",
        )

    def test_invalid_extension_rejected(self):
        self.verify_rejection(
            self.run_id,
            self.entry,
            Path("part.csv"),
            "Unsafe Parquet filename",
        )

    def test_unsafe_column_rejected(self):
        self.entry["columns"][0]["name"] = "invalid;column"

        self.verify_rejection(
            self.run_id,
            self.entry,
            self.path,
            "Invalid export column identifier",
        )

    def test_boolean_record_count_rejected(self):
        self.entry["record_count"] = True

        self.verify_rejection(
            self.run_id,
            self.entry,
            self.path,
            "Invalid export numeric field: record_count",
        )

    def test_negative_record_count_rejected(self):
        self.entry["record_count"] = -1

        self.verify_rejection(
            self.run_id,
            self.entry,
            self.path,
            "Invalid export numeric field: record_count",
        )

    def test_duplicate_column_rejected(self):
        self.entry["columns"].append(dict(self.entry["columns"][0]))

        self.verify_rejection(
            self.run_id,
            self.entry,
            self.path,
            "Duplicate export column identifier",
        )

    def test_reserved_column_rejected(self):
        self.entry["columns"][0]["name"] = "transfer_file_name"

        self.verify_rejection(
            self.run_id,
            self.entry,
            self.path,
            "Source and metadata column collision",
        )

    def test_unsupported_type_rejected(self):
        self.entry["columns"][0]["type"] = "unsupported"

        self.verify_rejection(
            self.run_id,
            self.entry,
            self.path,
            "Unsupported source type",
        )

    def test_invalid_file_size_rejected(self):
        self.entry["size_bytes"] = -1

        self.verify_rejection(
            self.run_id,
            self.entry,
            self.path,
            "Invalid export numeric field: size_bytes",
        )


class SnowflakeAuditMergeSecurityTests(unittest.TestCase):
    def setUp(self):
        import audit_incremental_snowflake_cli as audit

        self.audit = audit

        self.run_config = (
            audit.RUN_TABLE,
            audit.WORK_RUN,
            list(audit.RUN_COLUMNS),
            ("TRANSFER_RUN_ID",),
        )

        self.dataset_config = (
            audit.DATASET_TABLE,
            audit.WORK_DATASETS,
            list(audit.DATASET_COLUMNS),
            ("TRANSFER_RUN_ID", "DATASET"),
        )

    def verify_rejection(self, index, value):
        config = list(self.run_config)
        config[index] = value

        with self.assertRaisesRegex(
            RuntimeError,
            "Invalid audit MERGE configuration",
        ):
            self.audit.generate_merge(*config)

    def test_approved_run_configuration(self):
        query = self.audit.generate_merge(*self.run_config)

        self.assertIn(
            f"MERGE INTO {self.audit.RUN_TABLE}",
            query,
        )
        self.assertIn(
            f"USING {self.audit.WORK_RUN}",
            query,
        )
        self.assertIn(
            "t.TRANSFER_RUN_ID = s.TRANSFER_RUN_ID",
            query,
        )

    def test_approved_dataset_configuration(self):
        query = self.audit.generate_merge(*self.dataset_config)

        self.assertIn(
            f"MERGE INTO {self.audit.DATASET_TABLE}",
            query,
        )
        self.assertIn(
            f"USING {self.audit.WORK_DATASETS}",
            query,
        )
        self.assertIn(
            "t.DATASET = s.DATASET",
            query,
        )

    def test_unknown_target_table_rejected(self):
        self.verify_rejection(0, "UNKNOWN_TABLE")

    def test_unknown_source_table_rejected(self):
        self.verify_rejection(1, "UNKNOWN_SOURCE")

    def test_mismatched_source_table_rejected(self):
        self.verify_rejection(1, self.audit.WORK_DATASETS)

    def test_unknown_column_rejected(self):
        self.verify_rejection(
            2,
            self.run_config[2] + ["UNKNOWN_COLUMN"],
        )

    def test_unsafe_column_rejected(self):
        self.verify_rejection(
            2,
            self.run_config[2] + ["INVALID;COLUMN"],
        )

    def test_incorrect_merge_key_rejected(self):
        self.verify_rejection(3, ("DATASET",))

    def test_empty_merge_keys_rejected(self):
        self.verify_rejection(3, ())

    def test_mismatched_column_inventory_rejected(self):
        self.verify_rejection(2, list(self.audit.DATASET_COLUMNS))


class SnowflakeMetadataSecurityTests(unittest.TestCase):
    def setUp(self):
        import audit_incremental_snowflake_cli as audit
        import merge_incremental_snowflake as merge
        from upload_incremental_snowflake import (
            validate_sql_manifest_metadata,
        )

        self.validate = validate_sql_manifest_metadata

        self.run_id = "82c11e32-d5e9-439f-8683-83a61ab1c10d"

        self.manifest = {
            "source_run_id": self.run_id,
            "source_manifest_sha256": "a" * 64,
            "batch_key": ("energygrid_incremental_pipeline:2024-07-01:2024-07-02"),
        }

        self.entry = {
            "dataset": "fuel_observations",
            "record_count": 1,
            "size_bytes": 24,
            "columns": [
                {"name": "record_key", "type": "string"},
                {"name": "value", "type": "double"},
            ],
        }

        self.path = Path("part-00000.parquet")

        self.generators = {
            "Audit": lambda metadata: audit.generate_sql(
                self.run_id, "b" * 64, metadata, []
            ),
            "MERGE": lambda metadata: merge.generate_sql(
                self.run_id, "b" * 64, metadata, []
            ),
            "Reconciliation": lambda metadata: generate_reconciliation(
                self.run_id,
                metadata,
                self.entry,
                self.path,
            ),
        }

    def verify_rejection(self, field, value, message):
        metadata = dict(self.manifest)
        metadata[field] = value

        with self.assertRaisesRegex(RuntimeError, message):
            self.validate(self.run_id, metadata)

        for name, generator in self.generators.items():
            with (
                self.subTest(generator=name),
                self.assertRaisesRegex(RuntimeError, message),
            ):
                generator(metadata)

    def test_valid_metadata_accepted(self):
        self.validate(self.run_id, self.manifest)

    def test_mismatched_run_identity_rejected(self):
        self.verify_rejection(
            "source_run_id",
            "00000000-0000-0000-0000-000000000000",
            "Manifest source run mismatch",
        )

    def test_short_checksum_rejected(self):
        self.verify_rejection(
            "source_manifest_sha256",
            "a" * 63,
            "Invalid source manifest checksum",
        )

    def test_non_hexadecimal_checksum_rejected(self):
        self.verify_rejection(
            "source_manifest_sha256",
            "z" * 64,
            "Invalid source manifest checksum",
        )

    def test_uppercase_checksum_rejected(self):
        self.verify_rejection(
            "source_manifest_sha256",
            "A" * 64,
            "Invalid source manifest checksum",
        )

    def test_missing_checksum_rejected(self):
        self.verify_rejection(
            "source_manifest_sha256",
            None,
            "Invalid source manifest checksum",
        )

    def test_unknown_pipeline_rejected(self):
        self.verify_rejection(
            "batch_key",
            "unknown_pipeline:2024-07-01:2024-07-02",
            "Invalid manifest batch key",
        )

    def test_invalid_calendar_date_rejected(self):
        metadata = dict(self.manifest)
        metadata["batch_key"] = "energygrid_incremental_pipeline:2024-02-30:2024-03-01"

        with self.assertRaises(ValueError):
            self.validate(self.run_id, metadata)

        for name, generator in self.generators.items():
            with self.subTest(generator=name):
                with self.assertRaises(ValueError):
                    generator(metadata)

    def test_reversed_window_rejected(self):
        self.verify_rejection(
            "batch_key",
            "energygrid_incremental_pipeline:2024-07-02:2024-07-01",
            "Invalid manifest batch window",
        )

    def test_zero_day_window_rejected(self):
        self.verify_rejection(
            "batch_key",
            "energygrid_incremental_pipeline:2024-07-01:2024-07-01",
            "Invalid manifest batch window",
        )

    def test_multi_day_window_rejected(self):
        self.verify_rejection(
            "batch_key",
            "energygrid_incremental_pipeline:2024-07-01:2024-07-03",
            "Invalid manifest batch window",
        )

    def test_dollar_delimiter_rejected(self):
        self.verify_rejection(
            "batch_key",
            self.manifest["batch_key"] + "$$",
            "Invalid manifest batch key",
        )

    def test_missing_batch_key_rejected(self):
        self.verify_rejection(
            "batch_key",
            None,
            "Invalid manifest batch key",
        )


class SnowflakeTransferHashSecurityTests(unittest.TestCase):
    def setUp(self):
        import audit_incremental_snowflake_cli as audit
        import merge_incremental_snowflake as merge
        from upload_incremental_snowflake import (
            validate_transfer_manifest_hash,
        )

        self.validate = validate_transfer_manifest_hash

        self.run_id = "82c11e32-d5e9-439f-8683-83a61ab1c10d"

        self.manifest = {
            "source_run_id": self.run_id,
            "source_manifest_sha256": "a" * 64,
            "batch_key": ("energygrid_incremental_pipeline:2024-07-01:2024-07-02"),
        }

        self.generators = {
            "Audit": audit.generate_sql,
            "MERGE": merge.generate_sql,
        }

    def verify_rejection(self, value):
        message = "Invalid transfer manifest checksum"

        with self.assertRaisesRegex(RuntimeError, message):
            self.validate(value)

        for name, generator in self.generators.items():
            with (
                self.subTest(generator=name),
                self.assertRaisesRegex(RuntimeError, message),
            ):
                generator(
                    self.run_id,
                    value,
                    self.manifest,
                    [],
                )

    def test_valid_checksum_accepted(self):
        self.validate("0123456789abcdef" * 4)

    def test_short_checksum_rejected(self):
        self.verify_rejection("a" * 63)

    def test_long_checksum_rejected(self):
        self.verify_rejection("a" * 65)

    def test_non_hexadecimal_checksum_rejected(self):
        self.verify_rejection("z" * 64)

    def test_uppercase_checksum_rejected(self):
        self.verify_rejection("A" * 64)

    def test_missing_checksum_rejected(self):
        self.verify_rejection(None)

    def test_numeric_checksum_rejected(self):
        self.verify_rejection(12345)

    def test_dollar_delimiter_rejected(self):
        self.verify_rejection("a" * 62 + "$$")


class SnowflakeBoundarySecurityTests(unittest.TestCase):
    def setUp(self):
        import merge_incremental_snowflake as merge

        self.merge = merge
        self.validate = merge.validate_merge_sql_boundary

    def verify_rejection(self, query, message):
        with self.assertRaisesRegex(RuntimeError, message):
            self.validate(query)

    def test_valid_sql_preserved(self):
        query = "EXECUTE IMMEDIATE $$ BEGIN NULL; END; $$;"

        self.assertEqual(self.validate(query), query)

    def test_missing_delimiters_rejected(self):
        self.verify_rejection(
            "SELECT 1;",
            "Invalid MERGE SQL delimiter count",
        )

    def test_missing_closing_delimiter_rejected(self):
        self.verify_rejection(
            "EXECUTE IMMEDIATE $$ BEGIN NULL; END;",
            "Invalid MERGE SQL delimiter count",
        )

    def test_unexpected_internal_delimiter_rejected(self):
        self.verify_rejection(
            "EXECUTE IMMEDIATE $$ BEGIN $$ NULL; END; $$;",
            "Invalid MERGE SQL delimiter count",
        )

    def test_incorrect_opening_boundary_rejected(self):
        self.verify_rejection(
            "SELECT $$ BEGIN NULL; END; $$;",
            "Invalid MERGE SQL opening boundary",
        )

    def test_incorrect_closing_boundary_rejected(self):
        self.verify_rejection(
            "EXECUTE IMMEDIATE $$ BEGIN NULL; END; $$",
            "Invalid MERGE SQL closing boundary",
        )

    def test_empty_sql_block_rejected(self):
        self.verify_rejection(
            "EXECUTE IMMEDIATE $$   $$;",
            "Empty MERGE SQL block",
        )

    def test_invalid_input_type_rejected(self):
        self.verify_rejection(
            None,
            "Invalid MERGE SQL delimiter count",
        )

    def test_generator_enforces_boundary_guard(self):
        from unittest.mock import patch

        run_id = "82c11e32-d5e9-439f-8683-83a61ab1c10d"

        manifest = {
            "source_run_id": run_id,
            "source_manifest_sha256": "a" * 64,
            "batch_key": ("energygrid_incremental_pipeline:2024-07-01:2024-07-02"),
        }

        from upload_incremental_snowflake import EXPECTED_DATASETS

        inventory = []

        for dataset in sorted(EXPECTED_DATASETS):
            hourly = dataset.startswith("hourly_")
            layer = "m12_gold" if hourly else "m12_silver"

            path = Path(dataset) / "part-00000.parquet"

            entry = {
                "dataset": dataset,
                "source_table": f"energygrid.{layer}.{dataset}",
                "relative_path": f"{dataset}/{path.name}",
                "sha256": "a" * 64,
                "record_count": 1,
                "size_bytes": 24,
                "columns": [
                    {"name": "record_key", "type": "string"},
                    {"name": "source_run_id", "type": "string"},
                    {
                        "name": ("analytics_sha256" if hourly else "payload_sha256"),
                        "type": "string",
                    },
                    {"name": "value", "type": "double"},
                ],
            }

            inventory.append((entry, path))

        manifest["files"] = [entry for entry, _ in inventory]

        with patch.object(
            self.merge,
            "validate_merge_sql_boundary",
            wraps=self.validate,
        ) as guard:
            query = self.merge.generate_sql(
                run_id,
                "b" * 64,
                manifest,
                inventory,
            )

            guard.assert_called_once_with(query)

        self.assertEqual(query.count("$$"), 2)


class SnowflakeDatasetSecurityTests(unittest.TestCase):
    def setUp(self):
        import audit_incremental_snowflake_cli as audit
        import merge_incremental_snowflake as merge
        from upload_incremental_snowflake import (
            EXPECTED_DATASETS,
            validate_sql_entry_metadata,
            validate_sql_inventory,
        )

        self.validate_entry = validate_sql_entry_metadata
        self.validate_inventory = validate_sql_inventory

        self.audit = audit
        self.merge = merge

        self.run_id = "82c11e32-d5e9-439f-8683-83a61ab1c10d"

        self.manifest = {
            "source_run_id": self.run_id,
            "source_manifest_sha256": "a" * 64,
            "batch_key": ("energygrid_incremental_pipeline:2024-07-01:2024-07-02"),
        }

        self.inventory = []

        for dataset in sorted(EXPECTED_DATASETS):
            hourly = dataset.startswith("hourly_")
            layer = "m12_gold" if hourly else "m12_silver"

            path = Path(dataset) / "part-00000.parquet"

            entry = {
                "dataset": dataset,
                "source_table": f"energygrid.{layer}.{dataset}",
                "relative_path": f"{dataset}/{path.name}",
                "sha256": "a" * 64,
                "record_count": 1,
                "size_bytes": 24,
                "columns": [
                    {"name": "record_key", "type": "string"},
                    {"name": "source_run_id", "type": "string"},
                    {
                        "name": ("analytics_sha256" if hourly else "payload_sha256"),
                        "type": "string",
                    },
                    {"name": "value", "type": "double"},
                ],
            }

            self.inventory.append((entry, path))

        self.manifest["files"] = [entry for entry, _ in self.inventory]

    def verify_inventory_rejection(self, inventory, message):

        with self.assertRaisesRegex(RuntimeError, message):
            self.validate_inventory(self.run_id, inventory)

        for name, generator in (
            ("Audit", self.audit.generate_sql),
            ("MERGE", self.merge.generate_sql),
        ):
            with (
                self.subTest(generator=name),
                self.assertRaisesRegex(RuntimeError, message),
            ):
                generator(
                    self.run_id,
                    "b" * 64,
                    self.manifest,
                    inventory,
                )

    def verify_entry_rejection(self, field, value, message):
        from copy import deepcopy

        inventory = deepcopy(self.inventory)

        entry, path = inventory[0]
        entry[field] = value

        with self.assertRaisesRegex(RuntimeError, message):
            self.validate_entry(self.run_id, entry, path)

        self.verify_inventory_rejection(inventory, message)

        with self.assertRaisesRegex(RuntimeError, message):
            self.merge.generate_dataset_sql(
                self.run_id,
                self.manifest,
                entry,
                path,
            )

    def test_valid_inventory_accepted(self):
        self.validate_inventory(self.run_id, self.inventory)

    def test_unknown_source_table_rejected(self):
        self.verify_entry_rejection(
            "source_table",
            "unknown.table",
            "Unexpected export source table",
        )

    def test_missing_source_table_rejected(self):
        self.verify_entry_rejection(
            "source_table",
            None,
            "Unexpected export source table",
        )

    def test_incorrect_relative_path_rejected(self):
        self.verify_entry_rejection(
            "relative_path",
            "unknown/part-00000.parquet",
            "Unexpected export relative path",
        )

    def test_directory_traversal_rejected(self):
        self.verify_entry_rejection(
            "relative_path",
            "../part-00000.parquet",
            "Unexpected export relative path",
        )

    def test_dollar_delimiter_rejected(self):
        entry, _ = self.inventory[0]

        self.verify_entry_rejection(
            "relative_path",
            entry["relative_path"] + "$$",
            "Unexpected export relative path",
        )

    def test_short_file_checksum_rejected(self):
        self.verify_entry_rejection(
            "sha256",
            "a" * 63,
            "Invalid export file checksum",
        )

    def test_invalid_hexadecimal_checksum_rejected(self):
        self.verify_entry_rejection(
            "sha256",
            "z" * 64,
            "Invalid export file checksum",
        )

    def test_missing_file_checksum_rejected(self):
        self.verify_entry_rejection(
            "sha256",
            None,
            "Invalid export file checksum",
        )

    def test_empty_inventory_rejected(self):
        self.verify_inventory_rejection(
            [],
            "Unexpected SQL inventory count",
        )

    def test_missing_dataset_rejected(self):
        self.verify_inventory_rejection(
            self.inventory[:-1],
            "Unexpected SQL inventory count",
        )

    def test_duplicate_dataset_rejected(self):
        self.verify_inventory_rejection(
            self.inventory[:-1] + [self.inventory[0]],
            "Duplicate SQL inventory dataset",
        )

    def test_additional_dataset_rejected(self):
        self.verify_inventory_rejection(
            self.inventory + [self.inventory[0]],
            "Unexpected SQL inventory count",
        )

    def test_invalid_inventory_type_rejected(self):
        self.verify_inventory_rejection(
            None,
            "Invalid SQL inventory structure",
        )

    def test_malformed_inventory_entry_rejected(self):
        self.verify_inventory_rejection(
            self.inventory[:-1] + [None],
            "Invalid SQL inventory entry",
        )


class SnowflakeConsistencySecurityTests(unittest.TestCase):
    def setUp(self):
        from copy import deepcopy

        from upload_incremental_snowflake import (
            validate_manifest_inventory_consistency,
        )

        fixture = SnowflakeDatasetSecurityTests()
        fixture.setUp()

        self.run_id = fixture.run_id
        self.manifest = deepcopy(fixture.manifest)
        self.inventory = deepcopy(fixture.inventory)

        self.audit = fixture.audit
        self.merge = fixture.merge
        self.validate = validate_manifest_inventory_consistency

    def verify_rejection(self, message):
        with self.assertRaisesRegex(RuntimeError, message):
            self.validate(
                self.run_id,
                self.manifest,
                self.inventory,
            )

        for name, generator in (
            ("Audit", self.audit.generate_sql),
            ("MERGE", self.merge.generate_sql),
        ):
            with (
                self.subTest(generator=name),
                self.assertRaisesRegex(RuntimeError, message),
            ):
                generator(
                    self.run_id,
                    "b" * 64,
                    self.manifest,
                    self.inventory,
                )

    def test_valid_manifest_consistency(self):
        self.validate(
            self.run_id,
            self.manifest,
            self.inventory,
        )

    def test_manifest_order_independence(self):
        self.manifest["files"].reverse()

        self.validate(
            self.run_id,
            self.manifest,
            self.inventory,
        )

    def test_missing_file_inventory_rejected(self):
        del self.manifest["files"]

        self.verify_rejection("Invalid manifest file inventory")

    def test_empty_file_inventory_rejected(self):
        self.manifest["files"] = []

        self.verify_rejection("Unexpected manifest file count")

    def test_missing_manifest_dataset_rejected(self):
        self.manifest["files"].pop()

        self.verify_rejection("Unexpected manifest file count")

    def test_duplicate_manifest_dataset_rejected(self):
        files = self.manifest["files"]
        files[-1] = files[0]

        self.verify_rejection("Duplicate manifest dataset")

    def test_malformed_manifest_entry_rejected(self):
        self.manifest["files"][-1] = None

        self.verify_rejection("Invalid manifest file entry")

    def test_unknown_manifest_dataset_rejected(self):
        self.manifest["files"][0]["dataset"] = "unknown"

        self.verify_rejection("Unexpected manifest dataset")

    def test_inconsistent_record_count_rejected(self):
        self.inventory[0][0]["record_count"] += 1

        self.verify_rejection("Manifest inventory mismatch")

    def test_inconsistent_file_size_rejected(self):
        self.inventory[0][0]["size_bytes"] += 1

        self.verify_rejection("Manifest inventory mismatch")

    def test_inconsistent_checksum_rejected(self):
        self.inventory[0][0]["sha256"] = "c" * 64

        self.verify_rejection("Manifest inventory mismatch")

    def test_inconsistent_columns_rejected(self):
        self.inventory[0][0]["columns"].append(
            {
                "name": "unexpected_column",
                "type": "string",
            }
        )

        self.verify_rejection("Manifest inventory mismatch")


class SnowflakeReplayStageSecurityTests(unittest.TestCase):
    def setUp(self):
        from copy import deepcopy

        import validate_incremental_snowflake_replay as replay
        import validate_incremental_snowflake_stage as stage

        fixture = SnowflakeDatasetSecurityTests()
        fixture.setUp()

        self.replay = replay
        self.stage = stage
        self.run_id = fixture.run_id
        self.manifest = deepcopy(fixture.manifest)
        self.inventory = deepcopy(fixture.inventory)
        self.manifest_hash = "b" * 64

        self.target = f"{replay.CORE_SCHEMA}.FUEL_OBSERVATIONS"

        self.baseline = f"{replay.CORE_SCHEMA}.M12_BASELINE_FUEL_OBSERVATIONS"

        self.message = "FULL RECORD REPLAY VALIDATION PASSED"

    def test_valid_replay_generation(self):
        from unittest.mock import patch

        with patch(
            "subprocess.run",
            side_effect=AssertionError("External execution"),
        ) as blocked:
            query = self.replay.build_replay_sql(
                self.run_id,
                self.manifest_hash,
                self.manifest,
                self.inventory,
            )

            self.assertIn(
                "ALL REPLAY VALIDATIONS PASSED",
                query,
            )

            self.assertIn(
                "M12_FIXTURE_FUEL_OBSERVATIONS",
                query,
            )

            blocked.assert_not_called()

    def test_approved_comparison(self):
        query = self.replay.compare_tables(
            self.target,
            self.baseline,
        )

        self.assertIn("MINUS", query)

    def test_unknown_comparison_table_rejected(self):
        with self.assertRaises(RuntimeError):
            self.replay.compare_tables(
                "UNKNOWN_TABLE",
                self.baseline,
            )

    def test_unknown_comparison_expression_rejected(self):
        with self.assertRaises(RuntimeError):
            self.replay.compare_tables(
                self.target,
                "UNKNOWN_EXPRESSION",
            )

    def test_mismatched_dataset_comparison_rejected(self):
        with self.assertRaises(RuntimeError):
            self.replay.compare_tables(
                self.target,
                f"{self.replay.CORE_SCHEMA}.M12_BASELINE_HOURLY_WEATHER",
            )

    def test_unapproved_validation_message_rejected(self):
        with self.assertRaises(RuntimeError):
            self.replay.validation_block(
                "SELECT 1;",
                "UNKNOWN_MESSAGE",
            )

    def test_embedded_dollar_delimiter_rejected(self):
        with self.assertRaises(RuntimeError):
            self.replay.validation_block(
                "SELECT 1; $$",
                self.message,
            )

    def test_empty_validation_block_rejected(self):
        with self.assertRaises(RuntimeError):
            self.replay.validation_block(
                "",
                self.message,
            )

    def test_invalid_replay_checksum_rejected(self):
        with self.assertRaises(RuntimeError):
            self.replay.build_replay_sql(
                self.run_id,
                "invalid",
                self.manifest,
                self.inventory,
            )

    def test_inconsistent_replay_inventory_rejected(self):
        self.inventory[0][0]["record_count"] += 1

        with self.assertRaises(RuntimeError):
            self.replay.build_replay_sql(
                self.run_id,
                self.manifest_hash,
                self.manifest,
                self.inventory,
            )

    def test_valid_stage_sql_generation(self):
        from unittest.mock import patch

        with patch.object(self.stage, "snow_sql") as mock_sql:
            self.stage.validate_staged_records(
                "offline-test",
                self.run_id,
                self.inventory,
            )

            mock_sql.assert_called_once()

            query = mock_sql.call_args.args[1]

            self.assertIn("FINAL_STATUS", query)
            self.assertIn("UNION ALL", query)

    def verify_stage_rejection(self, function, run_id, inventory):
        from unittest.mock import patch

        with patch.object(self.stage, "snow_sql") as mock_sql:
            with self.assertRaises((RuntimeError, ValueError)):
                function(
                    "offline-test",
                    run_id,
                    inventory,
                )

            mock_sql.assert_not_called()

    def test_remote_invalid_dataset_rejected(self):
        self.inventory[0][0]["dataset"] = "unknown"

        self.verify_stage_rejection(
            self.stage.validate_remote_files,
            self.run_id,
            self.inventory,
        )

    def test_stage_invalid_dataset_rejected(self):
        self.inventory[0][0]["dataset"] = "unknown"

        self.verify_stage_rejection(
            self.stage.validate_staged_records,
            self.run_id,
            self.inventory,
        )

    def test_remote_invalid_uuid_rejected(self):
        self.verify_stage_rejection(
            self.stage.validate_remote_files,
            "invalid-run",
            self.inventory,
        )

    def test_stage_invalid_uuid_rejected(self):
        self.verify_stage_rejection(
            self.stage.validate_staged_records,
            "invalid-run",
            self.inventory,
        )

    def test_remote_incomplete_inventory_rejected(self):
        self.verify_stage_rejection(
            self.stage.validate_remote_files,
            self.run_id,
            self.inventory[:-1],
        )

    def test_stage_incomplete_inventory_rejected(self):
        self.verify_stage_rejection(
            self.stage.validate_staged_records,
            self.run_id,
            self.inventory[:-1],
        )


if __name__ == "__main__":
    unittest.main()
