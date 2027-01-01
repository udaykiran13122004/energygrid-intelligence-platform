"""Regression tests for the dbt manifest quality gate."""

import io
import unittest
from contextlib import redirect_stdout
from graphlib import CycleError

from scripts.check_dbt_manifest import validate_manifest


def build_manifest():
    nodes = {}

    for resource, count in (
        ("model", 52),
        ("test", 510),
        ("analysis", 5),
        ("snapshot", 2),
    ):
        for index in range(count):
            node_id = f"{resource}.energygrid.resource_{index}"
            nodes[node_id] = {
                "resource_type": resource,
                "config": {"materialized": "view"},
            }

    sources = {f"source.energygrid.raw.table_{index}": {} for index in range(12)}

    resources = set(nodes) | set(sources)

    parents = {node_id: [] for node_id in resources}
    children = {node_id: [] for node_id in resources}

    model = "model.energygrid.resource_0"
    source = "source.energygrid.raw.table_0"

    parents[model].append(source)
    children[source].append(model)

    return {
        "metadata": {
            "project_name": "energygrid",
            "adapter_type": "snowflake",
            "dbt_version": "1.12.8",
        },
        "nodes": nodes,
        "sources": sources,
        "parent_map": parents,
        "child_map": children,
        "disabled": {
            "model.energygrid.fixture_scd_authority": [],
            "snapshot.energygrid.snap_fixture_scd_authority": [],
        },
    }


class TestDbtManifest(unittest.TestCase):
    def setUp(self):
        self.manifest = build_manifest()

    def validate(self):
        with redirect_stdout(io.StringIO()):
            return validate_manifest(self.manifest)

    def test_valid_manifest(self):
        result = self.validate()

        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["graph_resources"], 581)
        self.assertEqual(result["dependency_edges"], 1)

    def test_wrong_project(self):
        self.manifest["metadata"]["project_name"] = "other"

        with self.assertRaisesRegex(ValueError, "project identity"):
            self.validate()

    def test_wrong_adapter(self):
        self.manifest["metadata"]["adapter_type"] = "postgres"

        with self.assertRaisesRegex(ValueError, "warehouse adapter"):
            self.validate()

    def test_wrong_dbt_version(self):
        self.manifest["metadata"]["dbt_version"] = "0.0.0"

        with self.assertRaisesRegex(ValueError, "dbt version"):
            self.validate()

    def test_model_loss(self):
        del self.manifest["nodes"]["model.energygrid.resource_51"]

        with self.assertRaisesRegex(ValueError, "model:"):
            self.validate()

    def test_data_quality_test_loss(self):
        del self.manifest["nodes"]["test.energygrid.resource_509"]

        with self.assertRaisesRegex(ValueError, "test:"):
            self.validate()

    def test_analysis_loss(self):
        del self.manifest["nodes"]["analysis.energygrid.resource_4"]

        with self.assertRaisesRegex(ValueError, "analysis:"):
            self.validate()

    def test_snapshot_loss(self):
        del self.manifest["nodes"]["snapshot.energygrid.resource_1"]

        with self.assertRaisesRegex(ValueError, "snapshot:"):
            self.validate()

    def test_source_loss(self):
        del self.manifest["sources"]["source.energygrid.raw.table_11"]

        with self.assertRaisesRegex(ValueError, "source count"):
            self.validate()

    def test_unexpected_disabled_resource(self):
        self.manifest["disabled"]["model.energygrid.unexpected"] = []

        with self.assertRaisesRegex(ValueError, "SCD fixtures"):
            self.validate()

    def test_incomplete_parent_map(self):
        del self.manifest["parent_map"]["model.energygrid.resource_0"]

        with self.assertRaisesRegex(ValueError, "parent map"):
            self.validate()

    def test_incomplete_child_map(self):
        del self.manifest["child_map"]["model.energygrid.resource_0"]

        with self.assertRaisesRegex(ValueError, "child map"):
            self.validate()

    def test_missing_dependency(self):
        model = "model.energygrid.resource_0"

        self.manifest["parent_map"][model].append("missing.resource")

        with self.assertRaisesRegex(ValueError, "Missing dependency"):
            self.validate()

    def test_inconsistent_dependency(self):
        source = "source.energygrid.raw.table_0"

        self.manifest["child_map"][source].clear()

        with self.assertRaisesRegex(ValueError, "Inconsistent parent"):
            self.validate()

    def test_circular_dependency(self):
        first = "model.energygrid.resource_0"
        second = "model.energygrid.resource_1"

        self.manifest["parent_map"][first].append(second)
        self.manifest["child_map"][second].append(first)

        self.manifest["parent_map"][second].append(first)
        self.manifest["child_map"][first].append(second)

        with self.assertRaises(CycleError):
            self.validate()


if __name__ == "__main__":
    unittest.main()
