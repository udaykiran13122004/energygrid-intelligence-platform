"""Validate the EnergyGrid dbt manifest and dependency graph."""

import argparse
import json
from collections import Counter
from graphlib import TopologicalSorter
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)

    print(f"PASS: {message}")


def validate_manifest(manifest):
    metadata = manifest["metadata"]
    nodes = manifest["nodes"]
    sources = manifest["sources"]
    parents = manifest["parent_map"]
    children = manifest["child_map"]

    require(
        metadata["project_name"] == "energygrid",
        "Correct project identity",
    )
    require(
        metadata["adapter_type"] == "snowflake",
        "Correct warehouse adapter",
    )
    require(
        metadata["dbt_version"] == "1.12.8",
        "Correct dbt version",
    )

    counts = Counter(node["resource_type"] for node in nodes.values())

    minimums = {
        "model": 52,
        "test": 510,
        "analysis": 5,
        "snapshot": 2,
    }

    for resource, minimum in minimums.items():
        actual = counts[resource]
        require(
            actual >= minimum,
            f"{resource}: {actual} >= {minimum}",
        )

    require(len(sources) >= 12, "Minimum source count")

    expected_disabled = {
        "model.energygrid.fixture_scd_authority",
        "snapshot.energygrid.snap_fixture_scd_authority",
    }

    require(
        set(manifest["disabled"]) == expected_disabled,
        "Only expected SCD fixtures are disabled",
    )

    resources = set(nodes) | set(sources)

    require(
        set(parents) == resources,
        "Complete parent map",
    )
    require(
        set(children) == resources,
        "Complete child map",
    )

    edges = 0

    for node_id, dependencies in parents.items():
        for dependency in dependencies:
            if dependency not in resources:
                raise ValueError(f"Missing dependency: {dependency}")

            if node_id not in children[dependency]:
                raise ValueError(f"Inconsistent parent map: {node_id}")

            edges += 1

    for node_id, dependents in children.items():
        for dependent in dependents:
            if dependent not in resources:
                raise ValueError(f"Unknown dependent: {dependent}")

            if node_id not in parents[dependent]:
                raise ValueError(f"Inconsistent child map: {dependent}")

    ordered = list(TopologicalSorter(parents).static_order())

    require(
        len(ordered) == len(resources),
        "Complete acyclic dependency graph",
    )

    materializations = Counter(
        node["config"]["materialized"]
        for node in nodes.values()
        if node["resource_type"] == "model"
    )

    test_types = Counter(
        "generic" if node.get("test_metadata") else "singular"
        for node in nodes.values()
        if node["resource_type"] == "test"
    )

    return {
        "project": metadata["project_name"],
        "dbt_version": metadata["dbt_version"],
        "adapter": metadata["adapter_type"],
        "resource_counts": dict(counts),
        "sources": len(sources),
        "graph_resources": len(resources),
        "dependency_edges": edges,
        "materializations": dict(materializations),
        "test_types": dict(test_types),
        "disabled_resources": sorted(manifest["disabled"]),
        "status": "passed",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()

    try:
        manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
        summary = validate_manifest(manifest)

        report = json.dumps(
            summary,
            indent=2,
            sort_keys=True,
        )

        if args.report:
            args.report.write_text(
                report + "\n",
                encoding="utf-8",
            )

    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(f"DBT MANIFEST QUALITY GATE: FAILED: {exc}")
        return 1

    print(report)
    print("DBT MANIFEST QUALITY GATE: PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
