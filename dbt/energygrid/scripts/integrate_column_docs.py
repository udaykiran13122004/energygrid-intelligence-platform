import json
from pathlib import Path
from copy import deepcopy
from collections import Counter

import yaml


ROOT = Path(__file__).resolve().parents[1]

manifest = json.loads(
    (ROOT / "target/manifest.json").read_text()
)

catalog = json.loads(
    (ROOT / "target/catalog.json").read_text()
)

definitions = json.loads(
    (ROOT / "docs/column_definitions.json").read_text()
)

documents = {}
original_documents = {}
resources = {}

stats = Counter()


# Discover existing YAML resource definitions.

for directory in ("models", "snapshots"):

    for path in sorted(
        (ROOT / directory).rglob("*.yml")
    ):

        document = yaml.safe_load(
            path.read_text()
        )

        if not isinstance(document, dict):
            continue

        documents[path] = document
        original_documents[path] = deepcopy(document)

        for section, resource_type in [
            ("models", "model"),
            ("snapshots", "snapshot")
        ]:

            for resource in document.get(section, []):

                key = (
                    resource_type,
                    resource["name"]
                )

                if key in resources:
                    raise RuntimeError(
                        f"Duplicate resource: {key}"
                    )

                resources[key] = (path, resource)

        for source in document.get("sources", []):

            for table in source.get("tables", []):

                key = (
                    "source",
                    source["name"],
                    table["name"]
                )

                if key in resources:
                    raise RuntimeError(
                        f"Duplicate source: {key}"
                    )

                resources[key] = (path, table)


# Integrate physical column metadata.

for section in ("nodes", "sources"):

    for uid, node in sorted(
        manifest.get(section, {}).items()
    ):

        resource_type = node.get("resource_type")

        if resource_type not in (
            "model", "snapshot", "source"
        ):
            continue

        if node.get("package_name") != "energygrid":
            continue

        if resource_type == "source":

            key = (
                resource_type,
                node["source_name"],
                node["name"]
            )

        else:

            key = (
                resource_type,
                node["name"]
            )

        if key not in resources:
            raise RuntimeError(
                f"Missing YAML resource: {key}"
            )

        relation = catalog.get(
            section, {}
        ).get(uid)

        if relation is None:
            raise RuntimeError(
                f"Missing catalog relation: {uid}"
            )

        path, resource = resources[key]

        columns = resource.setdefault(
            "columns", []
        )

        existing = {}

        for column in columns:

            normalized = column["name"].lower()

            if normalized in existing:
                raise RuntimeError(
                    f"Duplicate column: {uid}.{normalized}"
                )

            existing[normalized] = column

        stats["resources"] += 1

        for name, metadata in sorted(
            relation["columns"].items(),
            key=lambda item: item[1].get("index", 0)
        ):

            normalized = name.lower()

            if normalized not in definitions:
                raise RuntimeError(
                    f"Missing glossary: {normalized}"
                )

            stats["physical_columns"] += 1

            if normalized not in existing:

                column = {"name": normalized}

                columns.append(column)

                existing[normalized] = column

                stats["new_column_entries"] += 1

            else:

                column = existing[normalized]

            if (column.get("description") or "").strip():

                stats["preserved_descriptions"] += 1

                continue

            description = (
                "{{ doc('col_"
                + normalized
                + "') }}"
            )

            physical_type = metadata.get(
                "type", "UNKNOWN"
            )

            description += (
                f" Physical Snowflake type: "
                f"{physical_type}."
            )

            column["description"] = description

            stats["added_descriptions"] += 1


# Validate the expected project inventory.

assert stats["resources"] == 32, stats

assert stats["physical_columns"] == 813, stats

assert (
    stats["preserved_descriptions"]
    + stats["added_descriptions"]
    == stats["physical_columns"]
), stats


# Validate all YAML before modifying files.

pending = {}

for path, document in documents.items():

    if document == original_documents[path]:
        continue

    rendered = yaml.safe_dump(
        document,
        sort_keys=False,
        allow_unicode=True,
        width=100
    )

    assert yaml.safe_load(rendered) == document

    pending[path] = rendered


# Write validated documentation updates.

for path, rendered in pending.items():

    path.write_text(
        rendered,
        encoding="utf-8"
    )

    print("UPDATED:", path.relative_to(ROOT))


print("\n===== DOCUMENTATION INTEGRATION =====")

for key, value in sorted(stats.items()):
    print(f"{key}: {value}")

print("Updated YAML files:", len(pending))

print("COLUMN DOCUMENTATION INTEGRATION PASSED")
