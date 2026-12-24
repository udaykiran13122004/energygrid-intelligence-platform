"""Immutable publication of validated EIA-930 bulk inventories."""

import csv
import hashlib
import json
import shutil
import tempfile

from pathlib import Path

from src.ingestion.eia_bulk import (
    profile_balance_csv,
    parse_hour_ending,
    sha256_file
)


SOURCE_BASE_URL = (
    "https://www.eia.gov/electricity/gridmonitor/"
    "sixMonthFiles/"
)


def canonical_json(value):

    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True
    ).encode("utf-8")


def build_inventory(paths, expected_checksums):

    paths = sorted(
        (Path(path) for path in paths),
        key=lambda path: path.name
    )

    filenames = [path.name for path in paths]

    if (
        len(filenames) != len(set(filenames))
        or set(filenames) != set(expected_checksums)
        or not paths
    ):
        raise ValueError("Unexpected source file inventory")

    profiles = []
    global_keys = set()

    for path in paths:

        profile = profile_balance_csv(path)

        if profile["sha256"] != expected_checksums[path.name]:
            raise ValueError(
                f"Source checksum mismatch: {path.name}"
            )

        profile["source_url"] = SOURCE_BASE_URL + path.name

        with path.open(
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as source:

            for row in csv.DictReader(source):

                key = (
                    row["Balancing Authority"].strip(),
                    parse_hour_ending(
                        row["UTC Time at End of Hour"]
                    )
                )

                if key in global_keys:
                    raise ValueError(
                        f"Cross-file duplicate key: {key}"
                    )

                global_keys.add(key)

        profiles.append(profile)

    source_rows = sum(
        item["source_rows"]
        for item in profiles
    )

    if source_rows != len(global_keys):
        raise ValueError("Global source reconciliation failed")

    return {
        "contract_version": 1,
        "source": "eia930_balance_bulk",
        "source_units": "MW",
        "measurement_variant": "original_unlabelled",
        "source_file_count": len(profiles),
        "source_rows": source_rows,
        "unique_source_keys": len(global_keys),
        "duplicate_source_keys": 0,
        "balancing_authorities": len({
            authority
            for authority, timestamp in global_keys
        }),
        "region_observations": sum(
            item["region_observations"]
            for item in profiles
        ),
        "fuel_observations": sum(
            item["fuel_observations"]
            for item in profiles
        ),
        "total_observations": sum(
            item["total_observations"]
            for item in profiles
        ),
        "total_bytes": sum(
            item["size_bytes"]
            for item in profiles
        ),
        "files": profiles
    }


def verify_publication(directory, inventory, manifest_bytes):

    directory = Path(directory)

    expected_names = {
        item["filename"]
        for item in inventory["files"]
    } | {"manifest.json"}

    actual_names = {
        path.name for path in directory.iterdir()
    }

    if actual_names != expected_names:
        raise ValueError("Published file inventory mismatch")

    for item in inventory["files"]:

        path = directory / item["filename"]

        if path.stat().st_size != item["size_bytes"]:
            raise ValueError(
                f"Published file size mismatch: {path.name}"
            )

        if sha256_file(path) != item["sha256"]:
            raise ValueError(
                f"Published checksum mismatch: {path.name}"
            )

    if (
        directory / "manifest.json"
    ).read_bytes() != manifest_bytes:

        raise ValueError("Published manifest mismatch")


def publish_inventory(paths, inventory, destination_root):

    source_paths = {
        Path(path).name: Path(path)
        for path in paths
    }

    export_id = hashlib.sha256(
        canonical_json(inventory)
    ).hexdigest()

    manifest = {
        "export_id": export_id,
        "inventory": inventory
    }

    manifest_bytes = canonical_json(manifest)

    destination_root = Path(destination_root)

    destination_root.mkdir(
        parents=True,
        exist_ok=True
    )

    destination = (
        destination_root / f"export={export_id}"
    )

    if destination.exists():

        verify_publication(
            destination,
            inventory,
            manifest_bytes
        )

        return destination, export_id, "REUSED"

    staging = Path(
        tempfile.mkdtemp(
            prefix=".staging-",
            dir=destination_root
        )
    )

    try:

        for item in inventory["files"]:

            filename = item["filename"]

            shutil.copyfile(
                source_paths[filename],
                staging / filename
            )

        (staging / "manifest.json").write_bytes(
            manifest_bytes
        )

        verify_publication(
            staging,
            inventory,
            manifest_bytes
        )

        if destination.exists():
            raise FileExistsError(destination)

        staging.rename(destination)

        return destination, export_id, "CREATED"

    finally:

        if staging.exists():
            shutil.rmtree(staging)
