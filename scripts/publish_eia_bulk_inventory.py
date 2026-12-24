"""Publish the reconciled 2024-2025 EIA bulk inventory."""

import os

from pathlib import Path

from src.ingestion.eia_bulk_inventory import (
    build_inventory,
    publish_inventory
)


EXPECTED_CHECKSUMS = {
    "EIA930_BALANCE_2024_Jan_Jun.csv":
        "26768c495c3ba987e29d79df2e40d4e741f9dbcff086f53c12ff774465756a10",

    "EIA930_BALANCE_2024_Jul_Dec.csv":
        "a602a8e577cfdd2fa3083413eaa4dd8ba7f0d2b26a2986f8f6d22917465ea49f",

    "EIA930_BALANCE_2025_Jan_Jun.csv":
        "fac4bb991dfa1dab3b4b35300ccab54ac99be13a40ce91954db8ddafb2816242",

    "EIA930_BALANCE_2025_Jul_Dec.csv":
        "1146158b972439db7c7f4cc7d0491e07644ddbf244d03b8ecb44cb2c833d10f1"
}


def main():

    data_root = Path(
        os.environ["ENERGYGRID_DATA_ROOT"]
    )

    probe_root = (
        data_root / "tmp" / "milestone7_bulk_probe"
    )

    paths = [
        probe_root / filename
        for filename in EXPECTED_CHECKSUMS
    ]

    inventory = build_inventory(
        paths,
        EXPECTED_CHECKSUMS
    )

    expected = {
        "source_rows": 1067976,
        "unique_source_keys": 1067976,
        "balancing_authorities": 62,
        "region_observations": 3987544,
        "fuel_observations": 5228322,
        "total_observations": 9215866,
        "total_bytes": 185492880
    }

    for key, value in expected.items():

        if inventory[key] != value:
            raise ValueError(
                f"Inventory mismatch: {key}"
            )

    destination, export_id, status = publish_inventory(
        paths,
        inventory,
        data_root / "bulk_inventory"
    )

    for item in inventory["files"]:

        print(
            item["filename"],
            "| Measurements:",
            item["total_observations"],
            "| SHA-256: VERIFIED"
        )

    print("=" * 60)

    print("Export ID:", export_id)
    print("Publication directory:", destination)
    print("Publication status:", status)
    print("Data files:", inventory["source_file_count"])
    print("Total observations:", inventory["total_observations"])
    print("GLOBAL BULK INVENTORY PUBLICATION: PASSED")


if __name__ == "__main__":
    main()
