"""EIA-930 historical bulk source validation."""

import csv
import hashlib
import re

from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path


REGION_COLUMNS = {
    "DF": "Demand Forecast (MW)",
    "D": "Demand (MW)",
    "NG": "Net Generation (MW)",
    "TI": "Total Interchange (MW)",
}

FUEL_COLUMNS = {
    "COL": "Net Generation (MW) from Coal",
    "NG": "Net Generation (MW) from Natural Gas",
    "NUC": "Net Generation (MW) from Nuclear",
    "OIL": "Net Generation (MW) from All Petroleum Products",
    "WAT": "Net Generation (MW) from Hydropower and Pumped Storage",
    "SUN": "Net Generation (MW) from Solar",
    "WND": "Net Generation (MW) from Wind",
    "OTH": "Net Generation (MW) from Other Fuel Sources",
    "UNKNOWN": "Net Generation (MW) from Unknown Fuel Sources",
}

FUEL_COLUMNS_V2 = {
    "COL": "Net Generation (MW) from Coal",
    "NG": "Net Generation (MW) from Natural Gas",
    "NUC": "Net Generation (MW) from Nuclear",
    "OIL": "Net Generation (MW) from All Petroleum Products",
    "WAT_EXCL_PUMP": "Net Generation (MW) from Hydropower Excluding Pumped Storage",
    "PUMPED_STORAGE": "Net Generation (MW) from Pumped Storage",
    "SUN_WITHOUT_BAT": "Net Generation (MW) from Solar without Integrated Battery Storage",
    "SUN_WITH_BAT": "Net Generation (MW) from Solar with Integrated Battery Storage",
    "WND_WITHOUT_BAT": "Net Generation (MW) from Wind without Integrated Battery Storage",
    "WND_WITH_BAT": "Net Generation (MW) from Wind with Integrated Battery Storage",
    "BAT": "Net Generation (MW) from Battery Storage",
    "OTHER_STORAGE": "Net Generation (MW) from Other Energy Storage",
    "UNKNOWN_STORAGE": "Net Generation (MW) from Unknown Energy Storage",
    "GEO": "Net Generation (MW) from Geothermal",
    "OTH": "Net Generation (MW) from Other Fuel Sources",
    "UNKNOWN": "Net Generation (MW) from Unknown Fuel Sources",
}


KEY_COLUMNS = (
    "Balancing Authority",
    "UTC Time at End of Hour",
)

NUMERIC_PATTERN = re.compile(
    r"[+-]?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)"
    r"(?:\.[0-9]+)?"
)


def resolve_balance_schema(header):

    if len(header) != len(set(header)):
        raise ValueError("Duplicate CSV column names")

    required = set([
        *KEY_COLUMNS,
        *REGION_COLUMNS.values()
    ])

    missing = required - set(header)

    if missing:
        raise ValueError(
            f"Required columns missing: {sorted(missing)}"
        )

    source_fuel_columns = {
        column
        for column in header
        if column.startswith("Net Generation (MW) from ")
        and not column.endswith(
            ("(Imputed)", "(Adjusted)")
        )
    }

    supported_schemas = {
        "legacy_combined_fuels": FUEL_COLUMNS,
        "expanded_storage_fuels": FUEL_COLUMNS_V2
    }

    for version, mapping in supported_schemas.items():

        if source_fuel_columns == set(mapping.values()):
            return version, mapping

    raise ValueError(
        "Unsupported or ambiguous EIA bulk fuel schema: "
        f"{sorted(source_fuel_columns)}"
    )


def sha256_file(path):

    digest = hashlib.sha256()

    with Path(path).open("rb") as source:

        for chunk in iter(
            lambda: source.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def parse_hour_ending(value):

    timestamp = datetime.strptime(
        value.strip(),
        "%m/%d/%Y %I:%M:%S %p"
    ).replace(tzinfo=timezone.utc)

    if timestamp.minute or timestamp.second:
        raise ValueError("Timestamp is not hour-aligned")

    return timestamp


def parse_measurement(value):

    value = value.strip()

    if not value:
        return None

    if not NUMERIC_PATTERN.fullmatch(value):
        raise ValueError(
            f"Invalid numeric measurement: {value!r}"
        )

    return Decimal(value.replace(",", ""))


def profile_balance_csv(path):

    path = Path(path)

    seen_keys = set()
    authorities = set()
    counts = Counter()

    total_rows = 0
    earliest = None
    latest = None

    with path.open(
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as source:

        reader = csv.DictReader(source)

        header = reader.fieldnames or []

        schema_version, fuel_columns = (
            resolve_balance_schema(header)
        )

        columns = [
            *REGION_COLUMNS.values(),
            *fuel_columns.values()
        ]

        for row in reader:

            if None in row or any(
                value is None
                for value in row.values()
            ):
                raise ValueError(
                    f"Malformed CSV row at line {reader.line_num}"
                )

            authority = row[KEY_COLUMNS[0]].strip()

            if not authority:
                raise ValueError("Missing balancing authority")

            timestamp = parse_hour_ending(
                row[KEY_COLUMNS[1]]
            )

            key = (authority, timestamp)

            if key in seen_keys:
                raise ValueError(
                    f"Duplicate source key: {key}"
                )

            seen_keys.add(key)
            authorities.add(authority)

            total_rows += 1

            earliest = (
                timestamp if earliest is None
                else min(earliest, timestamp)
            )

            latest = (
                timestamp if latest is None
                else max(latest, timestamp)
            )

            for column in columns:

                value = parse_measurement(row[column])

                if value is not None:
                    counts[column] += 1

    if not total_rows:
        raise ValueError("Source file contains no records")

    region_records = sum(
        counts[column]
        for column in REGION_COLUMNS.values()
    )

    fuel_records = sum(
        counts[column]
        for column in fuel_columns.values()
    )

    return {
        "schema_version": schema_version,
        "fuel_category_count": len(fuel_columns),
        "filename": path.name,
        "size_bytes": path.stat().st_size,
        "sha256": sha256_file(path),
        "source_rows": total_rows,
        "unique_source_keys": len(seen_keys),
        "balancing_authorities": len(authorities),
        "first_hour_utc": earliest.isoformat(),
        "last_hour_utc": latest.isoformat(),
        "region_observations": region_records,
        "fuel_observations": fuel_records,
        "total_observations": region_records + fuel_records,
        "measurement_counts": {
            column: counts[column]
            for column in columns
        },
        "status": "PASSED"
    }
