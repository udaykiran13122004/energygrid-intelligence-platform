"""Volume and schema drift detection."""

import hashlib
import json

from decimal import Decimal

from src.monitoring.measurements import validate_count
from src.monitoring.rules import require_text


def median_volume(history, minimum_samples=3):

    if type(minimum_samples) is not int or minimum_samples < 1:
        raise ValueError("Invalid minimum sample count.")

    if not isinstance(history, (list, tuple)):
        raise ValueError("History must be a list or tuple.")

    values = sorted(
        Decimal(validate_count(item, "historical volume"))
        for item in history
    )

    if len(values) < minimum_samples:
        return None

    middle = len(values) // 2

    if len(values) % 2:
        return values[middle]

    return (
        values[middle - 1] + values[middle]
    ) / Decimal(2)


def volume_deviation_pct(
    observed,
    history,
    minimum_samples=3,
):

    baseline = median_volume(
        history, minimum_samples
    )

    if observed is None:
        return None

    observed = Decimal(
        validate_count(observed, "observed volume")
    )

    if baseline is None or baseline == 0:
        return None

    return (
        abs(observed - baseline)
        / baseline
        * Decimal(100)
    )


def volume_absolute_difference(
    observed,
    history,
    minimum_samples=3,
):

    baseline = median_volume(
        history, minimum_samples
    )

    if observed is None:
        return None

    observed = Decimal(
        validate_count(observed, "observed volume")
    )

    if baseline is None:
        return None

    return abs(observed - baseline)


def normalize_schema(columns):

    if not isinstance(columns, (list, tuple)):
        raise ValueError("Schema must be a list or tuple.")

    normalized = []
    seen = set()

    for column in columns:

        if (
            not isinstance(column, dict)
            or set(column) != {
                "name", "data_type", "nullable"
            }
        ):
            raise ValueError("Invalid column definition.")

        name = require_text(
            column["name"], "column name"
        )

        data_type = require_text(
            column["data_type"], "data type"
        ).upper()

        data_type = " ".join(data_type.split())

        if type(column["nullable"]) is not bool:
            raise ValueError("Invalid column nullability.")

        if name in seen:
            raise ValueError("Duplicate column name.")

        seen.add(name)

        normalized.append({
            "name": name,
            "data_type": data_type,
            "nullable": column["nullable"],
        })

    return normalized


def schema_signature(columns):

    normalized = normalize_schema(columns)

    payload = json.dumps(
        normalized,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")

    return hashlib.sha256(payload).hexdigest()


def detect_schema_drift(
    expected,
    observed,
    order_sensitive=False,
):

    if type(order_sensitive) is not bool:
        raise ValueError("Invalid column order setting.")

    expected = normalize_schema(expected)

    if not expected:
        raise ValueError("Expected schema cannot be empty.")

    if observed is None:
        return None

    observed = normalize_schema(observed)

    left = {column["name"]: column for column in expected}

    right = {column["name"]: column for column in observed}

    common = sorted(set(left) & set(right))

    missing = sorted(set(left) - set(right))

    unexpected = sorted(set(right) - set(left))

    type_changes = []

    nullability_changes = []

    for name in common:

        if left[name]["data_type"] != right[name]["data_type"]:

            type_changes.append({
                "column": name,
                "expected": left[name]["data_type"],
                "observed": right[name]["data_type"],
            })

        if left[name]["nullable"] != right[name]["nullable"]:

            nullability_changes.append({
                "column": name,
                "expected": left[name]["nullable"],
                "observed": right[name]["nullable"],
            })

    left_order = [
        column["name"]
        for column in expected
        if column["name"] in right
    ]

    right_order = [
        column["name"]
        for column in observed
        if column["name"] in left
    ]

    order_changed = (
        order_sensitive and left_order != right_order
    )

    difference_count = (
        len(missing)
        + len(unexpected)
        + len(type_changes)
        + len(nullability_changes)
        + int(order_changed)
    )

    return {
        "missing_columns": missing,
        "unexpected_columns": unexpected,
        "type_changes": type_changes,
        "nullability_changes": nullability_changes,
        "order_changed": order_changed,
        "difference_count": difference_count,
        "expected_signature": schema_signature(expected),
        "observed_signature": schema_signature(observed),
    }
