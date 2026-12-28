"""Configurable numeric data quality rules."""

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from operator import eq, ge, gt, le, lt


OPERATORS = {
    "eq": eq,
    "ge": ge,
    "gt": gt,
    "le": le,
    "lt": lt,
}

CATEGORIES = {
    "FRESHNESS",
    "COMPLETENESS",
    "VOLUME",
    "SCHEMA_DRIFT",
    "PIPELINE_SLA",
    "DBT_TEST",
    "RECONCILIATION",
}

SEVERITIES = {"WARNING", "ERROR", "CRITICAL"}


def require_text(value, field):

    if (
        not isinstance(value, str)
        or not value.strip()
        or value != value.strip()
    ):
        raise ValueError(f"Invalid {field}.")

    return value


def numeric_value(value):

    if isinstance(value, bool):
        raise ValueError("Boolean measurements are invalid.")

    if not isinstance(value, (int, float, str, Decimal)):
        raise ValueError("Invalid numeric measurement.")

    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError("Invalid numeric measurement.") from exc

    if not number.is_finite():
        raise ValueError("Non-finite measurement.")

    if (
        len(number.as_tuple().digits) > 100
        or abs(number.as_tuple().exponent) > 100
    ):
        raise ValueError("Measurement exceeds numeric limits.")

    return number


def numeric_text(number):

    if number == 0:
        return "0"

    value = format(number, "f")

    if "." in value:
        value = value.rstrip("0").rstrip(".")

    return value


def normalize_settings(settings):

    if not isinstance(settings, dict):
        raise ValueError("Rule settings must be an object.")

    required = {
        "metric_key",
        "operator",
        "threshold",
        "unit",
    }

    if set(settings) != required:
        raise ValueError("Invalid numeric rule settings.")

    operator = require_text(
        settings["operator"], "operator"
    )

    if operator not in OPERATORS:
        raise ValueError("Unsupported comparison operator.")

    return {
        "metric_key": require_text(
            settings["metric_key"], "metric_key"
        ),
        "operator": operator,
        "threshold": numeric_text(
            numeric_value(settings["threshold"])
        ),
        "unit": require_text(settings["unit"], "unit"),
    }


@dataclass(frozen=True)
class Evaluation:

    result: str
    expected: dict
    observed: dict | None
    message: str


def evaluate_numeric(settings, observed, unit):

    expected = normalize_settings(settings)

    if observed is None:

        return Evaluation(
            "UNKNOWN",
            expected,
            None,
            "Required measurement is unavailable.",
        )

    if unit != expected["unit"]:

        return Evaluation(
            "ERROR",
            expected,
            None,
            "Measurement unit is incompatible.",
        )

    try:
        value = numeric_value(observed)
    except ValueError:
        return Evaluation(
            "ERROR",
            expected,
            None,
            "Measurement is not a valid finite number.",
        )

    threshold = numeric_value(expected["threshold"])

    passed = OPERATORS[expected["operator"]](
        value, threshold
    )

    return Evaluation(
        "PASSED" if passed else "FAILED",
        expected,
        {
            "value": numeric_text(value),
            "unit": unit,
        },
        (
            "Quality threshold satisfied."
            if passed
            else "Quality threshold violated."
        ),
    )
