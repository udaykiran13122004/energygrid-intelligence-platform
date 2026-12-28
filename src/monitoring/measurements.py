"""Data freshness and completeness measurements."""

from datetime import datetime, timezone
from decimal import Decimal


def utc_datetime(value, field):

    if (
        not isinstance(value, datetime)
        or value.utcoffset() is None
    ):
        raise ValueError(f"{field} requires a timezone-aware datetime.")

    return value.astimezone(timezone.utc)


def freshness_lag_seconds(
    latest_observation,
    reference_time,
):

    reference_time = utc_datetime(
        reference_time, "reference_time"
    )

    if latest_observation is None:
        return None

    latest_observation = utc_datetime(
        latest_observation, "latest_observation"
    )

    delta = reference_time - latest_observation

    if delta.days < 0:
        raise ValueError(
            "Latest observation exceeds its reference time."
        )

    return (
        Decimal(delta.days * 86400 + delta.seconds)
        + Decimal(delta.microseconds) / Decimal(1000000)
    )


def validate_count(value, field):

    if type(value) is not int or value < 0:
        raise ValueError(f"Invalid {field}.")

    return value


def record_count_difference(expected, observed):

    expected = validate_count(
        expected, "expected record count"
    )

    if observed is None:
        return None

    observed = validate_count(
        observed, "observed record count"
    )

    return abs(expected - observed)


def record_count_ratio_pct(expected, observed):

    expected = validate_count(
        expected, "expected record count"
    )

    if observed is None:
        return None

    observed = validate_count(
        observed, "observed record count"
    )

    if expected == 0:
        return None

    return (
        Decimal(observed)
        / Decimal(expected)
        * Decimal(100)
    )
