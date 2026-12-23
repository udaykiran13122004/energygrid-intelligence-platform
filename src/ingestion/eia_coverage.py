from datetime import timedelta
from collections import defaultdict
from decimal import Decimal, InvalidOperation

from src.settings import load_config

from src.ingestion.eia_client import validate_hour

from src.ingestion.eia_pagination import get_record_key


def expected_hours(start, end):

    first = validate_hour(start)

    last = validate_hour(end)

    if first > last:

        raise ValueError("Invalid coverage window")

    count = (
        (last - first) // timedelta(hours=1)
    ) + 1

    if count > 100_000:

        raise ValueError("Coverage window exceeds limit")

    return {
        (first + timedelta(hours=index)).strftime(
            "%Y-%m-%dT%H"
        )
        for index in range(count)
    }


def classify_value(value):

    if value is None:

        return "missing"

    if isinstance(value, str) and not value.strip():

        return "missing"

    try:

        number = Decimal(str(value))

    except (InvalidOperation, ValueError):

        return "invalid"

    if not number.is_finite():

        return "invalid"

    return "valid"


def assess_coverage(result, config=None):

    if config is None:

        config = load_config()

    dataset = result["dataset"]

    start = result["start"]

    end = result["end"]

    records = result["records"]

    if result["record_count"] != len(records):

        raise ValueError("Coverage record count mismatch")

    calendar = expected_hours(start, end)

    observed = defaultdict(set)

    seen = set()

    values = {
        "valid": 0,
        "missing": 0,
        "invalid": 0
    }

    for record in records:

        key = get_record_key(
            record,
            dataset,
            start,
            end,
            config
        )

        if key in seen:

            raise ValueError(
                "Duplicate observation in coverage assessment"
            )

        seen.add(key)

        period, region, code = key

        observed[(region, code)].add(period)

        classification = classify_value(record["value"])

        values[classification] += 1

    configured_regions = set(
        config["eia"]["respondents"]
    )

    actual_regions = {
        region for region, _ in observed
    }

    missing_regions = sorted(
        configured_regions - actual_regions
    )

    if dataset == "region_data":

        groups = {
            (region, metric)
            for region in configured_regions
            for metric in config["eia"]["metric_types"]
        }

        coverage_basis = "configured_region_metric_groups"

    else:

        groups = set(observed)

        coverage_basis = "observed_region_fuel_groups"

    summaries = []

    missing_count = 0

    expected_count = len(calendar) * len(groups)

    for region, code in sorted(groups):

        actual = observed.get(
            (region, code), set()
        )

        missing = calendar - actual

        missing_count += len(missing)

        summaries.append({
            "region": region,
            "code": code,
            "expected_hours": len(calendar),
            "observed_hours": len(actual),
            "missing_hours": len(missing)
        })

    coverage_pct = (
        round(
            len(records) / expected_count * 100,
            6
        )
        if expected_count
        else None
    )

    complete = (
        bool(groups)
        and not missing_regions
        and missing_count == 0
    )

    return {
        "dataset": dataset,
        "coverage_basis": coverage_basis,
        "coverage_status": (
            "COMPLETE" if complete else "INCOMPLETE"
        ),
        "expected_hours": len(calendar),
        "group_count": len(groups),
        "expected_records": expected_count,
        "actual_records": len(records),
        "missing_observations": missing_count,
        "missing_regions": missing_regions,
        "coverage_pct": coverage_pct,
        "value_classification": values,
        "groups": summaries
    }
