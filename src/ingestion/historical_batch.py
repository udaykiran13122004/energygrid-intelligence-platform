import argparse

from copy import deepcopy
from datetime import date, timedelta

from src.settings import (
    load_config,
    validate_config,
    get_eia_historical_bounds
)

from src.ingestion.audit import run_audited

from src.ingestion.eia_historical import ingest_dataset

from src.ingestion.weather_historical import ingest_station


def parse_date(value):

    if not isinstance(value, str):

        raise ValueError("Invalid historical date")

    try:

        parsed = date.fromisoformat(value)

    except ValueError:

        raise ValueError(
            "Invalid historical date"
        ) from None

    if parsed.isoformat() != value:

        raise ValueError(
            "Expected YYYY-MM-DD date format"
        )

    return parsed


def plan_windows(start, end, window_days=31):

    first = parse_date(start)

    last = parse_date(end)

    if first >= last:

        raise ValueError("Invalid historical range")

    if (last - first).days > 366:

        raise ValueError(
            "Historical batch exceeds 366-day limit"
        )

    if (
        type(window_days) is not int
        or not 1 <= window_days <= 31
    ):

        raise ValueError("Invalid extraction window size")

    windows = []

    current = first

    while current < last:

        boundary = min(
            current + timedelta(days=window_days),
            last
        )

        windows.append((
            current.isoformat(),
            boundary.isoformat()
        ))

        current = boundary

    return windows


def config_for_window(config, start, end):

    if parse_date(start) >= parse_date(end):

        raise ValueError("Invalid historical window")

    isolated = deepcopy(config)

    isolated["historical_window"] = {
        "start_date_inclusive": start,
        "end_date_exclusive": end
    }

    return validate_config(isolated)


def execute_window(config, page_length=5000):

    window = config["historical_window"]

    results = []

    for dataset in ["region_data", "fuel_data"]:

        result, audit_path = run_audited(
            f"eia_{dataset}",
            {
                "historical_window": window,
                "requested_page_length": page_length
            },
            lambda: ingest_dataset(
                dataset,
                config=config,
                page_length=page_length
            ),
            config=config
        )

        results.append({
            "dataset": f"eia_{dataset}",
            "record_count": result["record_count"],
            "publication_status": result["publication_status"],
            "publication_path": result["publication_path"],
            "coverage_pct": result["coverage"]["coverage_pct"],
            "audit_path": str(audit_path)
        })

    stations = config["weather"]["historical"]["stations"]

    for station in sorted(stations):

        result, audit_path = run_audited(
            "iem_weather",
            {
                "station": station,
                "historical_window": window
            },
            lambda: ingest_station(
                station,
                config
            ),
            config=config
        )

        assessment = result["assessment"]

        results.append({
            "dataset": "iem_weather",
            "station": station,
            "record_count": assessment["record_count"],
            "publication_status": result["publication_status"],
            "publication_path": result["publication_path"],
            "coverage_pct": assessment["coverage_pct"],
            "audit_path": str(audit_path)
        })

    return results


def main():

    parser = argparse.ArgumentParser(
        description="Bounded historical batch ingestion"
    )

    parser.add_argument(
        "--start-date",
        required=True
    )

    parser.add_argument(
        "--end-date",
        required=True,
        help="Exclusive calendar end date"
    )

    parser.add_argument(
        "--window-days",
        type=int,
        default=31
    )

    parser.add_argument(
        "--page-length",
        type=int,
        default=5000
    )

    parser.add_argument(
        "--dry-run",
        action="store_true"
    )

    args = parser.parse_args()

    if not 1 <= args.page_length <= 5000:

        parser.error("Invalid API page length")

    config = load_config()

    windows = plan_windows(
        args.start_date,
        args.end_date,
        args.window_days
    )

    print("Planned historical windows:", len(windows))

    total = 0

    for index, (start, end) in enumerate(
        windows,
        start=1
    ):

        window_config = config_for_window(
            config,
            start,
            end
        )

        eia_start, eia_end = (
            get_eia_historical_bounds(window_config)
        )

        print("=" * 70)
        print("Window:", index)
        print("Calendar start:", start)
        print("Calendar end exclusive:", end)
        print("EIA start:", eia_start)
        print("EIA end inclusive:", eia_end)

        if args.dry_run:

            continue

        results = execute_window(
            window_config,
            args.page_length
        )

        for result in results:

            print("-" * 50)

            for name, value in result.items():

                print(name, ":", value)

            total += result["record_count"]

    print("=" * 70)

    if args.dry_run:

        print("HISTORICAL BATCH PLAN: VERIFIED")

    else:

        print("Total processed records:", total)
        print("HISTORICAL BATCH EXECUTION: COMPLETED")


if __name__ == "__main__":
    main()
