import json

from datetime import datetime, timedelta, timezone

from src.settings import (
    load_config,
    get_eia_historical_bounds
)

from src.ingestion.historical_batch import config_for_window

from src.ingestion.eia_pagination import fetch_all_pages

from src.ingestion.eia_coverage import assess_coverage


def get_poll_config(config=None, now=None):

    if config is None:

        config = load_config()

    if now is None:

        now = datetime.now(timezone.utc)

    if now.tzinfo is None:

        raise ValueError("Polling time must be timezone-aware")

    settings = config["incremental"]["eia"]

    lag = settings["availability_lag_days"]

    lookback = settings["lookback_days"]

    if type(lag) is not int or not 2 <= lag <= 30:

        raise ValueError("Invalid availability lag")

    if type(lookback) is not int or not 1 <= lookback <= 7:

        raise ValueError("Invalid incremental lookback")

    today = now.astimezone(timezone.utc).date()

    end = today - timedelta(days=lag - 1)

    start = end - timedelta(days=lookback)

    return config_for_window(
        config,
        start.isoformat(),
        end.isoformat()
    )


def probe_sources():

    config = get_poll_config()

    start, end = get_eia_historical_bounds(config)

    settings = config["incremental"]["eia"]

    report = {
        "observation_window": config["historical_window"],
        "hour_ending_start": start,
        "hour_ending_end": end,
        "datasets": []
    }

    for dataset in ("region_data", "fuel_data"):

        result = fetch_all_pages(
            dataset,
            start,
            end,
            config=config,
            page_length=settings["page_length"],
            max_records=10000,
            max_pages=10
        )

        coverage = assess_coverage(
            result, config
        )

        timestamps = [
            record["period"]
            for record in result["records"]
        ]

        report["datasets"].append({
            "dataset": dataset,
            "record_count": result["record_count"],
            "first_observation": min(timestamps),
            "latest_observation": max(timestamps),
            "coverage_status": coverage["coverage_status"],
            "coverage_pct": coverage["coverage_pct"],
            "missing_observations": coverage["missing_observations"],
            "missing_regions": coverage["missing_regions"],
            "value_classification": coverage["value_classification"]
        })

    return report


if __name__ == "__main__":

    print(json.dumps(
        probe_sources(),
        indent=4
    ))

    print("INCREMENTAL SOURCE AVAILABILITY PROBE: COMPLETED")
