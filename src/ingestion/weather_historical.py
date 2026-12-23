import io
import csv
import argparse

from datetime import (
    date,
    datetime,
    time,
    timedelta,
    timezone
)

from src.settings import load_config

from src.ingestion.http_client import fetch_bytes

from src.ingestion.audit import run_audited

from src.ingestion.eia_coverage import classify_value

from src.ingestion.raw_storage import publish_raw


class WeatherResponseError(RuntimeError):
    pass


def get_weather_bounds(config):

    window = config["historical_window"]

    start = date.fromisoformat(
        window["start_date_inclusive"]
    )

    end = date.fromisoformat(
        window["end_date_exclusive"]
    )

    if start >= end:

        raise ValueError("Invalid weather window")

    return start, end


def build_weather_query(station, config=None):

    if config is None:

        config = load_config()

    settings = config["weather"]["historical"]

    stations = settings["stations"]

    if station not in stations:

        raise ValueError("Unsupported weather station")

    start, end = get_weather_bounds(config)

    parameters = {
        "network": stations[station]["network"],
        "station": station,
        "data": list(settings["fields"]),
        "year1": start.year,
        "month1": start.month,
        "day1": start.day,
        "year2": end.year,
        "month2": end.month,
        "day2": end.day,
        "tz": "Etc/UTC",
        "format": "onlycomma",
        "latlon": "yes",
        "elev": "no",
        "missing": settings["missing_marker"],
        "trace": settings["trace_marker"],
        "direct": "no",
        "report_type": list(settings["report_types"])
    }

    return settings["endpoint"], parameters


def classify_weather_value(field, value, settings):

    if value == settings["missing_marker"]:

        return "missing"

    if value == settings["trace_marker"]:

        return (
            "trace" if field == "p01i"
            else "invalid"
        )

    return classify_value(value)


def inspect_weather(content, station, config=None):

    if config is None:

        config = load_config()

    settings = config["weather"]["historical"]

    if station not in settings["stations"]:

        raise ValueError("Unsupported weather station")

    start_date, end_date = get_weather_bounds(config)

    start = datetime.combine(
        start_date,
        time.min,
        tzinfo=timezone.utc
    )

    end = datetime.combine(
        end_date,
        time.min,
        tzinfo=timezone.utc
    )

    try:

        text = content.decode("utf-8-sig")

        reader = csv.DictReader(
            io.StringIO(text),
            strict=True
        )

        expected_fields = {
            "station",
            "valid",
            "lat",
            "lon",
            *settings["fields"]
        }

        fields = reader.fieldnames or []

        if (
            set(fields) != expected_fields
            or len(fields) != len(expected_fields)
        ):

            raise WeatherResponseError(
                "Unexpected weather CSV schema"
            )

        records = list(reader)

    except (UnicodeDecodeError, csv.Error):

        raise WeatherResponseError(
            "Invalid weather CSV response"
        ) from None

    if not records:

        raise WeatherResponseError(
            "No weather observations returned"
        )

    timestamps = []

    observed_hours = set()

    seen = {}

    duplicates = 0

    conflicts = 0

    profile = {
        field: {
            "valid": 0,
            "missing": 0,
            "trace": 0,
            "invalid": 0
        }
        for field in settings["fields"]
    }

    for record in records:

        if (
            set(record) != expected_fields
            or any(value is None for value in record.values())
        ):

            raise WeatherResponseError(
                "Malformed weather observation"
            )

        if record["station"] != station:

            raise WeatherResponseError(
                "Unexpected weather station"
            )

        try:

            timestamp = datetime.strptime(
                record["valid"],
                "%Y-%m-%d %H:%M"
            ).replace(tzinfo=timezone.utc)

        except ValueError:

            raise WeatherResponseError(
                "Invalid weather timestamp"
            ) from None

        if not start <= timestamp < end:

            raise WeatherResponseError(
                "Weather observation outside requested window"
            )

        timestamps.append(timestamp)

        if timestamp in seen:

            duplicates += 1

            if record != seen[timestamp]:

                conflicts += 1

        else:

            seen[timestamp] = record

        hour_ending = timestamp.replace(
            minute=0,
            second=0,
            microsecond=0
        ) + timedelta(hours=1)

        observed_hours.add(hour_ending)

        for field in settings["fields"]:

            status = classify_weather_value(
                field,
                record[field],
                settings
            )

            profile[field][status] += 1

    expected_hour_count = (
        (end - start) // timedelta(hours=1)
    )

    missing_hours = (
        expected_hour_count - len(observed_hours)
    )

    return {
        "station": station,
        "region": settings["stations"][station]["region"],
        "record_count": len(records),
        "first_observation": min(timestamps).isoformat(),
        "last_observation": max(timestamps).isoformat(),
        "expected_hours": expected_hour_count,
        "observed_hours": len(observed_hours),
        "missing_hours": missing_hours,
        "duplicate_timestamps": duplicates,
        "conflicting_observations": conflicts,
        "coverage_pct": round(
            len(observed_hours)
            / expected_hour_count * 100,
            6
        ),
        "field_profile": profile
    }


def ingest_station(station, config=None):

    if config is None:

        config = load_config()

    settings = config["weather"]["historical"]

    endpoint, parameters = build_weather_query(
        station,
        config
    )

    content = fetch_bytes(
        endpoint,
        parameters,
        timeout_seconds=settings["timeout_seconds"],
        max_response_bytes=settings["maximum_response_bytes"]
    )

    assessment = inspect_weather(
        content,
        station,
        config
    )

    scope = {
        "source_endpoint": endpoint,
        "parameters": parameters,
        "station": station,
        "region": settings["stations"][station]["region"],
        "mapping_type": settings["stations"][station][
            "mapping_type"
        ]
    }

    publication = publish_raw(
        "iem_weather",
        scope,
        content,
        assessment["record_count"],
        config=config,
        evidence={
            "retrieved_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "weather_assessment": assessment
        }
    )

    return {
        "assessment": assessment,
        "publication_status": publication["status"],
        "publication_path": str(publication["path"]),
        "content_sha256": publication["manifest"][
            "content_sha256"
        ]
    }


def main():

    config = load_config()

    stations = config["weather"]["historical"]["stations"]

    parser = argparse.ArgumentParser(
        description="Historical IEM weather ingestion"
    )

    parser.add_argument(
        "--station",
        choices=["all", *sorted(stations)],
        default="all"
    )

    arguments = parser.parse_args()

    selected = (
        sorted(stations)
        if arguments.station == "all"
        else [arguments.station]
    )

    total = 0

    for station in selected:

        result, audit_path = run_audited(
            "iem_weather",
            {
                "station": station,
                "historical_window": config["historical_window"]
            },
            lambda: ingest_station(
                station,
                config
            ),
            config=config
        )

        print("Ingestion audit report:", audit_path)

        assessment = result["assessment"]

        print("=" * 60)

        for name, value in assessment.items():

            print(name, ":", value)

        print("Publication status:", result["publication_status"])
        print("SHA-256:", result["content_sha256"])
        print("Publication path:", result["publication_path"])

        total += assessment["record_count"]

    print("=" * 60)
    print("Total weather records:", total)
    print("HISTORICAL WEATHER INGESTION: COMPLETED")


if __name__ == "__main__":
    main()
