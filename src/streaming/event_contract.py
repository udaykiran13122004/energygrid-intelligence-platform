import hashlib
import json
import re

from datetime import datetime, timedelta, timezone

from src.settings import load_config


SCHEMA_VERSION = 1

INGESTION_MODES = {
    "historical_replay",
    "incremental_poll"
}

REGION_FIELDS = {
    "period",
    "respondent",
    "respondent-name",
    "type",
    "type-name",
    "value",
    "value-units"
}

FUEL_FIELDS = {
    "period",
    "respondent",
    "respondent-name",
    "fueltype",
    "type-name",
    "value",
    "value-units"
}

WEATHER_FIELDS = {
    "station",
    "valid",
    "lat",
    "lon",
    "tmpf",
    "dwpf",
    "relh",
    "sknt",
    "drct",
    "p01i"
}


def encode_json(value):

    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False
    ).encode("utf-8")


def deterministic_hash(value):

    return hashlib.sha256(
        encode_json(value)
    ).hexdigest()


def parse_source_timestamp(value, pattern):

    if not isinstance(value, str):

        raise ValueError("Invalid source timestamp")

    timestamp = datetime.strptime(value, pattern)

    if timestamp.strftime(pattern) != value:

        raise ValueError("Noncanonical source timestamp")

    return timestamp.replace(
        tzinfo=timezone.utc
    ).isoformat().replace("+00:00", "Z")


def observation_identity(dataset, record, config):

    if not isinstance(record, dict):

        raise ValueError("Invalid source record")

    if dataset in {"eia_region_data", "eia_fuel_data"}:

        fields = (
            REGION_FIELDS
            if dataset == "eia_region_data"
            else FUEL_FIELDS
        )

        if set(record) != fields:

            raise ValueError("Invalid energy record schema")

        for field in fields - {"value"}:

            if not isinstance(record[field], str):

                raise ValueError("Invalid energy field type")

        value = record["value"]

        if (
            value is not None
            and type(value) not in {str, int, float}
        ):

            raise ValueError("Invalid energy value type")

        region = record["respondent"]

        if region not in config["eia"]["respondents"]:

            raise ValueError("Unknown energy region")

        if record["value-units"] != "megawatthours":

            raise ValueError("Unexpected energy units")

        if dataset == "eia_region_data":

            dimension = record["type"]

            if dimension not in config["eia"]["metric_types"]:

                raise ValueError("Unknown energy metric")

        else:

            dimension = record["fueltype"]

            if not re.fullmatch(r"[A-Z0-9]+", dimension):

                raise ValueError("Invalid fuel identifier")

        event_time = parse_source_timestamp(
            record["period"],
            "%Y-%m-%dT%H"
        )

        partition_key = f"{region}|{dimension}"

    elif dataset == "iem_weather":

        if set(record) != WEATHER_FIELDS:

            raise ValueError("Invalid weather record schema")

        if any(
            not isinstance(value, str)
            for value in record.values()
        ):

            raise ValueError("Invalid weather field type")

        station = record["station"]

        stations = config["weather"]["historical"]["stations"]

        if station not in stations:

            raise ValueError("Unknown weather station")

        event_time = parse_source_timestamp(
            record["valid"],
            "%Y-%m-%d %H:%M"
        )

        partition_key = station

    else:

        raise ValueError("Unknown streaming dataset")

    return {
        "dataset": dataset,
        "partition_key": partition_key,
        "event_time_utc": event_time
    }


def validate_source(source):

    expected = {
        "scope_sha256",
        "revision_sha256",
        "publication_created_at_utc"
    }

    if not isinstance(source, dict) or set(source) != expected:

        raise ValueError("Invalid event source lineage")

    for field in [
        "scope_sha256",
        "revision_sha256"
    ]:

        value = source[field]

        if (
            not isinstance(value, str)
            or not re.fullmatch(r"[0-9a-f]{64}", value)
        ):

            raise ValueError("Invalid source hash")

    timestamp = source["publication_created_at_utc"]

    if not isinstance(timestamp, str):

        raise ValueError("Invalid publication timestamp")

    parsed = datetime.fromisoformat(timestamp)

    if parsed.utcoffset() != timedelta(0):

        raise ValueError("Publication timestamp must be UTC")

    return {
        "scope_sha256": source["scope_sha256"],
        "revision_sha256": source["revision_sha256"],
        "publication_created_at_utc": parsed.isoformat().replace(
            "+00:00", "Z"
        )
    }


def build_event(
    dataset,
    record,
    source,
    *,
    mode="historical_replay",
    config=None
):

    if config is None:
        config = load_config()

    if mode not in INGESTION_MODES:

        raise ValueError("Invalid ingestion mode")

    identity = observation_identity(
        dataset, record, config
    )

    source = validate_source(source)

    observation_id = deterministic_hash(identity)

    event_id = deterministic_hash({
        "schema_version": SCHEMA_VERSION,
        "observation_id": observation_id,
        "payload": record
    })

    return {
        "schema_version": SCHEMA_VERSION,
        "observation_id": observation_id,
        "event_id": event_id,
        "dataset": dataset,
        "partition_key": identity["partition_key"],
        "event_time_utc": identity["event_time_utc"],
        "ingestion_mode": mode,
        "source": source,
        "payload": dict(record)
    }


def validate_event(event, config=None):

    if not isinstance(event, dict):

        raise ValueError("Invalid event envelope")

    expected_fields = {
        "schema_version",
        "observation_id",
        "event_id",
        "dataset",
        "partition_key",
        "event_time_utc",
        "ingestion_mode",
        "source",
        "payload"
    }

    if set(event) != expected_fields:

        raise ValueError("Unexpected event envelope fields")

    expected = build_event(
        event["dataset"],
        event["payload"],
        event["source"],
        mode=event["ingestion_mode"],
        config=config
    )

    if encode_json(expected) != encode_json(event):

        raise ValueError("Event identity or metadata mismatch")

    return event
