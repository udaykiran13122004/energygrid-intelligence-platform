import json

from datetime import datetime

from src.settings import (
    load_config,
    read_eia_api_key
)

from src.ingestion.http_client import fetch_bytes


class EIAResponseError(RuntimeError):
    pass


DATASETS = {
    "region_data": {
        "route": "region_data_route",
        "dimension": "type"
    },
    "fuel_data": {
        "route": "fuel_data_route",
        "dimension": "fueltype"
    }
}


def validate_hour(value):

    if not isinstance(value, str):
        raise ValueError("Invalid EIA timestamp")

    try:

        timestamp = datetime.strptime(
            value,
            "%Y-%m-%dT%H"
        )

    except ValueError:

        raise ValueError(
            "Invalid EIA timestamp"
        ) from None

    if timestamp.strftime("%Y-%m-%dT%H") != value:

        raise ValueError(
            "EIA timestamp must use canonical format"
        )

    return timestamp


def build_query(
    dataset,
    start,
    end,
    *,
    config=None,
    offset=0,
    length=None
):

    if config is None:
        config = load_config()

    if dataset not in DATASETS:
        raise ValueError("Unsupported EIA dataset")

    if validate_hour(start) > validate_hour(end):
        raise ValueError("Invalid EIA date range")

    if type(offset) is not int or offset < 0:
        raise ValueError("Invalid EIA offset")

    settings = config["eia"]

    if length is None:
        length = settings["page_length"]

    if type(length) is not int or not 1 <= length <= 5000:
        raise ValueError("Invalid EIA page length")

    definition = DATASETS[dataset]

    dimension = definition["dimension"]

    route = settings[definition["route"]]

    endpoint = (
        settings["base_url"].rstrip("/")
        + "/"
        + route.strip("/")
        + "/data/"
    )

    parameters = {
        "frequency": settings["frequency"],
        "data[0]": "value",
        "facets[respondent][]": list(
            settings["respondents"]
        ),
        "start": start,
        "end": end,
        "sort[0][column]": "period",
        "sort[0][direction]": "asc",
        "sort[1][column]": "respondent",
        "sort[1][direction]": "asc",
        "sort[2][column]": dimension,
        "sort[2][direction]": "asc",
        "offset": offset,
        "length": length
    }

    if dataset == "region_data":

        parameters["facets[type][]"] = list(
            settings["metric_types"]
        )

    return endpoint, parameters


def reject_json_constant(value):

    raise EIAResponseError(
        "Unsupported JSON numeric constant"
    )


def parse_response(content, offset, length):

    try:

        payload = json.loads(
            content,
            parse_constant=reject_json_constant
        )

    except (
        json.JSONDecodeError,
        UnicodeDecodeError
    ):

        raise EIAResponseError(
            "Invalid EIA JSON response"
        ) from None

    if not isinstance(payload, dict):
        raise EIAResponseError("Invalid EIA payload")

    response = payload.get("response")

    if not isinstance(response, dict):

        raise EIAResponseError(
            "Missing EIA response object"
        )

    total = response.get("total")

    if isinstance(total, str):

        if not total.isascii() or not total.isdecimal():

            raise EIAResponseError(
                "Invalid EIA total"
            )

        try:
            total = int(total)
        except ValueError:
            raise EIAResponseError(
                "Invalid EIA total"
            ) from None

    if type(total) is not int or total < 0:

        raise EIAResponseError(
            "Invalid EIA total"
        )

    records = response.get("data")

    if not isinstance(records, list):

        raise EIAResponseError(
            "Missing EIA records"
        )

    if not all(
        isinstance(record, dict)
        for record in records
    ):

        raise EIAResponseError(
            "Invalid EIA record structure"
        )

    if len(records) > length:

        raise EIAResponseError(
            "EIA response exceeds requested page length"
        )

    if records and offset + len(records) > total:

        raise EIAResponseError(
            "Inconsistent EIA response total"
        )

    return {
        "total": total,
        "records": records,
        "offset": offset,
        "length": length
    }


def fetch_page(
    dataset,
    start,
    end,
    *,
    config=None,
    offset=0,
    length=None
):

    if config is None:
        config = load_config()

    endpoint, parameters = build_query(
        dataset,
        start,
        end,
        config=config,
        offset=offset,
        length=length
    )

    api_key = read_eia_api_key(config)

    request_parameters = {
        **parameters,
        "api_key": api_key
    }

    content = fetch_bytes(
        endpoint,
        request_parameters,
        timeout_seconds=config["eia"]["timeout_seconds"]
    )

    result = parse_response(
        content,
        parameters["offset"],
        parameters["length"]
    )

    serialized = json.dumps(
        result,
        ensure_ascii=False
    )

    if api_key in serialized:

        raise EIAResponseError(
            "Credential detected in source records"
        )

    return result
