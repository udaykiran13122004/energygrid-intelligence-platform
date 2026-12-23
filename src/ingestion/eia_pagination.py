from src.settings import load_config

from src.ingestion.eia_client import (
    DATASETS,
    build_query,
    fetch_page,
    validate_hour
)


class EIAPaginationError(RuntimeError):
    pass


def get_record_key(
    record,
    dataset,
    start,
    end,
    config
):

    dimension = DATASETS[dataset]["dimension"]

    expected_fields = {
        "period",
        "respondent",
        "respondent-name",
        dimension,
        "type-name",
        "value",
        "value-units"
    }

    if not isinstance(record, dict) or set(record) != expected_fields:

        raise EIAPaginationError(
            "Unexpected EIA record schema"
        )

    period = record["period"]

    region = record["respondent"]

    code = record[dimension]

    try:

        validate_hour(period)

    except ValueError:

        raise EIAPaginationError(
            "Invalid observation timestamp"
        ) from None

    if not start <= period <= end:

        raise EIAPaginationError(
            "Observation outside requested window"
        )

    if region not in config["eia"]["respondents"]:

        raise EIAPaginationError(
            "Unexpected balancing authority"
        )

    if not isinstance(code, str) or not code.strip():

        raise EIAPaginationError(
            "Invalid observation dimension"
        )

    if dataset == "region_data":

        if code not in config["eia"]["metric_types"]:

            raise EIAPaginationError(
                "Unexpected metric type"
            )

    if record["value-units"] != config["eia"]["units"]["source"]:

        raise EIAPaginationError(
            "Unexpected measurement unit"
        )

    return period, region, code


def fetch_all_pages(
    dataset,
    start,
    end,
    *,
    config=None,
    page_length=None,
    max_records=100_000,
    max_pages=1000
):

    if config is None:

        config = load_config()

    if type(max_records) is not int or max_records <= 0:

        raise ValueError("Invalid maximum records")

    if type(max_pages) is not int or max_pages <= 0:

        raise ValueError("Invalid maximum pages")

    _, parameters = build_query(
        dataset,
        start,
        end,
        config=config,
        length=page_length
    )

    page_length = parameters["length"]

    expected_total = None

    records = []

    pages = []

    seen = set()

    last_key = None

    offset = 0

    while True:

        if len(pages) >= max_pages:

            raise EIAPaginationError(
                "Maximum page count exceeded"
            )

        page = fetch_page(
            dataset,
            start,
            end,
            config=config,
            offset=offset,
            length=page_length
        )

        total = page["total"]

        batch = page["records"]

        if expected_total is None:

            expected_total = total

            if expected_total == 0:

                raise EIAPaginationError(
                    "No historical observations returned"
                )

            if expected_total > max_records:

                raise EIAPaginationError(
                    "Source total exceeds ingestion limit"
                )

        elif total != expected_total:

            raise EIAPaginationError(
                "Source total changed during pagination"
            )

        expected_count = min(
            page_length,
            expected_total - offset
        )

        if len(batch) != expected_count:

            raise EIAPaginationError(
                "Incomplete or unexpected API page"
            )

        for record in batch:

            key = get_record_key(
                record,
                dataset,
                start,
                end,
                config
            )

            if key in seen:

                raise EIAPaginationError(
                    "Duplicate logical observation"
                )

            if last_key is not None and key <= last_key:

                raise EIAPaginationError(
                    "Unexpected source record ordering"
                )

            seen.add(key)

            last_key = key

            records.append(record)

        pages.append({
            "offset": offset,
            "requested_length": page_length,
            "record_count": len(batch)
        })

        offset += len(batch)

        if offset == expected_total:

            break

    if len(records) != expected_total:

        raise EIAPaginationError(
            "Final record count mismatch"
        )

    if len(seen) != len(records):

        raise EIAPaginationError(
            "Final uniqueness validation failed"
        )

    return {
        "dataset": dataset,
        "start": start,
        "end": end,
        "total": expected_total,
        "record_count": len(records),
        "page_count": len(pages),
        "pages": pages,
        "records": records
    }
