import argparse

from datetime import datetime, timezone

from src.settings import (
    load_config,
    read_eia_api_key,
    get_eia_historical_bounds
)

from src.ingestion.eia_client import build_query

from src.ingestion.audit import run_audited

from src.ingestion.eia_pagination import fetch_all_pages

from src.ingestion.eia_coverage import assess_coverage

from src.ingestion.raw_storage import (
    canonical_json,
    publish_raw
)


def ingest_dataset(
    dataset,
    *,
    config=None,
    page_length=None
):

    if config is None:

        config = load_config()

    start, end = get_eia_historical_bounds(config)

    endpoint, parameters = build_query(
        dataset,
        start,
        end,
        config=config,
        length=page_length
    )

    api_key = read_eia_api_key(config)

    scope_parameters = {
        name: (
            sorted(value)
            if isinstance(value, list)
            else value
        )
        for name, value in parameters.items()
        if name not in {"offset", "length"}
    }

    scope = {
        "source_endpoint": endpoint,
        "parameters": scope_parameters
    }

    result = fetch_all_pages(
        dataset,
        start,
        end,
        config=config,
        page_length=page_length
    )

    retrieved_at = datetime.now(
        timezone.utc
    ).isoformat()

    coverage = assess_coverage(
        result,
        config
    )

    content = canonical_json(
        result["records"]
    )

    evidence = {
        "retrieved_at_utc": retrieved_at,
        "source_total": result["total"],
        "page_count": result["page_count"],
        "pages": result["pages"],
        "coverage": coverage
    }

    publication = publish_raw(
        f"eia_{dataset}",
        scope,
        content,
        result["record_count"],
        config=config,
        evidence=evidence,
        forbidden_values=(api_key,)
    )

    return {
        "dataset": dataset,
        "start": start,
        "end": end,
        "record_count": result["record_count"],
        "page_count": result["page_count"],
        "coverage": coverage,
        "publication_status": publication["status"],
        "publication_path": str(publication["path"]),
        "content_sha256": publication["manifest"][
            "content_sha256"
        ]
    }


def main():

    parser = argparse.ArgumentParser(
        description="Historical EIA data ingestion"
    )

    parser.add_argument(
        "--dataset",
        choices=[
            "region_data",
            "fuel_data",
            "all"
        ],
        default="all"
    )

    parser.add_argument(
        "--page-length",
        type=int,
        default=None
    )

    arguments = parser.parse_args()

    datasets = (
        ["region_data", "fuel_data"]
        if arguments.dataset == "all"
        else [arguments.dataset]
    )

    total_records = 0

    for dataset in datasets:

        config = load_config()

        result, audit_path = run_audited(
            f"eia_{dataset}",
            {
                "historical_window": config["historical_window"],
                "requested_page_length": arguments.page_length
            },
            lambda: ingest_dataset(
                dataset,
                config=config,
                page_length=arguments.page_length
            ),
            config=config
        )

        print("Ingestion audit report:", audit_path)

        coverage = result["coverage"]

        print("=" * 70)
        print("Dataset:", result["dataset"])
        print("Start:", result["start"])
        print("End:", result["end"])
        print("Records:", result["record_count"])
        print("API pages:", result["page_count"])
        print("Coverage status:", coverage["coverage_status"])
        print("Coverage percentage:", coverage["coverage_pct"])
        print("Missing observations:", coverage["missing_observations"])
        print("Value classification:", coverage["value_classification"])
        print("Publication status:", result["publication_status"])
        print("SHA-256:", result["content_sha256"])
        print("Publication path:", result["publication_path"])

        total_records += result["record_count"]

    print("=" * 70)
    print("Total processed records:", total_records)
    print("HISTORICAL EIA INGESTION: COMPLETED")


if __name__ == "__main__":
    main()
