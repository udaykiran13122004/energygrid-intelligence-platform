import hashlib
import json
import os
import uuid

from datetime import datetime, timezone

from src.settings import get_storage_path

from src.ingestion.audit import run_audited

from src.ingestion.eia_historical import ingest_dataset

from src.streaming.incremental_poll import get_poll_config

from src.streaming.raw_events import iter_raw_events


def persist_incremental_poll():

    config = get_poll_config()

    settings = config["incremental"]["eia"]

    run_id = uuid.uuid4().hex

    results = []

    for dataset in ("region_data", "fuel_data"):

        result, audit_path = run_audited(
            f"eia_{dataset}",
            {
                "ingestion_mode": "incremental_poll",
                "poll_run_id": run_id,
                "historical_window": config["historical_window"]
            },
            lambda: ingest_dataset(
                dataset,
                config=config,
                page_length=settings["page_length"]
            ),
            config=config
        )

        results.append({
            **result,
            "ingestion_audit": str(audit_path)
        })

    paths = [
        result["publication_path"]
        for result in results
    ]

    events = list(iter_raw_events(
        config,
        publication_paths=paths,
        mode="incremental_poll"
    ))

    ids = {
        event["event_id"]
        for event in events
    }

    expected = sum(
        result["record_count"]
        for result in results
    )

    if len(events) != expected or len(ids) != expected:

        raise ValueError(
            "Incremental event inventory mismatch"
        )

    blocked = any(
        result["coverage"]["value_classification"]["invalid"]
        or result["coverage"]["missing_regions"]
        for result in results
    )

    report = {
        "run_id": run_id,
        "ingestion_mode": "incremental_poll",
        "observation_window": config["historical_window"],
        "completed_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "record_count": len(events),
        "unique_event_ids": len(ids),
        "event_id_sha256": hashlib.sha256(
            "\n".join(sorted(ids)).encode("utf-8")
        ).hexdigest(),
        "publications": results,
        "status": "BLOCKED" if blocked else "READY"
    }

    directory = (
        get_storage_path("audit_directory", config)
        / "incremental_poll"
    )

    directory.mkdir(parents=True, exist_ok=True)

    path = directory / f"poll-{run_id}.json"

    with path.open("x", encoding="utf-8") as file:

        json.dump(report, file, indent=4)

        file.write("\n")

        file.flush()

        os.fsync(file.fileno())

    if blocked:

        raise ValueError(
            "Incremental publication failed quality gate"
        )

    for result in results:

        print(
            result["dataset"],
            "| Records:", result["record_count"],
            "| Publication:", result["publication_status"],
            "| Coverage:", result["coverage"]["coverage_pct"]
        )

    print("Incremental events:", len(events))

    print("Poll audit:", path)

    print("INCREMENTAL RAW PERSISTENCE: PASSED")

    return report


if __name__ == "__main__":

    persist_incremental_poll()
