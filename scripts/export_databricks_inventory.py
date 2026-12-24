import hashlib

from collections import Counter, defaultdict

from src.settings import (
    load_config,
    get_storage_path,
    read_eia_api_key
)

from src.streaming.historical_baseline import (
    iter_baseline_events
)

from src.streaming.incremental_publish import (
    load_poll_events
)

from src.streaming.publication_ledger import (
    connect_ledger
)

from src.streaming.event_contract import (
    encode_json
)


POLL_ID = "95632942950447038a06ac60d83be503"

EXPECTED_COUNTS = {
    "eia_region_data": 6336,
    "eia_fuel_data": 11970,
    "iem_weather": 1780
}


def sha256(content):

    return hashlib.sha256(content).hexdigest()


def require(condition, message):

    if not condition:

        raise ValueError(message)


def load_inventory(config):

    historical = list(
        iter_baseline_events(config)
    )

    incremental = list(
        load_poll_events(POLL_ID, config)
    )

    require(
        len(historical) == 18886,
        "Historical inventory mismatch"
    )

    require(
        len(incremental) == 1200,
        "Incremental inventory mismatch"
    )

    events = historical + incremental

    require(
        len({event["event_id"] for event in events})
        == len(events),
        "Duplicate event identity"
    )

    require(
        Counter(event["dataset"] for event in events)
        == EXPECTED_COUNTS,
        "Dataset count mismatch"
    )

    return events


def load_delivery_ledger(config):

    connection = connect_ledger(config)

    try:

        rows = connection.execute("""
            SELECT
                event_id,
                observation_id,
                dataset,
                ingestion_mode,
                content_sha256,
                topic,
                partition_id,
                kafka_offset,
                state
            FROM publication_ledger
        """).fetchall()

    finally:

        connection.close()

    ledger = {}

    positions = set()

    for row in rows:

        (
            event_id,
            observation_id,
            dataset,
            ingestion_mode,
            content_hash,
            topic,
            partition,
            offset,
            state
        ) = row

        require(
            state == "ACKNOWLEDGED",
            "Unacknowledged publication detected"
        )

        require(
            event_id not in ledger,
            "Duplicate ledger event"
        )

        require(
            isinstance(partition, int)
            and partition >= 0
            and isinstance(offset, int)
            and offset >= 0,
            "Invalid Kafka delivery position"
        )

        position = (topic, partition, offset)

        require(
            position not in positions,
            "Duplicate Kafka delivery position"
        )

        positions.add(position)

        ledger[event_id] = {
            "observation_id": observation_id,
            "dataset": dataset,
            "ingestion_mode": ingestion_mode,
            "content_sha256": content_hash,
            "topic": topic,
            "partition": partition,
            "offset": offset
        }

    return ledger


def write_once(path, content):

    if path.exists():

        require(
            path.read_bytes() == content,
            "Existing export content mismatch"
        )

        return "REUSED"

    with path.open("xb") as file:

        file.write(content)

    require(
        path.read_bytes() == content,
        "Export file integrity mismatch"
    )

    return "CREATED"


def main():

    config = load_config()

    events = load_inventory(config)

    ledger = load_delivery_ledger(config)

    require(
        set(ledger) == {
            event["event_id"]
            for event in events
        },
        "Source-to-ledger inventory mismatch"
    )

    events.sort(
        key=lambda event: (
            event["dataset"],
            ledger[event["event_id"]]["topic"],
            ledger[event["event_id"]]["partition"],
            ledger[event["event_id"]]["offset"]
        )
    )

    buffers = defaultdict(bytearray)

    for event in events:

        event_id = event["event_id"]

        receipt = ledger[event_id]

        event_content = encode_json(event)

        require(
            sha256(event_content)
            == receipt["content_sha256"],
            "Event content checksum mismatch"
        )

        for field in [
            "dataset",
            "observation_id",
            "ingestion_mode"
        ]:

            require(
                event[field] == receipt[field],
                "Event metadata mismatch"
            )

        exported = {
            "event_id": event_id,
            **receipt,
            "event_json": event_content.decode("utf-8")
        }

        buffers[event["dataset"]].extend(
            encode_json(exported) + b"\n"
        )

    contents = {
        f"{dataset}.jsonl": bytes(buffer)
        for dataset, buffer in buffers.items()
    }

    credential = read_eia_api_key(
        config
    ).encode("utf-8")

    files = {}

    for dataset, count in sorted(
        EXPECTED_COUNTS.items()
    ):

        filename = f"{dataset}.jsonl"

        content = contents[filename]

        require(
            credential not in content,
            "Credential detected in export"
        )

        require(
            len(content.splitlines()) == count,
            "Export line count mismatch"
        )

        files[filename] = {
            "dataset": dataset,
            "record_count": count,
            "byte_count": len(content),
            "sha256": sha256(content)
        }

    inventory_hash = sha256(
        "\n".join(sorted(ledger)).encode("utf-8")
    )

    manifest = {
        "schema_version": 1,
        "source": "reconciled_local_inventory",
        "incremental_poll_id": POLL_ID,
        "historical_records": 18886,
        "incremental_records": 1200,
        "record_count": len(events),
        "unique_event_ids": len(ledger),
        "event_id_sha256": inventory_hash,
        "files": files
    }

    export_id = sha256(
        encode_json(manifest)
    )

    manifest["export_id"] = export_id

    manifest_content = (
        encode_json(manifest) + b"\n"
    )

    require(
        credential not in manifest_content,
        "Credential detected in manifest"
    )

    directory = (
        get_storage_path(
            "temporary_directory", config
        )
        / "databricks_transfer"
        / f"export={export_id}"
    )

    directory.mkdir(
        parents=True,
        exist_ok=True
    )

    for filename, content in sorted(
        contents.items()
    ):

        status = write_once(
            directory / filename,
            content
        )

        print(
            filename,
            "| Records:",
            files[filename]["record_count"],
            "| Bytes:",
            len(content),
            "| Status:",
            status
        )

    status = write_once(
        directory / "manifest.json",
        manifest_content
    )

    print("Manifest status:", status)

    print("Export ID:", export_id)

    print("Total records:", len(events))

    print("Total files:", len(files) + 1)

    print("Credential exclusion: VERIFIED")

    print("Export directory:", directory)

    print("DATABRICKS INVENTORY EXPORT: PASSED")


if __name__ == "__main__":

    main()
