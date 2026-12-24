import csv
import io
import json

from pathlib import Path

from src.settings import load_config

from src.storage.raw_sync import (
    plan_raw_publications,
    read_bounded
)

from src.storage.blob_transfer import sha256_bytes

from src.streaming.event_contract import (
    build_event,
    validate_event
)


def read_planned_entry(entry):

    content = read_bounded(entry["path"])

    if (
        len(content) != entry["byte_count"]
        or sha256_bytes(content) != entry["sha256"]
    ):

        raise ValueError("Raw publication changed after planning")

    return content


def iter_raw_events(
    config=None,
    *,
    publication_paths=None,
    mode="historical_replay"
):

    if config is None:

        config = load_config()

    plan = plan_raw_publications(config)

    entries = plan["entries"]

    if publication_paths is not None:

        selected = {
            Path(path).resolve()
            for path in publication_paths
        }

        available = {
            entry["path"].parent.resolve()
            for entry in entries
        }

        if not selected or not selected <= available:

            raise ValueError(
                "Unknown or empty raw publication selection"
            )

        entries = [
            entry for entry in entries
            if entry["path"].parent.resolve() in selected
        ]

    for index in range(0, len(entries), 2):

        data_entry = entries[index]

        manifest_entry = entries[index + 1]

        content = read_planned_entry(data_entry)

        manifest = json.loads(
            read_planned_entry(manifest_entry)
        )

        dataset = manifest["dataset"]

        source = {
            "scope_sha256": manifest["scope_sha256"],
            "revision_sha256": manifest["content_sha256"],
            "publication_created_at_utc": manifest["created_at_utc"]
        }

        if dataset == "iem_weather":

            records = list(
                csv.DictReader(
                    io.StringIO(
                        content.decode("utf-8-sig")
                    )
                )
            )

        else:

            records = json.loads(content)

        if not isinstance(records, list):

            raise ValueError("Invalid publication record collection")

        if len(records) != manifest["record_count"]:

            raise ValueError("Publication record count mismatch")

        for record in records:

            event = build_event(
                dataset,
                record,
                source,
                mode=mode,
                config=config
            )

            yield validate_event(
                event,
                config=config
            )
