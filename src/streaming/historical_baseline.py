import json

from src.settings import load_config, get_storage_path

from src.storage.raw_sync import plan_raw_publications

from src.streaming.raw_events import iter_raw_events


def iter_baseline_events(config=None):

    if config is None:

        config = load_config()

    path = (
        get_storage_path("audit_directory", config)
        / "kafka_replay"
        / "historical-baseline.json"
    )

    baseline = json.loads(path.read_text())

    plan = plan_raw_publications(config)

    current = {
        entry["name"]: entry
        for entry in plan["entries"]
    }

    selected = set()

    for name, expected_hash in baseline["files"].items():

        if (
            name not in current
            or current[name]["sha256"] != expected_hash
        ):

            raise ValueError(
                "Historical baseline file integrity mismatch"
            )

        selected.add(
            current[name]["path"].parent
        )

    yield from iter_raw_events(
        config,
        publication_paths=selected,
        mode="historical_replay"
    )


def freeze_historical_baseline(config=None):

    import hashlib
    import os

    if config is None:
        config = load_config()

    directory = (
        get_storage_path("audit_directory", config)
        / "kafka_replay"
    )

    journals = list(
        directory.glob("historical-replay-*.jsonl")
    )

    if len(journals) != 1:
        raise ValueError("Historical replay audit unavailable")

    journal = [
        json.loads(line)
        for line in journals[0].read_text().splitlines()
    ]

    first = journal[0]
    last = journal[-1]

    if (
        first["status"] != "STARTED"
        or last["status"] != "COMPLETED"
        or first["run_id"] != last["run_id"]
    ):
        raise ValueError("Historical replay not completed")

    path = directory / "historical-baseline.json"

    if path.exists():

        baseline = json.loads(path.read_text())

        events = list(iter_baseline_events(config))

        files = baseline["files"]

        status = "REUSED"

    else:

        plan = plan_raw_publications(config)

        files = {
            entry["name"]: entry["sha256"]
            for entry in plan["entries"]
        }

        events = list(iter_raw_events(config))

        current = plan_raw_publications(config)

        if files != {
            entry["name"]: entry["sha256"]
            for entry in current["entries"]
        }:
            raise ValueError("Raw inventory changed during freeze")

        status = "CREATED"

    ids = {event["event_id"] for event in events}

    digest = hashlib.sha256(
        "\n".join(sorted(ids)).encode("utf-8")
    ).hexdigest()

    if (
        len(events) != len(ids)
        or len(events) != last["acknowledged_records"]
        or len(events) != first["plan"]["event_count"]
        or digest != first["plan"]["event_id_sha256"]
    ):
        raise ValueError("Historical replay inventory mismatch")

    expected = {
        "replay_run_id": last["run_id"],
        "record_count": len(events),
        "event_id_sha256": digest,
        "files": files
    }

    if status == "REUSED":

        if baseline != expected:
            raise ValueError("Frozen baseline metadata mismatch")

    else:

        with path.open("x", encoding="utf-8") as file:

            json.dump(expected, file, indent=4)

            file.write("\n")
            file.flush()
            os.fsync(file.fileno())

    return expected, status


if __name__ == "__main__":

    baseline, status = freeze_historical_baseline()

    print("Baseline status:", status)
    print("Historical records:", baseline["record_count"])
    print("Verified raw files:", len(baseline["files"]))
    print("HISTORICAL BASELINE FREEZE: PASSED")
