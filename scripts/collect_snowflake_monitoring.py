"""Collect and preserve a Snowflake monitoring snapshot."""

import argparse
import hashlib
import json

from pathlib import Path
from uuid import UUID

from src.monitoring.snowflake import (
    DATASETS,
    collect_snapshot,
)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--connection", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--window-start", required=True)
    parser.add_argument("--window-end", required=True)
    parser.add_argument("--output", required=True)

    args = parser.parse_args()

    run_id = str(UUID(args.run_id))

    output = Path(args.output).expanduser()

    if output.exists():
        raise RuntimeError("Snapshot output already exists.")

    payload = collect_snapshot(
        args.connection,
        run_id,
        args.window_start,
        args.window_end,
    )

    if payload["RUN_ID"] != run_id:
        raise RuntimeError("Unexpected snapshot run identity.")

    if (
        payload["WINDOW_START"] != args.window_start
        or payload["WINDOW_END"] != args.window_end
    ):
        raise RuntimeError("Unexpected snapshot window.")

    rows = payload["CORE"]

    if (
        len(rows) != len(DATASETS)
        or {row["DATASET"] for row in rows} != set(DATASETS)
    ):
        raise RuntimeError("Unexpected core dataset inventory.")

    content = json.dumps(
        payload,
        sort_keys=True,
        indent=2,
        allow_nan=False,
    ).encode("utf-8")

    output.parent.mkdir(parents=True, exist_ok=True)

    with output.open("xb") as stream:
        stream.write(content)

    print("===== LIVE SNOWFLAKE MONITORING =====")
    print("Run ID:", run_id)
    print("Collected at:", payload["COLLECTED_AT"])
    print("Run audit records:", len(payload["RUN_AUDIT"]))
    print("Dataset audit records:", len(payload["DATASET_AUDIT"]))
    print("Schema columns:", len(payload["SCHEMA"]))

    total = 0

    for row in sorted(rows, key=lambda item: item["DATASET"]):

        print("\nDataset:", row["DATASET"])

        for key, value in row.items():

            if key != "DATASET":
                print(f"  {key}: {value}")

        total += row["RECORD_COUNT"]

    print("\nTotal core records:", total)
    print("Snapshot SHA256:", hashlib.sha256(content).hexdigest())
    print("Snapshot path:", output)
    print("COLLECTION STATUS: PASSED")


if __name__ == "__main__":
    main()
