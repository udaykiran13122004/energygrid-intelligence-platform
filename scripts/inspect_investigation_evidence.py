"""Inspect bounded investigation evidence without model calls."""

import argparse
import json

from src.investigation.tools import (
    read_incident,
    read_operations,
)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--incident-id", required=True)

    args = parser.parse_args()

    monitoring = read_incident(args.incident_id)

    operations = read_operations(monitoring[0])

    evidence = monitoring + operations

    keys = [item.evidence_key for item in evidence]

    if len(keys) != len(set(keys)):
        raise RuntimeError("Duplicate investigation evidence identity.")

    print("===== INVESTIGATION EVIDENCE =====")

    for item in evidence:

        print(
            json.dumps(
                item.model_context(),
                indent=2,
            )
        )

    print("\n===== EVIDENCE SUMMARY =====")
    print("Monitoring evidence:", len(monitoring))
    print("Operational evidence:", len(operations))
    print("Total evidence items:", len(evidence))
    print("Unique evidence identifiers:", len(set(keys)))
    print("Model requests:", 0)
    print("FINAL STATUS: PASSED")


if __name__ == "__main__":
    main()
