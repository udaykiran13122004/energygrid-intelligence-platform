"""Enforce EnergyGrid statement, branch and combined coverage."""

import argparse
import json
import sys
from pathlib import Path

THRESHOLDS = {
    "unit": (55, 47, 53),
    "full": (64, 59, 63),
    "dashboard": (80, 65, 77),
}


def read_count(totals: dict, key: str) -> int:
    value = totals.get(key)

    if type(value) is not int or value < 0:
        raise ValueError(f"Invalid coverage count: {key}")

    return value


def calculate_metrics(report: dict) -> tuple[float, float, float]:
    if report["meta"].get("branch_coverage") is not True:
        raise ValueError("Branch coverage is required")

    totals = report["totals"]

    statements = read_count(totals, "num_statements")
    covered_lines = read_count(totals, "covered_lines")
    branches = read_count(totals, "num_branches")
    covered_branches = read_count(totals, "covered_branches")

    if statements == 0 or branches == 0:
        raise ValueError("Coverage denominators must be positive")

    if covered_lines > statements or covered_branches > branches:
        raise ValueError("Covered counts exceed total counts")

    if not report["files"]:
        raise ValueError("Coverage report contains no measured files")

    statement = covered_lines / statements * 100
    branch = covered_branches / branches * 100
    combined = (covered_lines + covered_branches) / (statements + branches) * 100

    return statement, branch, combined


def evaluate_coverage(report: dict, mode: str) -> bool:
    metrics = calculate_metrics(report)
    thresholds = THRESHOLDS[mode]

    passed = True

    for label, actual, minimum in zip(
        ("Statement", "Branch", "Combined"),
        metrics,
        thresholds,
        strict=True,
    ):
        success = actual >= minimum
        status = "PASS" if success else "FAIL"

        print(f"{label:10s}: {actual:6.2f}% | minimum: {minimum:5.2f}% | {status}")

        passed = passed and success

    return passed


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Enforce EnergyGrid coverage thresholds"
    )

    parser.add_argument(
        "--mode",
        choices=tuple(THRESHOLDS),
        required=True,
    )

    parser.add_argument(
        "--report",
        type=Path,
        required=True,
    )

    args = parser.parse_args()

    try:
        report = json.loads(args.report.read_text(encoding="utf-8"))

        passed = evaluate_coverage(report, args.mode)

    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        print(
            f"COVERAGE GATE: INVALID REPORT ({type(error).__name__})",
            file=sys.stderr,
        )
        return 1

    print("COVERAGE GATE: PASSED" if passed else "COVERAGE GATE: FAILED")

    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
