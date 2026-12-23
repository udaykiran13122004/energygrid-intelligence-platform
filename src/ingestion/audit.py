import os
import time
import uuid
import tempfile

from pathlib import Path
from datetime import datetime, timezone

from src.settings import get_storage_path

from src.ingestion.raw_storage import (
    canonical_json,
    ensure_child_directory
)


class IngestionAuditError(RuntimeError):
    pass


OPERATIONS = {
    "eia_region_data",
    "eia_fuel_data",
    "iem_weather"
}


def utc_now():

    return datetime.now(
        timezone.utc
    ).isoformat()


def write_audit_report(report, config=None):

    root = get_storage_path(
        "audit_directory",
        config
    )

    directory = ensure_child_directory(
        root,
        "ingestion"
    )

    run_id = str(
        uuid.UUID(report["run_id"])
    )

    destination = (
        directory / f"run-{run_id}.json"
    )

    if destination.exists() or destination.is_symlink():

        raise IngestionAuditError(
            "Audit run identifier already exists"
        )

    temporary = None

    try:

        with tempfile.NamedTemporaryFile(
            prefix=".ingestion-",
            suffix=".tmp",
            dir=directory,
            delete=False
        ) as file:

            temporary = Path(file.name)

            file.write(
                canonical_json(report)
            )

            file.flush()

            os.fsync(file.fileno())

        os.rename(temporary, destination)

        return destination

    finally:

        if temporary is not None and temporary.exists():

            temporary.unlink()


def summarize_result(operation, result):

    summary = {
        "publication_status": result["publication_status"],
        "publication_path": result["publication_path"],
        "content_sha256": result["content_sha256"]
    }

    if operation == "iem_weather":

        assessment = result["assessment"]

        summary.update({
            "station": assessment["station"],
            "region": assessment["region"],
            "record_count": assessment["record_count"],
            "coverage_pct": assessment["coverage_pct"],
            "missing_hours": assessment["missing_hours"],
            "duplicate_timestamps": assessment[
                "duplicate_timestamps"
            ]
        })

    else:

        coverage = result["coverage"]

        summary.update({
            "record_count": result["record_count"],
            "page_count": result["page_count"],
            "coverage_status": coverage["coverage_status"],
            "coverage_pct": coverage["coverage_pct"],
            "missing_observations": coverage[
                "missing_observations"
            ]
        })

    return summary


def run_audited(
    operation,
    scope,
    execute,
    *,
    config=None
):

    if operation not in OPERATIONS:

        raise ValueError("Unsupported ingestion operation")

    run_id = str(uuid.uuid4())

    started = utc_now()

    clock = time.monotonic()

    report = {
        "schema_version": 1,
        "run_id": run_id,
        "operation": operation,
        "scope": scope,
        "started_at_utc": started
    }

    try:

        result = execute()

        report["result"] = summarize_result(
            operation,
            result
        )

        report["status"] = "SUCCEEDED"

        report["error_type"] = None

    except Exception as error:

        report["status"] = "FAILED"

        report["result"] = None

        report["error_type"] = type(error).__name__

        report["finished_at_utc"] = utc_now()

        report["duration_seconds"] = round(
            time.monotonic() - clock,
            6
        )

        path = write_audit_report(
            report,
            config
        )

        print("Failure audit report:", path)

        raise

    report["finished_at_utc"] = utc_now()

    report["duration_seconds"] = round(
        time.monotonic() - clock,
        6
    )

    path = write_audit_report(
        report,
        config
    )

    return result, path
