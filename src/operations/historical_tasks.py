"""Historical extraction and operational artifact registration."""

import json

from pathlib import Path

from src.settings import get_storage_path

from src.ingestion.historical_batch import execute_window

from src.ingestion.raw_storage import (
    verify_publication,
    sha256_file,
)

from src.storage.raw_sync import plan_raw_publications

from src.operations.artifacts import ArtifactCheckpointStore

from src.operations.completion import RunCompletionStore


def validate_extraction(results, config):

    expected_sources = {
        ("eia_region_data", ""),
        ("eia_fuel_data", ""),
    }

    expected_sources.update(
        ("iem_weather", station)
        for station in config["weather"]["historical"]["stations"]
    )

    observed_sources = [
        (
            result["dataset"],
            result.get("station", ""),
        )
        for result in results
    ]

    if (
        set(observed_sources) != expected_sources
        or len(observed_sources) != len(expected_sources)
    ):

        raise RuntimeError(
            "Unexpected historical extraction inventory."
        )

    raw_root = get_storage_path(
        "raw_directory",
        config,
    )

    audit_root = get_storage_path(
        "audit_directory",
        config,
    )

    artifacts = []
    expected_files = set()
    total_records = 0
    coverage = {}

    for result in results:

        dataset = result["dataset"]

        station = result.get("station", "")

        artifact_key = (
            f"{dataset}_{station}"
            if station
            else dataset
        )

        publication = Path(
            result["publication_path"]
        )

        audit_path = Path(
            result["audit_path"]
        )

        if (
            publication.is_symlink()
            or not publication.resolve().is_relative_to(raw_root)
            or audit_path.is_symlink()
            or not audit_path.resolve().is_relative_to(audit_root)
        ):

            raise RuntimeError(
                "Historical artifact escaped its run workspace."
            )

        manifest = verify_publication(
            publication,
        )

        records = result["record_count"]

        if (
            type(records) is not int
            or records <= 0
            or manifest["dataset"] != dataset
            or manifest["record_count"] != records
        ):

            raise RuntimeError(
                "Historical publication reconciliation failed."
            )

        if result["publication_status"] not in {
            "CREATED",
            "REUSED",
        }:

            raise RuntimeError(
                "Unexpected publication status."
            )

        audit = json.loads(
            audit_path.read_text(encoding="utf-8")
        )

        if (
            audit["status"] != "SUCCEEDED"
            or audit["operation"] != dataset
            or audit["scope"]["historical_window"]
            != config["historical_window"]
        ):

            raise RuntimeError(
                "Ingestion audit reconciliation failed."
            )

        if station and audit["scope"].get("station") != station:

            raise RuntimeError(
                "Weather station audit mismatch."
            )

        audit_result = audit["result"]

        if (
            audit_result["record_count"] != records
            or audit_result["content_sha256"]
            != manifest["content_sha256"]
            or Path(audit_result["publication_path"]).resolve()
            != publication.resolve()
        ):

            raise RuntimeError(
                "Ingestion audit metadata mismatch."
            )

        coverage_pct = result["coverage_pct"]

        if not 0 <= coverage_pct <= 100:

            raise RuntimeError(
                "Invalid historical coverage percentage."
            )

        coverage[artifact_key] = coverage_pct

        data_path = publication / manifest["filename"]

        manifest_path = publication / "manifest.json"

        artifacts.extend([
            {
                "artifact_key": f"raw_{artifact_key}",
                "data_layer": "RAW",
                "artifact_type": "RAW_DATA",
                "artifact_uri": data_path.resolve().as_uri(),
                "record_count": records,
                "size_bytes": manifest["byte_count"],
                "sha256_checksum": manifest["content_sha256"],
            },
            {
                "artifact_key": f"manifest_{artifact_key}",
                "data_layer": "RAW",
                "artifact_type": "RAW_MANIFEST",
                "artifact_uri": manifest_path.resolve().as_uri(),
                "size_bytes": manifest_path.stat().st_size,
                "sha256_checksum": sha256_file(manifest_path),
            },
            {
                "artifact_key": f"audit_{artifact_key}",
                "data_layer": "AUDIT",
                "artifact_type": "INGESTION_AUDIT",
                "artifact_uri": audit_path.resolve().as_uri(),
                "size_bytes": audit_path.stat().st_size,
                "sha256_checksum": sha256_file(audit_path),
            },
        ])

        expected_files.update([
            data_path.resolve(),
            manifest_path.resolve(),
        ])

        total_records += records

    plan = plan_raw_publications(config)

    planned_files = {
        entry["path"].resolve()
        for entry in plan["entries"]
    }

    if (
        plan["publication_count"] != len(expected_sources)
        or plan["record_count"] != total_records
        or planned_files != expected_files
    ):

        raise RuntimeError(
            "Historical raw inventory reconciliation failed."
        )

    return {
        "publication_count": len(expected_sources),
        "record_count": total_records,
        "raw_file_count": len(expected_files),
        "artifact_count": len(artifacts),
        "coverage": coverage,
        "artifacts": artifacts,
    }


def extract_and_register(
    db,
    run_id,
    config,
    attempt_number=1,
):

    results = execute_window(
        config,
        page_length=config["eia"]["page_length"],
    )

    summary = validate_extraction(
        results,
        config,
    )

    with db.transaction() as conn:

        artifact_store = ArtifactCheckpointStore(conn)

        completion_store = RunCompletionStore(conn)

        for artifact in summary["artifacts"]:

            artifact_store.register_artifact(
                run_id=run_id,
                **artifact,
            )

        completion_store.record_quality_check(
            run_id=run_id,
            check_key="historical_publication_reconciliation",
            result="PASSED",
            severity="ERROR",
            attempt_number=attempt_number,
            expected_value=True,
            observed_value=True,
            message=(
                "Historical source inventory, manifests "
                "and ingestion audit metadata reconciled."
            ),
        )

    print("===== HISTORICAL EXTRACTION SUMMARY =====")

    print("Publications:", summary["publication_count"])
    print("Records:", summary["record_count"])
    print("Raw files:", summary["raw_file_count"])
    print("Registered artifacts:", summary["artifact_count"])

    for dataset, percentage in summary["coverage"].items():

        print(
            f"Coverage {dataset}: {percentage}%"
        )

    print("HISTORICAL EXTRACTION VALIDATION: PASSED")

    return summary
