"""Run-isolated historical blob synchronization."""

from hashlib import sha256
from urllib.parse import quote

from src.storage.raw_sync import (
    plan_raw_publications,
    run_raw_sync,
)

from src.operations.artifacts import ArtifactCheckpointStore

from src.operations.completion import RunCompletionStore


def inventory_signature(plan):

    return {
        (
            entry["path"].resolve().as_uri(),
            entry["sha256"],
            entry["byte_count"],
        )
        for entry in plan["entries"]
    }


def reconcile_registered_inventory(plan, registered):

    expected = inventory_signature(plan)

    observed = {
        (
            row["artifact_uri"],
            row["sha256_checksum"],
            row["size_bytes"],
        )
        for row in registered
    }

    if (
        expected != observed
        or len(registered) != len(plan["entries"])
        or len(expected) != len(plan["entries"])
    ):

        raise RuntimeError(
            "Local and registered artifact inventories differ."
        )

    data_records = sum(
        row["record_count"]
        for row in registered
        if row["artifact_type"] == "RAW_DATA"
    )

    if data_records != plan["record_count"]:

        raise RuntimeError(
            "Registered historical record count mismatch."
        )

    return True


def load_registered_inventory(db, run_id, config):

    plan = plan_raw_publications(config)

    with db.transaction() as conn:

        registered = conn.execute(
            """
            SELECT
                artifact_uri,
                artifact_type,
                sha256_checksum,
                size_bytes,
                record_count
            FROM ops.artifacts
            WHERE run_id = %s
              AND data_layer = 'RAW'
              AND artifact_type IN (
                  'RAW_DATA',
                  'RAW_MANIFEST'
              )
            """,
            (run_id,),
        ).fetchall()

    reconcile_registered_inventory(
        plan,
        registered,
    )

    expected_publications = (
        2 + len(
            config["weather"]["historical"]["stations"]
        )
    )

    if (
        plan["publication_count"] != expected_publications
        or len(plan["entries"]) != expected_publications * 2
    ):

        raise RuntimeError(
            "Unexpected historical storage inventory."
        )

    return plan, registered


def validate_storage_summary(plan, result, verify_only):

    expected = {
        "mode": (
            "VERIFY_ONLY"
            if verify_only
            else "SYNC"
        ),
        "publication_count": plan["publication_count"],
        "record_count": plan["record_count"],
        "blob_count": len(plan["entries"]),
        "verified": len(plan["entries"]),
        "byte_count": sum(
            entry["byte_count"]
            for entry in plan["entries"]
        ),
    }

    observed = {
        key: result.get(key)
        for key in expected
    }

    if observed != expected:

        raise RuntimeError(
            "Historical blob reconciliation failed."
        )

    if not verify_only:

        if (
            result["created"] + result["reused"]
            != expected["blob_count"]
        ):

            raise RuntimeError(
                "Blob upload disposition mismatch."
            )

    return expected, observed


def execute_storage(
    db,
    run_id,
    config,
    attempt_number,
    verify_only,
):

    plan, registered = load_registered_inventory(
        db,
        run_id,
        config,
    )

    result = run_raw_sync(
        config=config,
        verify_only=verify_only,
    )

    expected, observed = validate_storage_summary(
        plan,
        result,
        verify_only,
    )

    final_plan, _ = load_registered_inventory(
        db,
        run_id,
        config,
    )

    if (
        inventory_signature(plan)
        != inventory_signature(final_plan)
    ):

        raise RuntimeError(
            "Local inventory changed during storage execution."
        )

    check_key = (
        "historical_blob_reconciliation"
        if verify_only
        else "historical_blob_upload_integrity"
    )

    with db.transaction() as conn:

        completion_store = RunCompletionStore(conn)

        if verify_only:

            artifact_store = ArtifactCheckpointStore(conn)

            settings = config["blob_storage"]

            registered_by_uri = {
                row["artifact_uri"]: row
                for row in registered
            }

            for entry in plan["entries"]:

                local_uri = (
                    entry["path"].resolve().as_uri()
                )

                original = registered_by_uri[local_uri]

                name = entry["name"]

                identifier = sha256(
                    name.encode("utf-8")
                ).hexdigest()

                blob_uri = (
                    settings["endpoint"].rstrip("/")
                    + "/"
                    + settings["raw_container"]
                    + "/"
                    + quote(name, safe="/")
                )

                artifact_store.register_artifact(
                    run_id=run_id,
                    artifact_key=f"blob_{identifier}",
                    data_layer="RAW",
                    artifact_type=(
                        "BLOB_DATA"
                        if original["artifact_type"] == "RAW_DATA"
                        else "BLOB_MANIFEST"
                    ),
                    artifact_uri=blob_uri,
                    record_count=original["record_count"],
                    size_bytes=entry["byte_count"],
                    sha256_checksum=entry["sha256"],
                )

        completion_store.record_quality_check(
            run_id=run_id,
            check_key=check_key,
            result="PASSED",
            severity="ERROR",
            attempt_number=attempt_number,
            expected_value=expected,
            observed_value=observed,
            message=(
                "Registered local artifacts reconciled "
                "against verified remote blob inventory."
            ),
        )

    print("===== HISTORICAL STORAGE SUMMARY =====")

    print("Container:", config["blob_storage"]["raw_container"])

    for key, value in observed.items():

        print(f"{key}: {value}")

    print(
        "Created blobs:",
        result["created"],
    )

    print(
        "Reused blobs:",
        result["reused"],
    )

    print("HISTORICAL STORAGE VALIDATION: PASSED")

    return result


def synchronize_historical(
    db,
    run_id,
    config,
    attempt_number=1,
):

    return execute_storage(
        db,
        run_id,
        config,
        attempt_number,
        verify_only=False,
    )


def verify_historical_storage(
    db,
    run_id,
    config,
    attempt_number=1,
):

    return execute_storage(
        db,
        run_id,
        config,
        attempt_number,
        verify_only=True,
    )
