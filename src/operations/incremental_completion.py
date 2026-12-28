"""Atomic incremental run completion and watermark advancement."""

from src.operations.completion import RunCompletionStore

from src.operations.incremental_watermark import (
    IncrementalWatermarkStore,
    WatermarkPlan,
)

from src.operations.runs import OperationalConflictError


def validate_required_keys(values, field):

    if not isinstance(values, (list, tuple)) or not values:

        raise ValueError(
            f"{field} must contain mandatory validation keys."
        )

    if any(
        not isinstance(value, str)
        or not value.strip()
        or value != value.strip()
        for value in values
    ):

        raise ValueError(f"Invalid {field}.")

    if len(set(values)) != len(values):

        raise ValueError(f"Duplicate {field}.")

    return tuple(values)


def finalize_incremental_batch(
    db,
    run_id,
    plan,
    required_tasks,
    required_checks,
):
    """Commit run completion and checkpoint advancement together."""

    if not isinstance(plan, WatermarkPlan):

        raise ValueError("Invalid incremental watermark plan.")

    tasks = validate_required_keys(
        required_tasks,
        "required_tasks",
    )

    checks = validate_required_keys(
        required_checks,
        "required_checks",
    )

    with db.transaction() as conn:

        completion = RunCompletionStore(conn)

        watermark = IncrementalWatermarkStore(conn)

        run = conn.execute(
            """
            SELECT *
            FROM ops.pipeline_runs
            WHERE run_id = %s
            FOR UPDATE
            """,
            (run_id,),
        ).fetchone()

        if run is None:

            raise OperationalConflictError(
                "Incremental run not found."
            )

        if run["status"] == "SUCCEEDED":

            checkpoint = watermark.current_checkpoint()

            if (
                checkpoint is None
                or checkpoint["updated_by_run_id"] != run["run_id"]
                or checkpoint["revision"] != (
                    plan.expected_revision + 1
                )
                or checkpoint["position"] != (
                    plan.batch.next_position
                )
            ):

                raise OperationalConflictError(
                    "Successful run has no matching current "
                    "checkpoint. Explicit reconciliation required."
                )

        finished, run_changed = completion.finish_run(
            run_id=run_id,
            status="SUCCEEDED",
            required_tasks=tasks,
            required_checks=checks,
        )

        checkpoint, checkpoint_changed = (
            watermark.advance_completed_batch(
                run_id,
                plan,
            )
        )

        result = {
            "run_id": str(finished["run_id"]),
            "status": finished["status"],
            "batch_key": plan.batch.batch_key,
            "checkpoint_revision": checkpoint["revision"],
            "checkpoint_position": checkpoint["position"],
            "run_changed": run_changed,
            "checkpoint_changed": checkpoint_changed,
        }

    return result
