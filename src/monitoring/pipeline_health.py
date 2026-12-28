"""Operational pipeline health and SLA measurements."""

from src.monitoring.measurements import utc_datetime


POLICIES = {
    "energygrid_audited_smoke_test": 300,
    "energygrid_dbt_transformation": 1800,
    "energygrid_historical_ingestion": 1800,
    "energygrid_incremental_pipeline": 14400,
}

TERMINAL_STATUSES = {
    "SUCCEEDED", "FAILED", "CANCELLED"
}


def elapsed_seconds(start, end):

    start = utc_datetime(start, "start")
    end = utc_datetime(end, "end")

    duration = (end - start).total_seconds()

    if duration < 0:
        raise ValueError("Negative operational duration.")

    return duration


def pipeline_measurements(run, observed_at):

    observed_at = utc_datetime(
        observed_at, "observed_at"
    )

    status = run["status"]

    if status not in (
        TERMINAL_STATUSES | {"QUEUED", "RUNNING"}
    ):
        raise ValueError("Unknown pipeline status.")

    created = utc_datetime(
        run["created_at"], "created_at"
    )

    started = run["started_at"]
    finished = run["finished_at"]

    if started is not None:

        started = utc_datetime(started, "started_at")

        if started < created or started > observed_at:
            raise ValueError("Invalid runtime start.")

    if finished is not None:

        finished = utc_datetime(finished, "finished_at")

        if finished < created or finished > observed_at:
            raise ValueError("Invalid runtime completion.")

    if created > observed_at:
        raise ValueError("Run created after observation time.")

    if status == "QUEUED":

        if started is not None or finished is not None:
            raise ValueError("Invalid queued run timestamps.")

    elif status == "RUNNING":

        if started is None or finished is not None:
            raise ValueError("Invalid running run timestamps.")

    elif status in {"SUCCEEDED", "FAILED"}:

        if started is None or finished is None:
            raise ValueError("Invalid terminal run timestamps.")

    elif status == "CANCELLED" and finished is None:

        raise ValueError("Invalid cancelled run timestamps.")

    queue_seconds = elapsed_seconds(
        created,
        started or finished or observed_at,
    )

    runtime_seconds = (
        elapsed_seconds(
            started, finished or observed_at
        )
        if started is not None
        else None
    )

    terminal_failure = (
        1 if status == "FAILED"
        else 0 if status == "SUCCEEDED"
        else None
    )

    task_statuses = run["latest_task_statuses"]

    task_failures = (
        sum(item == "FAILED" for item in task_statuses)
        if task_statuses
        else None
    )

    return {
        "queue_seconds": queue_seconds,
        "execution_seconds": runtime_seconds,
        "terminal_failure": terminal_failure,
        "latest_task_failures": task_failures,
    }


def build_pipeline_checks(run, observed_at):

    pipeline = run["pipeline_key"]

    if pipeline not in POLICIES:
        raise ValueError("Pipeline has no monitoring policy.")

    measurements = pipeline_measurements(
        run, observed_at
    )

    target = (
        f"operations.{pipeline}."
        f"{run['trigger_type'].lower()}"
    )

    definitions = {
        "queue_seconds": ("le", 300, "seconds", "WARNING"),
        "execution_seconds": (
            "le", POLICIES[pipeline], "seconds", "WARNING"
        ),
        "terminal_failure": ("eq", 0, "count", "ERROR"),
        "latest_task_failures": ("eq", 0, "count", "ERROR"),
    }

    checks = []

    for metric, value in measurements.items():

        operator, threshold, unit, severity = definitions[metric]

        checks.append({
            "rule_key": f"{target}.{metric}",
            "target_key": target,
            "severity": severity,
            "value": value,
            "settings": {
                "metric_key": metric,
                "operator": operator,
                "threshold": threshold,
                "unit": unit,
            },
        })

    return checks
