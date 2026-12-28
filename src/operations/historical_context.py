"""Run-isolated historical orchestration configuration."""

import os

from contextlib import contextmanager
from datetime import date
from pathlib import Path
from uuid import UUID

from src.settings import (
    load_config,
    get_data_root,
    get_storage_path,
)

from src.ingestion.historical_batch import (
    plan_windows,
    config_for_window,
)

from src.ingestion.raw_storage import (
    ensure_child_directory,
)

from src.storage.blob_config import (
    validate_blob_config,
)


HISTORICAL_ROOT = (
    Path.home()
    / ".local"
    / "share"
    / "energygrid-historical"
    / "runs"
)

DATA_ROOT_VARIABLE = "ENERGYGRID_HISTORICAL_RUN_ROOT"


@contextmanager
def historical_run_context(
    run_id,
    start,
    end,
    workspace=None,
):

    identifier = UUID(str(run_id))

    base_config = load_config()

    windows = plan_windows(
        start,
        end,
        window_days=1,
    )

    if len(windows) != 1:

        raise ValueError(
            "Historical pilot requires exactly one day."
        )

    configured_window = base_config["historical_window"]

    minimum_date = date.fromisoformat(
        configured_window["start_date_inclusive"]
    )

    maximum_date = date.fromisoformat(
        configured_window["end_date_exclusive"]
    )

    if (
        date.fromisoformat(start) < minimum_date
        or date.fromisoformat(end) > maximum_date
    ):

        raise ValueError(
            "Historical pilot exceeds configured date range."
        )

    config = config_for_window(
        base_config,
        start,
        end,
    )

    base = (
        HISTORICAL_ROOT
        if workspace is None
        else Path(workspace)
    )

    if base.is_symlink() or not base.is_dir():

        raise ValueError(
            "Historical workspace is unavailable."
        )

    root = ensure_child_directory(
        base,
        str(identifier),
    )

    config["project"]["data_root_env"] = (
        DATA_ROOT_VARIABLE
    )

    config["blob_storage"]["orchestration_run_id"] = str(
        identifier
    )

    config["blob_storage"]["raw_container"] = (
        f"energygrid-m11-{identifier.hex}"
    )

    validate_blob_config(config)

    previous_value = os.environ.get(
        DATA_ROOT_VARIABLE
    )

    os.environ[DATA_ROOT_VARIABLE] = str(root)

    try:

        validated_root = get_data_root(config)

        if validated_root != root.resolve():

            raise RuntimeError(
                "Historical workspace identity mismatch."
            )

        for name in (
            "raw_directory",
            "audit_directory",
        ):

            path = get_storage_path(
                name,
                config,
            )

            path.mkdir(
                parents=True,
                exist_ok=True,
            )

        yield config

    finally:

        if previous_value is None:

            os.environ.pop(
                DATA_ROOT_VARIABLE,
                None,
            )

        else:

            os.environ[DATA_ROOT_VARIABLE] = (
                previous_value
            )
