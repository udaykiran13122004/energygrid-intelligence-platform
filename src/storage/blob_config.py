import base64
import binascii
import stat

from pathlib import Path
from uuid import UUID

from src.settings import PROJECT_ROOT, load_config


def validate_blob_config(config):

    settings = config["blob_storage"]

    raw_container = "energygrid-raw"

    orchestration_run_id = settings.get(
        "orchestration_run_id"
    )

    if orchestration_run_id is not None:

        if not isinstance(orchestration_run_id, str):

            raise ValueError(
                "Invalid orchestration run identifier"
            )

        try:

            parsed_run_id = UUID(orchestration_run_id)

        except ValueError:

            raise ValueError(
                "Invalid orchestration run identifier"
            ) from None

        if str(parsed_run_id) != orchestration_run_id:

            raise ValueError(
                "Noncanonical orchestration run identifier"
            )

        raw_container = (
            f"energygrid-m11-{parsed_run_id.hex}"
        )

    expected = {
        "mode": "azurite",
        "account_name": "energygrid",
        "endpoint": "http://127.0.0.1:11000/energygrid",
        "connection_string_file": ".secrets/blob_connection_string",
        "raw_container": raw_container
    }

    for field, value in expected.items():

        if settings.get(field) != value:

            raise ValueError(
                f"Invalid blob configuration: {field}"
            )

    limits = {
        "connection_timeout_seconds": (1, 60),
        "read_timeout_seconds": (1, 120),
        "retry_total": (0, 5)
    }

    for field, (minimum, maximum) in limits.items():

        value = settings.get(field)

        if (
            type(value) is not int
            or not minimum <= value <= maximum
        ):

            raise ValueError(
                f"Invalid blob configuration: {field}"
            )

    return settings


def load_blob_config(config=None):

    if config is None:
        config = load_config()

    return validate_blob_config(config)


def validate_connection_string(value, settings):

    properties = {}

    for item in value.rstrip(";").split(";"):

        name, separator, content = item.partition("=")

        if not separator or not content or name in properties:

            raise ValueError(
                "Invalid storage connection string"
            )

        properties[name] = content

    expected_fields = {
        "DefaultEndpointsProtocol",
        "AccountName",
        "AccountKey",
        "BlobEndpoint"
    }

    if set(properties) != expected_fields:

        raise ValueError(
            "Unexpected connection string fields"
        )

    if (
        properties["DefaultEndpointsProtocol"] != "http"
        or properties["AccountName"] != settings["account_name"]
        or properties["BlobEndpoint"] != settings["endpoint"]
    ):

        raise ValueError(
            "Connection string does not match approved emulator"
        )

    try:

        decoded = base64.b64decode(
            properties["AccountKey"],
            validate=True
        )

    except (ValueError, binascii.Error):

        raise ValueError(
            "Invalid storage account key"
        ) from None

    if len(decoded) != 64:

        raise ValueError(
            "Unexpected storage account key length"
        )

    return value


def read_blob_connection_string(
    config=None,
    project_root=None
):

    settings = load_blob_config(config)

    root = (
        PROJECT_ROOT
        if project_root is None
        else Path(project_root).resolve()
    )

    directory = root / ".secrets"

    path = root / settings["connection_string_file"]

    if directory.is_symlink() or path.is_symlink():

        raise ValueError(
            "Storage credential symlinks are not supported"
        )

    if not directory.is_dir() or not path.is_file():

        raise ValueError(
            "Storage credentials are unavailable"
        )

    if path.resolve().parent != directory:

        raise ValueError(
            "Storage credential path is invalid"
        )

    for item in (directory, path):

        permissions = stat.S_IMODE(
            item.stat().st_mode
        )

        if permissions & 0o077:

            raise ValueError(
                "Storage credential permissions are too broad"
            )

    if not 1 <= path.stat().st_size <= 4096:

        raise ValueError(
            "Invalid storage credential file size"
        )

    value = path.read_text(
        encoding="utf-8"
    ).strip()

    return validate_connection_string(
        value,
        settings
    )
