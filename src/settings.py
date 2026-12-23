import os
import stat
import tomllib

from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

CONFIG_PATH = PROJECT_ROOT / "config" / "sources.toml"


def validate_config(config):

    if config["project"]["timezone"] != "UTC":
        raise ValueError("Project timezone must be UTC")

    eia = config["eia"]

    if eia["base_url"] != "https://api.eia.gov/v2":
        raise ValueError("Unapproved EIA API endpoint")

    if eia["frequency"] != "hourly":
        raise ValueError("Unsupported energy frequency")

    if eia["timestamp_convention"] != "hour_ending":
        raise ValueError("Unsupported energy timestamp convention")

    regions = eia["respondents"]

    if not regions or len(regions) != len(set(regions)):
        raise ValueError("Invalid balancing authority configuration")

    metrics = eia["metric_types"]

    if len(metrics) != 4 or set(metrics) != {
        "D", "DF", "NG", "TI"
    }:
        raise ValueError("Invalid energy metric configuration")

    page_length = eia["page_length"]

    if type(page_length) is not int or not 1 <= page_length <= 5000:
        raise ValueError("Invalid EIA page length")

    approved_routes = {
        "region_data_route": "electricity/rto/region-data",
        "fuel_data_route": "electricity/rto/fuel-type-data"
    }

    for name, expected in approved_routes.items():

        if eia[name] != expected:
            raise ValueError("Unapproved EIA data route")

    stations = config["weather"]["historical"]["stations"]

    if not stations:
        raise ValueError("Weather stations must not be empty")

    for details in stations.values():

        if details["region"] not in regions:
            raise ValueError("Unknown weather region mapping")

    window = config["historical_window"]

    start = date.fromisoformat(
        window["start_date_inclusive"]
    )

    end = date.fromisoformat(
        window["end_date_exclusive"]
    )

    if start >= end:
        raise ValueError("Invalid historical window")

    return config


def load_config(path=None):

    path = CONFIG_PATH if path is None else Path(path)

    with path.open("rb") as file:

        config = tomllib.load(file)

    return validate_config(config)


def get_data_root(config=None):

    if config is None:
        config = load_config()

    variable = config["project"]["data_root_env"]

    value = os.environ.get(variable)

    if not value:
        raise ValueError("Data root environment variable is missing")

    root = Path(value)

    if not root.is_absolute():
        raise ValueError("Data root must be an absolute path")

    root = root.resolve()

    if not root.is_dir():
        raise ValueError("Data root directory does not exist")

    if (
        root.is_relative_to(PROJECT_ROOT)
        or PROJECT_ROOT.is_relative_to(root)
    ):
        raise ValueError("Data root must be isolated from repository")

    return root


def get_storage_path(name, config=None):

    if config is None:
        config = load_config()

    root = get_data_root(config)

    relative = Path(config["storage"][name])

    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("Invalid storage directory")

    destination = (root / relative).resolve()

    if destination == root or not destination.is_relative_to(root):
        raise ValueError("Storage path escapes data root")

    return destination


def read_eia_api_key(config=None, project_root=None):

    if config is None:
        config = load_config()

    root = (
        PROJECT_ROOT
        if project_root is None
        else Path(project_root).resolve()
    )

    directory = root / ".secrets"

    relative = Path(config["eia"]["api_key_file"])

    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("Invalid credential path")

    path = root / relative

    if directory.is_symlink() or path.is_symlink():
        raise ValueError("Credential symlinks are not supported")

    if path.resolve().parent != directory:
        raise ValueError("Credential must be in private directory")

    if not path.is_file():
        raise ValueError("EIA credential file is unavailable")

    permissions = stat.S_IMODE(path.stat().st_mode)

    if permissions & 0o077:
        raise ValueError("EIA credential permissions are too broad")

    if path.stat().st_size > 4096:
        raise ValueError("Unexpected credential file size")

    key = path.read_text(encoding="utf-8").strip()

    if not key:
        raise ValueError("EIA credential file is empty")

    return key


def get_eia_historical_bounds(config=None):

    if config is None:
        config = load_config()

    window = config["historical_window"]

    start_date = date.fromisoformat(
        window["start_date_inclusive"]
    )

    end_date = date.fromisoformat(
        window["end_date_exclusive"]
    )

    if start_date >= end_date:
        raise ValueError("Invalid historical window")

    start = datetime.combine(
        start_date,
        time.min,
        tzinfo=timezone.utc
    ) + timedelta(hours=1)

    end = datetime.combine(
        end_date,
        time.min,
        tzinfo=timezone.utc
    )

    return (
        start.strftime("%Y-%m-%dT%H"),
        end.strftime("%Y-%m-%dT%H")
    )
