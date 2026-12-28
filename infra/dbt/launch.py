"""Non-interactive dbt runtime for EnergyGrid orchestration."""

import os
import sys
import json
import stat
import re

from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]

CONFIG_DIRECTORY = (
    Path.home() / ".config/energygrid/dbt"
)

CREDENTIALS_FILE = (
    CONFIG_DIRECTORY / "runtime_credentials.json"
)

DBT_BINARY = (
    Path.home() / ".venvs/energygrid-dbt/bin/dbt"
)

PROJECT_DIRECTORY = ROOT / "dbt/energygrid"


def validate_private_file(path):

    if path.is_symlink() or not path.is_file():
        raise RuntimeError("Required private file unavailable.")

    info = path.stat()

    if (
        info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) & 0o077
    ):
        raise RuntimeError("Unsafe private file permissions.")


def main():

    os.umask(0o077)

    if (
        CONFIG_DIRECTORY.is_symlink()
        or not CONFIG_DIRECTORY.is_dir()
        or CONFIG_DIRECTORY.stat().st_uid != os.getuid()
        or stat.S_IMODE(CONFIG_DIRECTORY.stat().st_mode) & 0o077
    ):
        raise RuntimeError("Unsafe configuration directory.")

    validate_private_file(CREDENTIALS_FILE)

    credentials = json.loads(
        CREDENTIALS_FILE.read_text(encoding="utf-8")
    )

    account = credentials["account"]
    passphrase = credentials["passphrase"]
    key_filename = credentials["private_key_file"]

    if not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]{0,254}",
        account,
    ):
        raise RuntimeError("Invalid Snowflake account.")

    if not re.fullmatch(
        r"[A-Za-z0-9_-]+\.p8",
        key_filename,
    ):
        raise RuntimeError("Invalid private key filename.")

    if not isinstance(passphrase, str) or not passphrase:
        raise RuntimeError("Missing private key passphrase.")

    key_path = CONFIG_DIRECTORY / key_filename

    validate_private_file(key_path)
    validate_private_file(CONFIG_DIRECTORY / "profiles.yml")

    if not DBT_BINARY.is_file():
        raise RuntimeError("dbt executable unavailable.")

    environment = os.environ.copy()

    environment.update({
        "ENERGYGRID_SNOWFLAKE_ACCOUNT": account,
        "ENERGYGRID_DBT_PRIVATE_KEY_PATH": str(key_path),
        "DBT_ENV_SECRET_ENERGYGRID_KEY_PASSPHRASE": passphrase,
        "PYTHONNOUSERSITE": "1",
    })

    arguments = [
        str(DBT_BINARY),
        *sys.argv[1:],
        "--project-dir",
        str(PROJECT_DIRECTORY),
        "--profiles-dir",
        str(CONFIG_DIRECTORY),
    ]

    os.chdir(ROOT)

    os.execve(
        str(DBT_BINARY),
        arguments,
        environment,
    )


if __name__ == "__main__":

    try:
        main()

    except (OSError, ValueError, KeyError, RuntimeError, TypeError) as exc:

        raise SystemExit(
            f"dbt launcher failed: {type(exc).__name__}"
        ) from None
