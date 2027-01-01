"""Dedicated Snowflake connection for dashboard analytics."""

import os
import re
from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import snowflake.connector
from cryptography.hazmat.primitives import serialization

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SECRETS_DIR = PROJECT_ROOT / ".secrets"


@dataclass(frozen=True)
class SnowflakeDashboardConfig:
    account: str
    user: str = "ENERGYGRID_DASHBOARD_APP"
    role: str = "ENERGYGRID_DASHBOARD_READER"
    warehouse: str = "ENERGYGRID_WH"
    database: str = "ENERGYGRID"
    schema: str = "DBT_DEV_MART"

    def __post_init__(self):
        if not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_.-]{0,254}",
            self.account,
        ):
            raise RuntimeError("Invalid Snowflake account configuration")

        for value in (
            self.user,
            self.role,
            self.warehouse,
            self.database,
            self.schema,
        ):
            if not re.fullmatch(
                r"[A-Z_][A-Z0-9_]{0,254}",
                value,
            ):
                raise RuntimeError("Invalid Snowflake identifier")

        if self.role in {
            "ACCOUNTADMIN",
            "SECURITYADMIN",
            "SYSADMIN",
            "USERADMIN",
            "ORGADMIN",
            "PUBLIC",
        }:
            raise RuntimeError("Unsafe dashboard role configuration")

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None,
    ):
        env = os.environ if environ is None else environ
        prefix = "ENERGYGRID_DASHBOARD_SNOWFLAKE_"

        return cls(
            account=env.get(prefix + "ACCOUNT", ""),
            user=env.get(
                prefix + "USER",
                "ENERGYGRID_DASHBOARD_APP",
            ),
            role=env.get(
                prefix + "ROLE",
                "ENERGYGRID_DASHBOARD_READER",
            ),
            warehouse=env.get(
                prefix + "WAREHOUSE",
                "ENERGYGRID_WH",
            ),
            database=env.get(
                prefix + "DATABASE",
                "ENERGYGRID",
            ),
            schema=env.get(
                prefix + "SCHEMA",
                "DBT_DEV_MART",
            ),
        )


def load_private_key():
    """Load the encrypted dashboard authentication key."""

    key_path = SECRETS_DIR / "energygrid-dashboard-snowflake.p8"

    passphrase_path = SECRETS_DIR / "energygrid-dashboard-snowflake-passphrase"

    for path in (key_path, passphrase_path):
        if path.is_symlink() or not path.is_file():
            raise RuntimeError("Dashboard credential file is invalid")

        if path.stat().st_mode & 0o077:
            raise RuntimeError("Dashboard credential permissions are unsafe")

    private_key = serialization.load_pem_private_key(
        key_path.read_bytes(),
        password=passphrase_path.read_bytes().strip(),
    )

    return private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


@contextmanager
def snowflake_connection():
    """Open a bounded analytical session and guarantee cleanup."""

    config = SnowflakeDashboardConfig.from_env()

    connection = snowflake.connector.connect(
        account=config.account,
        user=config.user,
        authenticator="SNOWFLAKE_JWT",
        private_key=load_private_key(),
        role=config.role,
        warehouse=config.warehouse,
        database=config.database,
        schema=config.schema,
        login_timeout=30,
        network_timeout=60,
        enable_server_session_keep_alive_auto_detection=False,
        session_parameters={
            "QUERY_TAG": "ENERGYGRID_DASHBOARD",
            "STATEMENT_TIMEOUT_IN_SECONDS": 60,
            "TIMEZONE": "UTC",
        },
    )

    try:
        with connection.cursor() as cursor:
            cursor.execute("USE SECONDARY ROLES NONE")

            cursor.execute("""
                SELECT
                    CURRENT_USER(),
                    CURRENT_ROLE(),
                    CURRENT_WAREHOUSE(),
                    CURRENT_DATABASE(),
                    CURRENT_SCHEMA()
            """)

            expected = (
                config.user,
                config.role,
                config.warehouse,
                config.database,
                config.schema,
            )

            if cursor.fetchone() != expected:
                raise RuntimeError("Unexpected Snowflake session identity")

        yield connection

    finally:
        connection.close()
