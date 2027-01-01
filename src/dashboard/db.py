"""Secure read-only PostgreSQL dashboard connectivity."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parents[2]

PASSWORD_FILE = ROOT / ".secrets" / "energygrid-dashboard-password"


ALLOWED_DATABASES = frozenset(
    {
        "energygrid_ops",
        "energygrid_ops_test",
    }
)


def dashboard_database_name():
    database_name = os.environ.get(
        "ENERGYGRID_DASHBOARD_DATABASE",
        "energygrid_ops",
    )

    if database_name not in ALLOWED_DATABASES:
        raise RuntimeError("Unsupported dashboard database.")

    return database_name


def read_password():
    if PASSWORD_FILE.is_symlink():
        raise RuntimeError("Invalid dashboard credential file.")

    if not PASSWORD_FILE.is_file():
        raise RuntimeError("Dashboard credential file is missing.")

    if PASSWORD_FILE.stat().st_mode & 0o777 != 0o600:
        raise RuntimeError("Dashboard credential permissions are unsafe.")

    password = PASSWORD_FILE.read_text(encoding="utf-8").strip()

    if not password:
        raise RuntimeError("Dashboard credential is empty.")

    return password


@contextmanager
def dashboard_connection() -> Iterator[psycopg.Connection]:
    database_name = dashboard_database_name()

    with psycopg.connect(
        host="127.0.0.1",
        port=55480,
        dbname=database_name,
        user="energygrid_dashboard_app",
        password=read_password(),
        connect_timeout=10,
        application_name="energygrid-dashboard",
        row_factory=dict_row,
        autocommit=False,
    ) as conn:
        conn.read_only = True

        conn.execute("SET LOCAL statement_timeout = '15s'")
        conn.execute("SET LOCAL TIME ZONE 'UTC'")

        identity = conn.execute("""
            SELECT
                current_user AS username,
                current_database() AS database_name,
                current_setting('transaction_read_only')
                    AS read_only
        """).fetchone()

        if identity != {
            "username": "energygrid_dashboard_app",
            "database_name": database_name,
            "read_only": "on",
        }:
            raise RuntimeError("Unsafe dashboard database session.")

        try:
            yield conn
        finally:
            conn.rollback()
