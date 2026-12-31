"""Provision the dedicated EnergyGrid Airflow metadata database."""

import os
import secrets
import subprocess

from pathlib import Path

import psycopg
from psycopg import sql


ROOT = Path(__file__).resolve().parents[1]

SECRET_FILE = (
    ROOT / ".secrets" / "energygrid-airflow-password"
)

ADMIN_SECRET = (
    ROOT / ".secrets" / "energygrid-postgres-password"
)

DATABASE = "energygrid_airflow"
ROLE = "energygrid_airflow_app"

CONNECTION = {
    "host": "127.0.0.1",
    "port": 55480,
    "connect_timeout": 10,
}


def get_password():

    subprocess.run(
        [
            "git",
            "check-ignore",
            "-q",
            str(SECRET_FILE.relative_to(ROOT))
        ],
        cwd=ROOT,
        check=True
    )

    if not SECRET_FILE.exists():

        fd = os.open(
            SECRET_FILE,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o600
        )

        with os.fdopen(fd, "w") as file:

            file.write(secrets.token_urlsafe(32))

        print("Airflow password generated securely.")

    else:

        print("Existing Airflow password preserved.")

    os.chmod(SECRET_FILE, 0o600)

    password = SECRET_FILE.read_text(
        encoding="utf-8"
    ).strip()

    if not password:

        raise RuntimeError("Airflow password is empty.")

    return password


def main():

    password = get_password()

    admin_password = ADMIN_SECRET.read_text(
        encoding="utf-8"
    ).strip()

    with psycopg.connect(
        **CONNECTION,
        dbname="energygrid_ops",
        user="energygrid_admin",
        password=admin_password,
        autocommit=True
    ) as conn:

        role = conn.execute(
            """
            SELECT
                rolcanlogin,
                rolinherit,
                rolsuper,
                rolcreatedb,
                rolcreaterole,
                rolreplication,
                rolbypassrls
            FROM pg_roles
            WHERE rolname = %s
            """,
            (ROLE,)
        ).fetchone()

        if role is None:

            conn.execute(
                sql.SQL("""
                    CREATE ROLE {}
                    LOGIN
                    INHERIT
                    NOSUPERUSER
                    NOCREATEDB
                    NOCREATEROLE
                    NOREPLICATION
                    NOBYPASSRLS
                """).format(sql.Identifier(ROLE))
            )

            print("Airflow application role created.")

        elif role != (
            True, True, False, False,
            False, False, False
        ):

            raise RuntimeError(
                "Unexpected Airflow role privileges."
            )

        else:

            print("Existing Airflow role validated.")

        verifier = conn.pgconn.encrypt_password(
            password.encode("utf-8"),
            ROLE.encode("utf-8"),
            b"scram-sha-256"
        ).decode("ascii")

        conn.execute(
            sql.SQL(
                "ALTER ROLE {} PASSWORD {}"
            ).format(
                sql.Identifier(ROLE),
                sql.Literal(verifier)
            )
        )

        owner = conn.execute(
            """
            SELECT pg_get_userbyid(datdba)
            FROM pg_database
            WHERE datname = %s
            """,
            (DATABASE,)
        ).fetchone()

        if owner is None:

            conn.execute(
                sql.SQL(
                    "CREATE DATABASE {} OWNER {}"
                ).format(
                    sql.Identifier(DATABASE),
                    sql.Identifier(ROLE)
                )
            )

            print("Airflow metadata database created.")

        elif owner[0] != ROLE:

            raise RuntimeError(
                "Unexpected Airflow database owner."
            )

        else:

            print("Existing Airflow database validated.")

        conn.execute(
            sql.SQL(
                "REVOKE ALL ON DATABASE {} FROM PUBLIC"
            ).format(sql.Identifier(DATABASE))
        )

        ops_access = conn.execute(
            """
            SELECT has_schema_privilege(
                %s,
                'ops',
                'USAGE'
            )
            """,
            (ROLE,)
        ).fetchone()[0]

        assert ops_access is False

        app_access = conn.execute(
            """
            SELECT has_database_privilege(
                'energygrid_ops_app',
                %s,
                'CONNECT'
            )
            """,
            (DATABASE,)
        ).fetchone()[0]

        assert app_access is False

        print("PASSED: Operational schema isolation")
        print("PASSED: Airflow database access isolation")

    with psycopg.connect(
        **CONNECTION,
        dbname=DATABASE,
        user=ROLE,
        password=password
    ) as conn:

        database, user, timezone = conn.execute("""
            SELECT
                current_database(),
                current_user,
                current_setting('TimeZone')
        """).fetchone()

        assert database == DATABASE
        assert user == ROLE
        assert timezone == "UTC"

        can_create = conn.execute("""
            SELECT has_schema_privilege(
                current_user,
                'public',
                'CREATE'
            )
        """).fetchone()[0]

        assert can_create is True

        print("Database:", database)
        print("Application user:", user)
        print("Timezone:", timezone)
        print("PASSED: Airflow metadata creation privileges")

    print("\nFINAL STATUS: PASSED")


if __name__ == "__main__":

    try:

        main()

    except psycopg.Error as exc:

        raise SystemExit(
            f"Database provisioning failed. SQLSTATE: {exc.sqlstate}"
        ) from None
