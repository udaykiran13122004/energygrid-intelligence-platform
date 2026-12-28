"""Provision the EnergyGrid operational application account."""

import os
import secrets
import subprocess
from pathlib import Path

import psycopg
from psycopg import sql


ROOT = Path(__file__).resolve().parents[1]

ADMIN_PASSWORD_FILE = (
    ROOT / ".secrets" / "energygrid-postgres-password"
)

APP_PASSWORD_FILE = (
    ROOT / ".secrets" / "energygrid-ops-app-password"
)

APP_ROLE = "energygrid_ops_app"

CONNECTION_SETTINGS = {
    "host": "127.0.0.1",
    "port": 55432,
    "dbname": "energygrid_ops",
    "connect_timeout": 10,
}


def get_application_password():

    APP_PASSWORD_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    subprocess.run(
        [
            "git",
            "check-ignore",
            "-q",
            str(APP_PASSWORD_FILE.relative_to(ROOT))
        ],
        cwd=ROOT,
        check=True
    )

    if not APP_PASSWORD_FILE.exists():

        fd = os.open(
            APP_PASSWORD_FILE,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o600
        )

        with os.fdopen(fd, "w", encoding="utf-8") as file:
            file.write(secrets.token_urlsafe(32))

        print("Application password created securely.")

    else:
        print("Existing application password preserved.")

    os.chmod(APP_PASSWORD_FILE, 0o600)

    password = APP_PASSWORD_FILE.read_text(
        encoding="utf-8"
    ).strip()

    if not password:
        raise RuntimeError("Application password is empty.")

    return password


def provision_role(password):

    admin_password = ADMIN_PASSWORD_FILE.read_text(
        encoding="utf-8"
    ).strip()

    with psycopg.connect(
        **CONNECTION_SETTINGS,
        user="energygrid_admin",
        password=admin_password,
        application_name="energygrid-role-provisioning"
    ) as conn:

        existing_role = conn.execute(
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
            (APP_ROLE,)
        ).fetchone()

        if existing_role is None:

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
                """).format(
                    sql.Identifier(APP_ROLE)
                )
            )

            print("Application login role created.")

        elif existing_role != (
            True, True, False, False,
            False, False, False
        ):
            raise RuntimeError(
                "Existing application role has unexpected privileges."
            )

        else:
            print("Existing application role validated.")

        verifier = conn.pgconn.encrypt_password(
            password.encode("utf-8"),
            APP_ROLE.encode("utf-8"),
            b"scram-sha-256"
        ).decode("ascii")

        conn.execute(
            sql.SQL("ALTER ROLE {} PASSWORD {}").format(
                sql.Identifier(APP_ROLE),
                sql.Literal(verifier)
            )
        )

        conn.execute(
            sql.SQL("GRANT energygrid_ops_writer TO {}").format(
                sql.Identifier(APP_ROLE)
            )
        )

        print("Operational writer membership configured.")

    print("Role provisioning transaction committed.")


def validate_application_access(password):

    with psycopg.connect(
        **CONNECTION_SETTINGS,
        user=APP_ROLE,
        password=password,
        application_name="energygrid-application-validation"
    ) as conn:

        checks = {
            "Correct application identity": """
                SELECT current_user = 'energygrid_ops_app'
            """,

            "Writer role inherited": """
                SELECT pg_has_role(
                    current_user,
                    'energygrid_ops_writer',
                    'USAGE'
                )
            """,

            "No elevated role privileges": """
                SELECT NOT (
                    rolsuper
                    OR rolcreatedb
                    OR rolcreaterole
                    OR rolreplication
                    OR rolbypassrls
                )
                FROM pg_roles
                WHERE rolname = current_user
            """,

            "Pipeline read access": """
                SELECT has_table_privilege(
                    current_user,
                    'ops.pipeline_runs',
                    'SELECT'
                )
            """,

            "Pipeline insert access": """
                SELECT has_table_privilege(
                    current_user,
                    'ops.pipeline_runs',
                    'INSERT'
                )
            """,

            "Pipeline update access": """
                SELECT has_table_privilege(
                    current_user,
                    'ops.pipeline_runs',
                    'UPDATE'
                )
            """,

            "Pipeline deletion blocked": """
                SELECT NOT has_table_privilege(
                    current_user,
                    'ops.pipeline_runs',
                    'DELETE'
                )
            """,

            "Audit event insertion allowed": """
                SELECT has_table_privilege(
                    current_user,
                    'ops.run_events',
                    'INSERT'
                )
            """,

            "Audit modification blocked": """
                SELECT NOT has_table_privilege(
                    current_user,
                    'ops.run_events',
                    'UPDATE'
                )
            """,

            "Audit deletion blocked": """
                SELECT NOT has_table_privilege(
                    current_user,
                    'ops.run_events',
                    'DELETE'
                )
            """,

            "Schema migration modification blocked": """
                SELECT NOT has_table_privilege(
                    current_user,
                    'ops.schema_migrations',
                    'UPDATE'
                )
            """,
        }

        for name, query in checks.items():

            result = conn.execute(query).fetchone()[0]

            if result is not True:
                raise RuntimeError(
                    f"Access validation failed: {name}"
                )

            print(f"PASSED: {name}")

        count = conn.execute("""
            SELECT COUNT(*)
            FROM ops.pipeline_runs
        """).fetchone()[0]

        print("Pipeline records currently registered:", count)

        print(
            f"ACCESS VALIDATION: "
            f"{len(checks)}/{len(checks)} PASSED"
        )


def main():

    print("===== APPLICATION ACCOUNT PROVISIONING =====")

    password = get_application_password()

    provision_role(password)

    print("\n===== APPLICATION ACCESS VALIDATION =====")

    validate_application_access(password)

    print("\nFINAL STATUS: PASSED")


if __name__ == "__main__":
    try:
        main()
    except psycopg.Error as exc:
        raise SystemExit(
            f"Database operation failed. SQLSTATE: {exc.sqlstate}"
        ) from None
