"""Provision and validate the read-only dashboard account."""

import os
import secrets
from pathlib import Path

import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[1]
SECRET_DIR = ROOT / ".secrets"
ADMIN_PASSWORD_FILE = SECRET_DIR / "energygrid-postgres-password"
DASHBOARD_PASSWORD_FILE = SECRET_DIR / "energygrid-dashboard-password"

DASHBOARD_ROLE = "energygrid_dashboard_app"

CONNECTION_SETTINGS = {
    "host": "127.0.0.1",
    "port": 55480,
    "dbname": "energygrid_ops",
    "connect_timeout": 10,
}


def get_dashboard_password():
    if SECRET_DIR.is_symlink() or not SECRET_DIR.is_dir():
        raise RuntimeError("Invalid secret directory.")

    if SECRET_DIR.stat().st_mode & 0o777 != 0o700:
        raise RuntimeError("Secret directory must have mode 700.")

    if DASHBOARD_PASSWORD_FILE.is_symlink():
        raise RuntimeError("Password file cannot be a symbolic link.")

    if not DASHBOARD_PASSWORD_FILE.exists():
        fd = os.open(
            DASHBOARD_PASSWORD_FILE,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
        )

        with os.fdopen(fd, "w", encoding="utf-8") as file:
            file.write(secrets.token_urlsafe(32))

        print("Dashboard password created securely.")
    else:
        print("Existing dashboard password preserved.")

    if not DASHBOARD_PASSWORD_FILE.is_file():
        raise RuntimeError("Invalid dashboard password file.")

    if DASHBOARD_PASSWORD_FILE.stat().st_mode & 0o777 != 0o600:
        raise RuntimeError("Password file must have mode 600.")

    password = DASHBOARD_PASSWORD_FILE.read_text(encoding="utf-8").strip()

    if not password:
        raise RuntimeError("Dashboard password is empty.")

    return password


def validate_permissions(conn, role):
    memberships = conn.execute(
        """
        SELECT rolname
        FROM pg_roles
        WHERE pg_has_role(%s, oid, 'MEMBER')
        ORDER BY rolname
        """,
        (role,),
    ).fetchall()

    if {row[0] for row in memberships} != {
        role,
        "energygrid_ops_reader",
    }:
        raise RuntimeError("Unexpected dashboard role memberships.")

    permissions = conn.execute(
        """
        SELECT
            COUNT(*),
            COUNT(*) FILTER (
                WHERE has_table_privilege(%s, c.oid, 'SELECT')
            ),
            COUNT(*) FILTER (
                WHERE has_table_privilege(
                    %s,
                    c.oid,
                    'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES,MAINTAIN'
                )
                OR has_any_column_privilege(
                    %s, c.oid, 'INSERT,UPDATE,REFERENCES'
                )
            )
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN ('ops', 'monitoring', 'investigation')
          AND c.relkind IN ('r', 'p')
        """,
        (role, role, role),
    ).fetchone()

    if permissions != (20, 20, 0):
        raise RuntimeError("Unexpected dashboard table permissions.")

    schema_permissions = conn.execute(
        """
        SELECT COUNT(*)
        FROM pg_namespace
        WHERE nspname IN (
            'ops', 'monitoring', 'investigation', 'public'
        )
        AND has_schema_privilege(%s, oid, 'CREATE')
        """,
        (role,),
    ).fetchone()[0]

    if schema_permissions != 0:
        raise RuntimeError("Unexpected schema creation privileges.")

    print("PASS: Dashboard role memberships")
    print("PASS: 20 readable tables, zero elevated table privileges")
    print("PASS: Schema creation blocked")


def provision_role(password):
    admin_password = ADMIN_PASSWORD_FILE.read_text(encoding="utf-8").strip()

    with psycopg.connect(
        **CONNECTION_SETTINGS,
        user="energygrid_admin",
        password=admin_password,
        application_name="energygrid-dashboard-provisioning",
    ) as conn:
        existing = conn.execute(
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
            (DASHBOARD_ROLE,),
        ).fetchone()

        if existing is None:
            conn.execute("""
                CREATE ROLE energygrid_dashboard_app
                LOGIN INHERIT NOSUPERUSER NOCREATEDB
                NOCREATEROLE NOREPLICATION NOBYPASSRLS
            """)
            print("Dashboard login role created.")

        elif existing != (True, True, False, False, False, False, False):
            raise RuntimeError("Unexpected dashboard role attributes.")

        verifier = conn.pgconn.encrypt_password(
            password.encode("utf-8"),
            DASHBOARD_ROLE.encode("utf-8"),
            b"scram-sha-256",
        ).decode("ascii")

        conn.execute(
            sql.SQL("ALTER ROLE {} PASSWORD {}").format(
                sql.Identifier(DASHBOARD_ROLE),
                sql.Literal(verifier),
            )
        )

        conn.execute("""
            GRANT energygrid_ops_reader
            TO energygrid_dashboard_app
            WITH INHERIT TRUE, SET FALSE
        """)

        conn.execute("""
            ALTER ROLE energygrid_dashboard_app
            IN DATABASE energygrid_ops
            SET default_transaction_read_only = on
        """)

        conn.execute("""
            ALTER ROLE energygrid_dashboard_app
            IN DATABASE energygrid_ops
            SET statement_timeout = '15s'
        """)

        validate_permissions(conn, DASHBOARD_ROLE)

    print("PASS: Provisioning transaction committed")


def validate_login(password):
    with psycopg.connect(
        **CONNECTION_SETTINGS,
        user=DASHBOARD_ROLE,
        password=password,
        application_name="energygrid-dashboard-validation",
    ) as conn:
        identity = conn.execute("""
            SELECT
                current_user,
                current_setting('transaction_read_only'),
                current_setting('statement_timeout')
        """).fetchone()

        if identity != (DASHBOARD_ROLE, "on", "15s"):
            raise RuntimeError("Unexpected dashboard session settings.")

        validate_permissions(conn, DASHBOARD_ROLE)

        counts = conn.execute("""
            SELECT
                (SELECT COUNT(*) FROM ops.pipeline_runs),
                (SELECT COUNT(*) FROM ops.quality_checks),
                (SELECT COUNT(*) FROM monitoring.incidents),
                (SELECT COUNT(*) FROM investigation.cases)
        """).fetchone()

        print("Pipeline runs:", counts[0])
        print("Quality checks:", counts[1])
        print("Monitoring incidents:", counts[2])
        print("Investigation cases:", counts[3])

    print("PASS: Dashboard authentication and read-only session")


def main():
    password = get_dashboard_password()
    provision_role(password)
    validate_login(password)
    print("FINAL STATUS: PASSED")


if __name__ == "__main__":
    try:
        main()
    except psycopg.Error as exc:
        raise SystemExit(
            f"Database operation failed. SQLSTATE: {exc.sqlstate}"
        ) from None
