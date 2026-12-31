"""Read-only Airflow execution evidence for recovery."""

from pathlib import Path

import psycopg

from psycopg.rows import dict_row


ROOT = Path(__file__).resolve().parents[2]

PASSWORD_FILE = (
    ROOT / ".secrets" / "energygrid-airflow-password"
)

TERMINAL_TASK_STATES = frozenset({
    "success",
    "failed",
    "upstream_failed",
    "skipped",
    "removed",
})


def read_airflow_evidence(dag_id, external_run_id):

    if not dag_id or not external_run_id:

        raise ValueError("Execution identity is required.")

    password = PASSWORD_FILE.read_text(
        encoding="utf-8"
    ).strip()

    if not password:

        raise RuntimeError("Airflow credentials unavailable.")

    with psycopg.connect(
        host="127.0.0.1",
        port=55480,
        dbname="energygrid_airflow",
        user="energygrid_airflow_app",
        password=password,
        connect_timeout=10,
        options="-c default_transaction_read_only=on",
        row_factory=dict_row,
    ) as conn:

        read_only = conn.execute(
            "SHOW transaction_read_only"
        ).fetchone()

        if read_only["transaction_read_only"] != "on":

            raise RuntimeError(
                "Airflow evidence requires a read-only connection."
            )

        rows = conn.execute(
            """
            SELECT
                dr.dag_id,
                dr.run_id,
                dr.state AS run_state,
                dr.end_date AS run_end_date,
                ti.task_id,
                ti.state AS task_state,
                ti.try_number
            FROM dag_run AS dr
            LEFT JOIN task_instance AS ti
              ON ti.dag_id = dr.dag_id
             AND ti.run_id = dr.run_id
            WHERE dr.dag_id = %s
              AND dr.run_id = %s
            ORDER BY ti.task_id
            """,
            (dag_id, external_run_id),
        ).fetchall()

    if not rows:

        raise LookupError("Airflow execution not found.")

    return {
        "dag_id": rows[0]["dag_id"],
        "run_id": rows[0]["run_id"],
        "state": rows[0]["run_state"],
        "ended": rows[0]["run_end_date"] is not None,
        "tasks": [
            {
                "task_id": row["task_id"],
                "state": row["task_state"],
                "try_number": row["try_number"],
            }
            for row in rows
            if row["task_id"] is not None
        ],
    }


def is_terminal_failure(evidence):
    """
    Identify terminal failure evidence.

    This does not confirm worker termination or
    authorize automatic recovery.
    """

    if evidence["state"] != "failed":

        return False

    if evidence["ended"] is not True:

        return False

    tasks = evidence["tasks"]

    if not tasks:

        return False

    states = [task["state"] for task in tasks]

    if any(
        state not in TERMINAL_TASK_STATES
        for state in states
    ):

        return False

    if "failed" not in states:

        return False

    return True
