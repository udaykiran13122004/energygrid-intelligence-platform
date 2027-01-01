"""Resolve the Airflow metadata connection URI at runtime."""

import sys
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[2]

password = (
    (ROOT / ".secrets" / "energygrid-airflow-password")
    .read_text(encoding="utf-8")
    .strip()
)

if not password:
    raise RuntimeError("Airflow database password is empty.")

uri = (
    "postgresql+psycopg2://"
    "energygrid_airflow_app:"
    f"{quote(password, safe='')}"
    "@127.0.0.1:55480/energygrid_airflow"
)

sys.stdout.write(uri)
