"""Resolve the Airflow metadata connection URI at runtime."""

from pathlib import Path
from urllib.parse import quote
import sys


ROOT = Path(__file__).resolve().parents[2]

password = (
    ROOT / ".secrets" / "energygrid-airflow-password"
).read_text(encoding="utf-8").strip()

if not password:

    raise RuntimeError("Airflow database password is empty.")

uri = (
    "postgresql+psycopg2://"
    "energygrid_airflow_app:"
    f"{quote(password, safe='')}"
    "@127.0.0.1:55432/energygrid_airflow"
)

sys.stdout.write(uri)
