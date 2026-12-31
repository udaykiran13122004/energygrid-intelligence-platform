"""Configuration for the EnergyGrid operational database."""

import os
from dataclasses import dataclass
from pathlib import Path
from collections.abc import Mapping


PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class OpsDatabaseConfig:

    host: str = "127.0.0.1"
    port: int = 55480
    database: str = "energygrid_ops"
    user: str = "energygrid_ops_app"

    password_file: Path = (
        PROJECT_ROOT
        / ".secrets"
        / "energygrid-ops-app-password"
    )

    connect_timeout: int = 10
    application_name: str = "energygrid-ops"
    sslmode: str = "prefer"

    def __post_init__(self):

        if not self.host.strip():
            raise ValueError("Database host cannot be empty.")

        if not 1 <= self.port <= 65535:
            raise ValueError("Invalid database port.")

        if not self.database.strip():
            raise ValueError("Database name cannot be empty.")

        if self.user != "energygrid_ops_app":
            raise ValueError(
                "Operational service must use the application account."
            )

        if self.connect_timeout <= 0:
            raise ValueError(
                "Connection timeout must be positive."
            )

        if not self.application_name.strip():
            raise ValueError(
                "Application name cannot be empty."
            )

        if self.sslmode not in {
            "disable",
            "allow",
            "prefer",
            "require",
            "verify-ca",
            "verify-full"
        }:
            raise ValueError("Invalid PostgreSQL SSL mode.")

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None
    ):

        env = os.environ if environ is None else environ

        password_file = Path(
            env.get(
                "ENERGYGRID_OPS_PASSWORD_FILE",
                str(
                    PROJECT_ROOT
                    / ".secrets"
                    / "energygrid-ops-app-password"
                )
            )
        ).expanduser()

        if not password_file.is_absolute():
            password_file = PROJECT_ROOT / password_file

        return cls(
            host=env.get(
                "ENERGYGRID_OPS_HOST",
                "127.0.0.1"
            ),
            port=int(
                env.get("ENERGYGRID_OPS_PORT", "55480")
            ),
            database=env.get(
                "ENERGYGRID_OPS_DATABASE",
                "energygrid_ops"
            ),
            password_file=password_file,
            connect_timeout=int(
                env.get("ENERGYGRID_OPS_TIMEOUT", "10")
            ),
            application_name=env.get(
                "ENERGYGRID_OPS_APPLICATION_NAME",
                "energygrid-ops"
            ),
            sslmode=env.get(
                "ENERGYGRID_OPS_SSLMODE",
                "prefer"
            )
        )

    def read_password(self):

        if not self.password_file.is_file():
            raise FileNotFoundError(
                "Operational database password file is missing."
            )

        password = self.password_file.read_text(
            encoding="utf-8"
        ).strip()

        if not password:
            raise ValueError(
                "Operational database password is empty."
            )

        return password
