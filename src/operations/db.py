"""Transactional database access for EnergyGrid operations."""

from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row

from src.operations.config import OpsDatabaseConfig


class OpsDatabase:

    def __init__(
        self,
        config: OpsDatabaseConfig | None = None
    ):

        self.config = (
            config
            if config is not None
            else OpsDatabaseConfig.from_env()
        )

    @contextmanager
    def transaction(self):

        with psycopg.connect(
            host=self.config.host,
            port=self.config.port,
            dbname=self.config.database,
            user=self.config.user,
            password=self.config.read_password(),
            connect_timeout=self.config.connect_timeout,
            application_name=self.config.application_name,
            sslmode=self.config.sslmode,
            options="-c timezone=UTC",
            autocommit=False,
            row_factory=dict_row
        ) as conn:

            yield conn

    def healthcheck(self):

        with self.transaction() as conn:

            result = conn.execute("""
                SELECT
                    current_database() AS database_name,
                    current_user AS database_user,
                    current_setting(
                        'server_version'
                    ) AS server_version,
                    current_setting(
                        'TimeZone'
                    ) AS timezone,
                    1 AS connectivity
            """).fetchone()

            return result
