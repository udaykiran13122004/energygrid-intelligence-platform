"""Read-only runtime and database smoke checks."""

import argparse
import sys


def validate_runtime():

    import psycopg
    import confluent_kafka

    from azure.storage.blob import BlobServiceClient
    from importlib.metadata import version

    print("===== ENERGYGRID PROJECT RUNTIME =====")

    print("Python:", sys.version.split()[0])
    print("Interpreter:", sys.executable)
    print("Psycopg:", psycopg.__version__)
    print("Kafka client:", version("confluent-kafka"))

    print("PASSED: Azure Blob Storage client import")
    print("PASSED: Project dependency imports")

    print("RUNTIME VALIDATION: PASSED")


def validate_database():

    from src.operations.config import OpsDatabaseConfig
    from src.operations.db import OpsDatabase

    config = OpsDatabaseConfig.from_env({})

    db = OpsDatabase(config)

    health = db.healthcheck()

    print("===== OPERATIONAL DATABASE HEALTH =====")

    for key, value in health.items():

        print(f"{key}: {value}")

    expected = {
        "database_name": "energygrid_ops",
        "database_user": "energygrid_ops_app",
        "timezone": "UTC",
        "connectivity": 1,
    }

    for key, value in expected.items():

        if health.get(key) != value:

            raise RuntimeError(
                f"Database validation failed: {key}"
            )

    with db.transaction() as conn:

        result = conn.execute("""
            SELECT COUNT(*) AS total
            FROM information_schema.tables
            WHERE table_schema = 'ops'
              AND table_type = 'BASE TABLE'
        """).fetchone()

        table_count = result["total"]

    if table_count != 8:

        raise RuntimeError(
            "Unexpected operational table count."
        )

    print("Operational tables:", table_count)

    print("PASSED: Application account connectivity")
    print("PASSED: UTC timezone")
    print("PASSED: Operational schema integrity")

    print("DATABASE VALIDATION: PASSED")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "check",
        choices=["runtime", "database"]
    )

    args = parser.parse_args()

    if args.check == "runtime":

        validate_runtime()

    else:

        validate_database()


if __name__ == "__main__":

    main()
