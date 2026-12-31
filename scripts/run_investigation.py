"""Run one bounded M14 investigation against the test database."""

import argparse
import json
from uuid import UUID, uuid4

from src.investigation.orchestrator import InvestigationOrchestrator
from src.investigation.providers.ollama import OllamaProvider
from src.investigation.repository import InvestigationRepository
from src.operations.config import OpsDatabaseConfig
from src.operations.db import OpsDatabase


def main():
    parser = argparse.ArgumentParser(
        description="Run a bounded EnergyGrid incident investigation."
    )

    parser.add_argument("--incident-id", required=True)
    parser.add_argument("--evaluation-id", required=True)
    parser.add_argument(
        "--request-key",
        default=None,
        help="Optional idempotency key; generated uniquely when omitted.",
    )
    parser.add_argument(
        "--model",
        default="qwen2.5:3b",
    )

    args = parser.parse_args()

    incident_id = str(UUID(args.incident_id))
    evaluation_id = str(UUID(args.evaluation_id))

    config = OpsDatabaseConfig.from_env()

    # Fail closed: investigation persistence must target the test database.
    if (
        config.database != "energygrid_ops_test"
        or config.host != "127.0.0.1"
        or config.port != 55480
        or config.user != "energygrid_ops_app"
    ):
        parser.error(
            "Unsafe database configuration. "
            "Expected energygrid_ops_test on 127.0.0.1:55480 "
            "using energygrid_ops_app."
        )

    request_key = args.request_key or f"m14-manual-{uuid4()}"

    database = OpsDatabase(config)
    health = database.healthcheck()

    if (
        health["database_name"] != "energygrid_ops_test"
        or health["database_user"] != "energygrid_ops_app"
    ):
        parser.error("Database identity verification failed.")

    provider = OllamaProvider(model=args.model)
    repository = InvestigationRepository(database=database)

    orchestrator = InvestigationOrchestrator(
        provider=provider,
        repository=repository,
        provider_name="ollama",
    )

    print("===== M14 INVESTIGATION =====")
    print("Persistence database:", health["database_name"])
    print("Database user:", health["database_user"])
    print("Incident:", incident_id)
    print("Trigger evaluation:", evaluation_id)
    print("Provider: ollama")
    print("Model:", provider.model)
    print("Request key:", request_key)
    print("Tool-call budget: 2")
    print("Model-call budget: 2")
    print("Starting investigation...")

    result = orchestrator.investigate(
        incident_id=incident_id,
        trigger_evaluation_id=evaluation_id,
        request_key=request_key,
    )

    print("\n===== INVESTIGATION RESULT =====")
    print(json.dumps(result, indent=2, default=str))
    print("\nFINAL STATUS:", result["status"])


if __name__ == "__main__":
    main()
