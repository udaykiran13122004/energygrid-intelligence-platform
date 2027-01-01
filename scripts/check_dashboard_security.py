"""Enforce the narrowly scoped dashboard security exception."""

import argparse
import json
from datetime import UTC, date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

POLICY_FILE = ROOT / "config/dashboard-security-exception.json"


def evaluate_security(
    report: dict,
    policy: dict,
    scope: str,
    today: date,
) -> bool:
    if scope not in {"local", "ci"}:
        print("FAIL: Unsupported deployment scope")
        return False

    expected = {
        "exception_id": "EG-SEC-001",
        "package": "pillow",
        "version": "13.0.0",
        "vulnerability": "CVE-2026-137940",
        "status": "accepted_unresolved",
        "approved_on": "2027-01-01",
        "expires_on": "2027-01-31",
    }

    for key, value in expected.items():
        if policy.get(key) != value:
            raise ValueError("Unexpected exception policy")

    if policy.get("public_deployment_allowed") is not False:
        raise ValueError("Public deployment must remain blocked")

    if policy.get("allowed_scopes") != ["local", "ci"]:
        raise ValueError("Unexpected exception scopes")

    approved = date.fromisoformat(policy["approved_on"])
    expires = date.fromisoformat(policy["expires_on"])

    dependencies = report["dependencies"]

    if not isinstance(dependencies, list) or not dependencies:
        raise ValueError("Invalid dependency inventory")

    fixes = report["fixes"]

    if fixes != []:
        raise ValueError("Expected an unmodified audit report")

    accepted = 0
    blocked = 0
    inventory = set()

    for dependency in dependencies:
        name = dependency["name"]
        version = dependency["version"]
        vulnerabilities = dependency["vulns"]

        if not isinstance(name, str) or not name:
            raise ValueError("Invalid dependency name")

        if not isinstance(version, str) or not version:
            raise ValueError("Invalid dependency version")

        if not isinstance(vulnerabilities, list):
            raise TypeError("Invalid vulnerability inventory")

        identity = name.lower()

        if identity in inventory:
            raise ValueError("Duplicate dependency inventory")

        inventory.add(identity)

        for vulnerability in vulnerabilities:
            identifier = vulnerability["id"]
            fix_versions = vulnerability["fix_versions"]

            if not isinstance(identifier, str) or not identifier:
                raise ValueError("Invalid vulnerability identifier")

            if not isinstance(fix_versions, list):
                raise TypeError("Invalid fix inventory")

            permitted = (
                identity == policy["package"]
                and version == policy["version"]
                and identifier == policy["vulnerability"]
                and approved <= today < expires
                and not fix_versions
            )

            if permitted:
                accepted += 1
                print("ACCEPTED UNRESOLVED: EG-SEC-001 / CVE-2026-137940")
            else:
                blocked += 1
                print("FAIL: Unapproved vulnerability detected")

    if not {"pillow", "streamlit"} <= inventory:
        raise ValueError("Incomplete dashboard dependency inventory")

    if accepted > 1:
        raise ValueError("Duplicate exception findings")

    print("Accepted unresolved vulnerabilities:", accepted)
    print("Blocking vulnerabilities:", blocked)

    if blocked:
        return False

    print("SECURITY POLICY: PASSED")

    return True


def main() -> int:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--report",
        required=True,
        type=Path,
    )

    parser.add_argument(
        "--scope",
        required=True,
        choices=("local", "ci", "production"),
    )

    args = parser.parse_args()

    try:
        report = json.loads(args.report.read_text(encoding="utf-8"))

        policy = json.loads(POLICY_FILE.read_text(encoding="utf-8"))

        passed = evaluate_security(
            report,
            policy,
            args.scope,
            datetime.now(UTC).date(),
        )

    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
    ):
        print("SECURITY POLICY: INVALID REPORT OR POLICY")
        return 1

    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
