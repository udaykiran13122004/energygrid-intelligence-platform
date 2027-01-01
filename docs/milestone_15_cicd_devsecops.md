# Milestone 15 - CI/CD and DevSecOps

## Objective

Establish automated quality, security, testing,
and release validation for the EnergyGrid
Intelligence Platform.

## CI architecture

The workflow is defined in `.github/workflows/ci.yml`.

| Job | Responsibility |
| --- | --- |
| Python Unit Tests | Application correctness |
| Python Code Quality | Static analysis and formatting |
| Secret Detection | Git history and source scanning |
| Python Dependency Security | Known vulnerability detection |

The four jobs run independently on Ubuntu runners.

Workflow triggers include pushes to main and
CI/CD branches, pull requests targeting main,
and manual dispatch.

## Security controls

- Read-only GitHub workflow permissions.
- Commit-SHA-pinned GitHub Actions.
- Checkout credential persistence disabled.
- Gitleaks 8.30.1 with SHA-256 binary verification.
- Redacted Git history and source secret scans.
- pip-audit 2.10.1 vulnerability checks.
- pip 26.3.1 in the dependency security job.
- No production credentials required for current CI jobs.

## Python quality standards

Ruff 0.17.8 provides centralized linting
and formatting through `ruff.toml`.

The quality configuration targets Python 3.12
syntax compatibility. The main application
environment uses Python 3.14.4.

The custom quality gate is implemented in
`scripts/check_python_quality.py`.

The gate enforces:

- Selected correctness and security rules.
- Consistent Python formatting.
- Detection of new lint findings.
- Detection of increased finding occurrences.
- Detection of unused lint suppressions.

## Controlled technical debt

`config/ruff-baseline.json` records existing
lint findings using SHA-256 fingerprints.

Baseline version 2 contains 111 occurrences
across 104 fingerprint entries.

Raw source lines and diagnostic messages
are not stored in the baseline.

Resolved findings must not conceal new findings.
Baseline increases require explicit review.

Existing baseline findings do not establish
that affected code is free from security risk.

## Local validation commands

Install development dependencies:

    python -m pip install -r requirements-dev.txt

Run the Python quality gate:

    python scripts/check_python_quality.py

Run unit tests:

    ENERGYGRID_OPS_RUN_INTEGRATION=0 python -m unittest discover -s tests -v

Audit installed dependencies:

    python -m pip check
    python -m pip_audit --local --strict

Validate GitHub Actions syntax:

    actionlint .github/workflows/ci.yml

## Phase 15.2 local validation evidence

| Metric | Result |
| --- | ---: |
| Tests discovered | 642 |
| Passing unit tests | 577 |
| Integration tests skipped | 65 |
| Test failures | 0 |
| Python files formatted | 163 |
| Consolidated lint baseline before remediation | 495 |
| Remaining lint findings | 111 |
| New lint regressions | 0 |
| Git commits security scanned | 27 |
| Source files security scanned | 405 |
| Detected secrets | 0 |
| Known main-environment vulnerabilities | 0 |

These results describe the validated local
environment at the Phase 15.2 checkpoint.
They do not guarantee future scan results.


## Full local integration regression validation

| Metric | Result |
| --- | ---: |
| Total tests executed | 642 |
| Unit tests passed | 577 |
| PostgreSQL integration tests passed | 65 |
| Skipped tests | 0 |
| Failures | 0 |
| Errors | 0 |
| Execution time | 10.797 seconds |
| New lint regressions | 0 |

The full regression suite passed against the
energygrid_ops_test database on PostgreSQL 17.

This validates the existing local integration
environment. Automated PostgreSQL provisioning
in GitHub Actions remains pending.

## Remaining implementation

- Remote execution of all four CI jobs.
- Automated coverage reporting.
- PostgreSQL integration testing in CI.
- Separate dbt dependency auditing and validation.
- Separate Airflow dependency auditing and validation.
- Release artifact and deployment validation.
- Failure-path verification.
- Branch protection review and milestone merge.

No production deployment is claimed at this stage.
