# Contributing to EnergyGrid

Thank you for your interest in the EnergyGrid Intelligence Platform.

## Development Principles

- Preserve data correctness and reproducibility.
- Maintain clear data contracts and lineage.
- Prefer least-privilege access.
- Keep operational and demonstration environments isolated.
- Document engineering decisions and implementation limitations.
- Never commit credentials or private datasets.

## Contribution Workflow

1. Fork the repository or create an appropriate feature branch.
2. Review the relevant architecture and milestone documentation.
3. Implement a focused, clearly scoped change.
4. Add or update automated tests.
5. Run applicable local validation checks.
6. Update documentation when behavior changes.
7. Submit a pull request explaining the change and its evidence.

## Local Validation

Run the applicable checks from the repository root:

    python scripts/check_python_quality.py
    python -m unittest discover -s tests -v
    git diff --check

PostgreSQL integration tests require an isolated test database.
Dashboard, dbt and Airflow validation use their dedicated runtimes.

Consult the milestone documentation before executing
integration workflows or cloud workloads.

## Pull Request Requirements

- Relevant tests pass.
- No new lint regressions.
- No exposed credentials or secrets.
- No unexplained dependency changes.
- Documentation accurately describes implementation behavior.
- Required GitHub Actions checks pass before merging.

Do not bypass branch protection or modify historical
validation evidence without documenting the reason.

## Security Issues

Follow [SECURITY.md](SECURITY.md) for vulnerability reporting.

## Licensing

Contributions must be compatible with the repository license.
Only submit material that you have permission to contribute.
Third-party materials retain their applicable license terms.
