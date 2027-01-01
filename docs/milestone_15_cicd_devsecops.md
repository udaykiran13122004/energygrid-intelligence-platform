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
in GitHub Actions was subsequently verified.

## Automated testing and coverage

Coverage.py 7.18.1 is pinned in requirements-dev.txt.
The shared .coveragerc enables branch measurement and
relative file paths across application modules under src/.

The automated coverage gate independently evaluates
statement, branch and combined coverage.

| Metric | Unit minimum | Full minimum |
| --- | ---: | ---: |
| Statement | 55% | 64% |
| Branch | 47% | 59% |
| Combined | 53% | 63% |

### Local validation evidence

- Total automated tests: 658.
- Unit execution: 593 passed, 65 expected integration skips.
- Full PostgreSQL-enabled execution: 658 passed, zero skips.
- Dedicated coverage gate regression tests: 16 passed.
- Unit statement coverage: 55.58%.
- Unit branch coverage: 47.97%.
- Unit combined coverage: 53.42%.
- Full statement coverage: 64.77%.
- Full branch coverage: 59.74%.
- Full combined coverage: 63.35%.

### Continuous integration reports

The Python Unit Tests job measures application coverage
and generates text, XML, JSON and HTML reports.

The official upload-artifact v7.0.2 action is pinned
to commit cf430e030ddbb5b0abf93d22962f4752f3646cd9.
Its Node.js 24 runtime was verified.

Reports are retained for 14 days. Generated reports
under test-results/ are excluded from Git tracking.

Gitleaks scans generated reports before artifact upload.
Uploads are blocked if the report security scan fails.
The raw coverage database is not uploaded.

Test failures and coverage regressions fail the CI job.
Available reports may still be uploaded after failures
when the security scan succeeds.

### Coverage limitations

Coverage measures application code under src/.
Standalone scripts, notebooks and DAG definitions
are outside this measurement scope.

Separate subprocess execution is not automatically
included in the coverage measurement.

Initial thresholds are regression safeguards,
not claims of complete application test coverage.

GitHub-hosted execution and coverage artifact download
were successfully verified in workflow run #4.

## PostgreSQL integration testing in CI

The PostgreSQL Integration Tests job provisions an isolated
PostgreSQL 17 container on a GitHub-hosted runner.

The PostgreSQL image is pinned by SHA-256 digest.
Temporary credentials are randomly generated, masked in
GitHub logs and stored in restricted password files.

The container uses temporary memory-backed database storage
and binds port 55480 to the runner loopback interface.

The reusable scripts/bootstrap_ci_postgres.sh script
initializes both required databases and applies the
existing migrations in dependency order.

### Bootstrap validation

- Four registered schema migrations.
- Three application schemas.
- Twenty application tables.
- Eleven application access validation checks.
- Thirteen SQL lifecycle validation checks.
- Zero remaining lifecycle validation fixture records.
- Restricted application role and append-only audit permissions.

A fresh isolated local database rehearsal passed all
bootstrap, permission and lifecycle validation checks.

### Integration regression validation

The CI job enables PostgreSQL integration tests and
targets energygrid_ops_test.

The job requires at least 658 discovered tests and
a successful unittest summary without skipped tests.

Latest local regression evidence:

- Tests passed: 658.
- Statement coverage: 64.77%.
- Branch coverage: 59.74%.
- Combined coverage: 63.35%.
- Known main-environment dependency vulnerabilities: zero.
- New Python lint regressions: zero.

Full coverage thresholds are independently enforced.

### Integration report publication

The integration artifact is named
energygrid-integration-test-coverage.

It contains test execution logs and text, XML, JSON
and HTML coverage reports with a 14-day retention period.

Generated reports are scanned for secrets before upload.
The raw coverage database is excluded from publication.

A cleanup step attempts to remove the temporary container
and generated credential files even after job failures.

### Safety and verification scope

The bootstrap rejects ordinary local execution and
self-hosted runner environments.

No existing operational database or persistent local
Docker volume is used by the GitHub-hosted job.

Local database rehearsal, workflow syntax and regression
validation have passed. Execution of the complete new
job on GitHub-hosted infrastructure passed in run #6
after investigation test fixtures were isolated.

## Implementation status

All eight CI/CD implementation phases have been validated.
Final milestone integration requires a successful pull
request, approved merge and post-merge verification.

No production deployment is claimed at this stage.

## dbt project validation in CI

The dbt validation job provides credential-isolated
project parsing and dependency graph validation without
requiring access to the Snowflake warehouse.

### Runtime and dependency security

- Dedicated Python 3.12.16 runtime.
- dbt Core 1.12.8 and Snowflake adapter 1.12.6.
- All 65 installed dependencies match the pinned lock.
- Dependency auditing uses separate pip-audit tooling.
- Local audit reported no known vulnerabilities.

### Manifest validation

The reusable scripts are:

- scripts/run_dbt_ci.sh
- scripts/check_dbt_manifest.py
- tests/test_dbt_manifest.py

The runner creates a temporary synthetic profile,
clears inherited environment variables for dbt parsing,
and validates committed project files.

The manifest quality gate verifies project identity,
resource count thresholds, dependency integrity,
parent-child consistency and circular dependencies.

Local validation inventory:

| Resource | Count |
|---|---:|
| Models | 52 |
| Views | 37 |
| Tables | 11 |
| Incremental models | 4 |
| Sources | 12 |
| Snapshots | 2 |
| Analyses | 5 |
| Generic tests | 473 |
| Singular tests | 37 |
| Total dbt test definitions | 510 |
| Active graph resources | 581 |
| Dependency edges | 716 |

Two intentional SCD validation fixtures remain disabled
during the default CI parse.

Fifteen Python regression tests verify manifest
validation and rejection of invalid configurations.

### CI artifacts

The dbt-validation job publishes the
energygrid-dbt-validation artifact after successful
validation and secret scanning.

The artifact contains:

- dbt-parse.log
- manifest.json
- manifest-summary.json
- manifest-validation.log

Artifact retention is 14 days.

### Validation boundaries

Parsing validates project structure and metadata.
It does not execute models or data quality tests
against Snowflake.

Credential isolation is not operating-system
network sandboxing.

Dependency auditing reports known vulnerabilities
at audit time and does not guarantee absolute security.

GitHub-hosted dbt verification passed in workflow run #7.

Local full Python regression: 673 tests passed without skips.

## Airflow DAG validation in CI

The seventh CI job validates Apache Airflow orchestration
definitions in an isolated Python environment.

### Runtime and dependency controls

- Python 3.14.4.
- Apache Airflow 3.4.1.
- 139 pinned runtime dependencies.
- Exact installed dependency inventory verification.
- pip compatibility and vulnerability checks.
- Packaging tools managed separately.

### DAG validation contract

- Six expected DAGs.
- Twenty-two expected tasks.
- Sixteen expected dependency edges.
- Zero DAG import errors.
- Exact DAG and task inventory validation.
- Upstream and downstream dependency validation.
- Circular dependency rejection.
- Operator, retry and execution timeout validation.
- Catchup and concurrency policy validation.

### Regression evidence

- Sixteen dedicated Airflow validator tests.
- 689 Python tests passed with integration enabled.
- Zero skipped integration tests.
- Full coverage thresholds enforced.
- Python quality and workflow syntax checks passed.

### CI evidence and security

The workflow generates a DAG inventory JSON report and
a validation log. Reports undergo secret detection before
publication as the energygrid-airflow-validation artifact.

Artifact retention is 14 days.

### Execution boundaries

The validation imports DAG definitions and checks their
orchestration contracts. It does not trigger DAG runs,
execute pipeline tasks or deploy production infrastructure.

Remote Airflow CI validation passed in workflow run #8.

## Phase 15.7 - Release and Deployment Automation

### Implemented capabilities

- Deterministic release archives generated from committed Git source.
- Stable and release-candidate version validation.
- SHA-256 artifact integrity verification.
- Machine-readable release manifests and checksum inventories.
- Safe archive inspection and extraction.
- Deployment runtime and dependency validation.
- Private deployment directory and storage validation.
- Read-only PostgreSQL deployment preflight.
- Explicit deployment approval.
- Exclusive deployment locking.
- Atomic deployment state replacement.
- Staged runtime and secret detection checks.
- Verified rollback to the recorded previous release.
- Rejection of corrupted release artifacts.
- Preservation of deployment state after failed operations.

### Local validation evidence

| Metric | Result |
|---|---:|
| Complete regression suite | 733 passed |
| Failed tests | 0 |
| Skipped tests | 0 |
| Statement coverage | 64.77% |
| Branch coverage | 59.74% |
| Combined coverage | 63.35% |
| Python files validated | 174 |
| New lint findings | 0 |
| Known dependency vulnerabilities | 0 |
| Detected secrets in scanned paths | 0 |

### Deployment rehearsal

The isolated deployment rehearsal demonstrated:

1. Rejection of deployment without explicit approval.
2. Initial deployment of version 0.15.0-rc.1.
3. Upgrade to version 0.15.0-rc.2.
4. Rejection of a deliberately corrupted release.
5. Preservation of deployment state after failure.
6. Rejection of concurrent deployment operations.
7. Rollback to version 0.15.0-rc.1.
8. Preservation of the original PostgreSQL environment.

### Continuous integration

The Release and Deployment Validation job depends on
all seven existing CI jobs.

It provisions a disposable PostgreSQL environment,
builds reproducible release candidates, verifies artifact
integrity, rehearses deployment and rollback, scans
release outputs, and uploads verified artifacts.

The integration regression gate requires at least
733 tests with no failures or skipped tests.

Remote execution of the eighth CI job passed at
implementation commit cc380e8.

### Scope and limitations

- Deployment is an isolated filesystem rehearsal,
  not a production cloud deployment.
- Both release candidates package the same source commit.
- Checksums provide integrity verification, not digital
  signatures or independent publisher authentication.
- Deployment state replacement is atomic, but complete
  crash recovery and power-loss durability are not claimed.
- Database migrations and database rollback are not
  performed by the deployment manager.
- Coverage is measured for application code under src/.
- The existing Ruff baseline retains 111 reviewed findings.
- CI database cleanup assumes a fresh GitHub-hosted runner.


## Phase 15.8 - Quality Gates and Branch Protection

### Main branch governance

The EnergyGrid Main Branch Protection ruleset is active.

- Pull requests required before merging.
- Direct updates subject to branch protection.
- Branch deletion restricted.
- Force pushes blocked.
- Branches required to be up to date before merging.
- Eight required status checks from GitHub Actions.
- No configured bypass actors.
- Zero mandatory reviewer approvals for the solo-maintainer workflow.

### Required CI checks

1. Python Unit Tests.
2. PostgreSQL Integration Tests.
3. Python Code Quality.
4. Secret Detection.
5. Python Dependency Security.
6. dbt Project Validation.
7. Airflow DAG Validation.
8. Release and Deployment Validation.

### Controlled failure demonstration

A temporary branch, cicd/quality-gate-demonstration,
introduced one intentionally failing Python test.

Demonstration commit: a411188.

GitHub Actions workflow run #10:

https://github.com/udaykiran13122004/energygrid-intelligence-platform/actions/runs/53109310662

The workflow produced the expected results:

- Python Unit Tests failed.
- PostgreSQL Integration Tests failed.
- Five independent validation jobs passed.
- Release and Deployment Validation was skipped.

Temporary pull request #10:

https://github.com/udaykiran13122004/energygrid-intelligence-platform/pull/10

Both push and pull request workflows completed with
four failed, two skipped and ten successful checks.

GitHub disabled the merge button because required
status checks were unsuccessful.

The demonstration pull request was closed without
merging. Its temporary local and remote branches
were removed, and the intentional failure was
excluded from the milestone implementation.

Implementation commit cc380e8 was preserved.

### Final validation summary

| Control | Result |
|---|---|
| Full local regression suite | 733 tests passed |
| Required CI checks | 8 configured |
| Branch protection | Active |
| Controlled failure detection | Verified |
| Release dependency gating | Verified |
| Merge blocking | Verified |
| Demonstration cleanup | Verified |
| Production cloud deployment | Outside current scope |

The milestone is ready for its final integration
pull request and post-merge verification.
