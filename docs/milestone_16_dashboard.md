# Milestone 16 - Dashboard and Platform Showcase

## Objective

Provide read-only analytical and operational intelligence
through a secure, locally validated dashboard.

## Runtime

- Python 3.14.4
- Streamlit 1.69.0
- Plotly 7.3.0
- Pandas 3.1.2
- Psycopg 3.3.11
- Snowflake Connector 5.4.0
- Isolated Python environment
- Version-pinned runtime dependencies

## Implemented Pages

1. Executive Overview.
2. Pipeline Operations.
3. Data Quality Intelligence.
4. Incident Monitoring.
5. AI Investigation Intelligence.
6. Platform Health.
7. Energy Analytics Intelligence.

## Database Architecture

PostgreSQL supplies operational, monitoring and
investigation metadata.

Snowflake supplies validated analytical marts.

Dedicated dashboard identities provide read-only
access. PostgreSQL transactions are read-only.

Snowflake authentication uses an encrypted RSA
private key stored outside Git.

The dashboard uses bounded queries, parameterized
filters and sanitized connectivity errors.

## Environment Isolation

| Mode | Database | Port |
|---|---|---:|
| Operational | energygrid_ops | 8501 |
| Demonstration | energygrid_ops_test | 8502 |

Separate local processes isolate PostgreSQL
environments and application caches.

Snowflake analytical datasets are shared.

The demonstration environment is explicitly labeled
and contains both controlled fixtures and live-source
investigation evidence.

## Launch Commands

After provisioning the isolated runtime and database
credentials, execute:

~~~bash
bash infra/dashboard/dashboard.sh operational
~~~

For the separate demonstration environment:

~~~bash
bash infra/dashboard/dashboard.sh demo
~~~

Both processes bind to localhost only.

The Snowflake account configuration can be supplied
through ENERGYGRID_DASHBOARD_SNOWFLAKE_ACCOUNT or
the protected local account configuration file.

See [dashboard configuration example](../infra/dashboard/.env.example).

## Demonstration Evidence

Validation date: 2027-01-01.

### Operational Environment

| Metric | Observed result |
|---|---:|
| Pipeline runs | 5 |
| Recorded quality checks | 15 |
| Monitoring incidents | 0 |
| Investigation cases | 0 |

### Demonstration Environment

| Metric | Observed result |
|---|---:|
| Pipeline runs | 5 |
| Recorded quality checks | 4 |
| Enabled monitoring rule versions | 772 |
| Monitoring evaluations | 1,007 |
| Metric samples | 1,293 |
| Recorded incidents | 141 |
| Active incidents | 71 |
| Resolved incidents | 70 |
| Critical active incidents | 0 |
| Generated alerts | 155 |
| Investigation cases | 5 |
| Successful investigations | 2 |
| Failed investigations | 3 |
| Recorded model calls | 10 |
| Evidence items | 35 |
| Generated reports | 2 |

These are point-in-time test-environment counts,
not production incident statistics.

### Live AI Investigation

Provider: Ollama.

Model: qwen2.5:3b.

The live investigation evaluated an operational
execution-duration warning.

The case completed successfully with seven evidence
items, two tool calls and two model calls.

The generated report included observations,
a low-confidence hypothesis and recommendations
requiring human approval.

The hypothesis was not established as a confirmed
root cause. Earlier validation failures remain visible.

The incident remained open. No autonomous recovery
action was executed.

### Analytical Verification

Both dashboard modes displayed identical CISO
Snowflake demand metrics for the selected dataset
and historical date range.

| Metric | Result |
|---|---:|
| Daily observations | 732 |
| Complete days | 723 |
| Incomplete days | 9 |
| Day completeness | 98.77% |
| Complete-day energy | 443,744.21 GWh |
| Observed peak demand | 47,571 MW |
| Recorded-hour coverage | 99.32% |

### Platform Health

PostgreSQL 17.12 connectivity and read-only session
identity were verified through the dashboard.

The dashboard does not establish continuous health
of every upstream platform component.

## Automated Validation

Dashboard tests cover query contracts, credential
handling, navigation, populated and empty pages,
environment isolation and sanitized error handling.

The dashboard CI job validates its dependency
inventory, automated tests, coverage and security.

Dashboard coverage thresholds:

| Coverage measure | Minimum |
|---|---:|
| Statements | 80% |
| Branches | 65% |
| Combined | 77% |

### Final Local Regression Results

Validation date: 2027-01-01.

| Validation | Result |
|---|---:|
| Core unit tests passed | 698 |
| Integration tests excluded from unit-only run | 65 |
| Full core regression tests passed | 763 |
| Dashboard tests passed | 54 |
| Total distinct automated tests passed | 817 |
| Full regression failures | 0 |
| Full regression skipped tests | 0 |
| Core full statement coverage | 64.77% |
| Core full branch coverage | 59.74% |
| Core full combined coverage | 63.35% |
| Dashboard statement coverage | 80.78% |
| Dashboard branch coverage | 67.35% |
| Dashboard combined coverage | 78.53% |
| Python files quality-validated | 198 |
| New lint findings | 0 |
| Existing baseline lint findings | 111 |
| Dashboard dependencies audited | 66 |
| Accepted unresolved vulnerabilities | 1 |
| Blocking vulnerabilities | 0 |
| Detected secret leaks | 0 |

All configured local quality gates passed.

Both dashboard health endpoints responded successfully.
PostgreSQL remained healthy.

Hosted CI validation completed successfully on main.

## Security Exception

| Property | Value |
|---|---|
| Exception | EG-SEC-001 |
| Package | Pillow 13.0.0 |
| Vulnerability | CVE-2026-137940 |
| Advisory | GHSA-rr9w-vmjp-9cg9 |
| Status | Accepted, unresolved |
| Allowed environments | Local development and CI |
| Expiration | 2027-01-31 UTC |
| Public deployment | Prohibited |

The vulnerability affects specific ImageMath integer
division and modulo operations.

No released fix was identified during the original
security investigation.

Compensating controls include localhost binding,
no untrusted image uploads, no direct ImageMath
operations in dashboard code, read-only credentials
and continued dependency scanning.

These controls do not prove that vulnerable
dependency code is unreachable.

The complete dependency audit is retained.
Unexpected vulnerabilities, available fixes or
an expired exception block the security gate.

See [versioned security policy](../config/dashboard-security-exception.json).

## Implementation Status

- Dashboard runtime: Complete.
- PostgreSQL connectivity: Validated.
- Snowflake connectivity: Validated.
- Seven dashboard pages: Implemented.
- Environment separation: Demonstrated.
- Live AI investigation: Validated.
- Local dashboard demonstration: Complete.
- Final local regression testing: Passed.
- Hosted CI validation: Complete (9 jobs passed).
- Portfolio documentation and visual showcase completed. Official release artifacts are distributed through GitHub Releases.

## Related Documentation

- [Implemented Architecture](implemented_architecture.md)
- [AI Investigation](milestone_14_investigation_design.md)
- [CI/CD and DevSecOps](milestone_15_cicd_devsecops.md)

## Visual Showcase

Explore the [complete dashboard screenshot gallery](dashboard_showcase.md), covering all seven dashboard modules and hosted CI/CD validation evidence.
