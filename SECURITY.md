# Security Policy

## Project Scope

EnergyGrid is an independent data engineering portfolio platform.
It is intended for learning, technical evaluation and controlled
local demonstrations.

It is not approved for public production deployment.

## Supported Versions

The initial v1.0.0 release is the intended baseline for security review.
No commercial support or guaranteed maintenance SLA is provided.

## Reporting a Vulnerability

Contact the repository maintainer privately through GitHub.
Use private vulnerability reporting if enabled.

Do not publish credentials, private keys, sensitive logs,
database contents or exploit details in public issues.

Include the affected component, version, reproduction steps,
potential impact and suggested remediation where available.

## Security Controls

- Least-privilege database service accounts.
- Read-only dashboard database connections.
- Encrypted Snowflake private-key authentication.
- Localhost-bound dashboard services.
- Environment-based configuration and ignored secret files.
- Parameterized SQL and validated query inputs.
- Automated dependency auditing and secret detection.
- Human approval for AI-generated recovery recommendations.
- Isolated operational and demonstration environments.

## Known Security Exception

Exception EG-SEC-001 covers Pillow 13.0.0 and
CVE-2026-137940.

This is an unresolved, temporary exception restricted
to local development and CI validation.

The exception expires on January 31, 2027 (UTC).
Public production deployment is prohibited under this exception.

See the [versioned security policy](config/dashboard-security-exception.json)
for the exact scope and compensating controls.

The exception must be reassessed when a verified fix becomes available.

## Security Validation Boundaries

Passing automated security checks does not establish that the
platform is free from vulnerabilities.

Deployment rehearsals are isolated validation exercises,
not evidence of a production cloud deployment.

Never commit secrets, authentication tokens, private keys
or production database exports.
