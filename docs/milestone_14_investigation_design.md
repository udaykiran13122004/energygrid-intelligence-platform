# Milestone 14 - Agentic AI Investigation Design

## Objective

Investigate real EnergyGrid operational incidents through
bounded agent workflows, structured evidence retrieval,
root cause analysis and recovery recommendations.

## Agent Architecture

1. Investigation orchestrator
2. Operational evidence agent
3. Data quality investigation agent
4. Warehouse and dbt evidence agent
5. Root cause analysis agent
6. Recovery recommendation agent

Evidence retrieval is performed using deterministic tools.
Language model synthesis is performed through a provider-independent
interface with structured output validation.

## Evidence Sources

- PostgreSQL operational pipeline metadata
- Pipeline task attempts and checkpoints
- Monitoring evaluations and incident events
- Verified Snowflake monitoring snapshots
- Verified dbt execution artifacts

Each evidence item must have an identifier, source,
collection timestamp and provenance information.

## Safety Boundaries

- No arbitrary SQL generated or executed by the model
- No direct shell execution by AI agents
- No unrestricted filesystem access
- No automated production data modification
- No automatic pipeline restart or checkpoint advancement
- Read-only source evidence retrieval
- Investigation outputs persisted separately
- Bounded tool calls and model requests
- No credentials included in model prompts
- External evidence treated as untrusted data

## Investigation Output

Each report must distinguish:

- Directly verified observations
- Evidence-supported hypotheses
- Missing or insufficient evidence
- Recommended diagnostic actions
- Actions requiring human approval

All material claims must reference collected evidence.

## Validation Strategy

- Deterministic provider fixtures for regression tests
- Real language model validation
- Real incident investigation
- Invalid model output rejection
- Unsupported evidence reference rejection
- Prompt injection resistance
- Investigation replay and persistence verification

## Initial Investigation Target

Incident ID: 4f140b1c-dc8c-4549-b70f-7a6843ef1b1c

Rule: operations.energygrid_incremental_pipeline.manual.execution_seconds

The manual incremental run exceeded its provisional
runtime threshold. The investigation must establish
what is known without assuming a worker failure or
authorizing unsafe recovery.
