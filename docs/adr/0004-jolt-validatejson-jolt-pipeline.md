# 0004. Map with Jolt, validate with ValidateJson, normalise with Jolt

- Status: accepted
- Date: 2026-12-15

## Context

The mapping must stay visible in NiFi (the repo is for learning NiFi) and validation must be exactly
the official one. Alternatives considered: our own schemas for the normalized form (not official),
one Python processor per source (hides the logic), validating in a separate consumer (needs a third topic).

## Decision

Each source runs: **Jolt 1** (source → SDM key-values) → **ValidateJson** with the bundled official
schema (draft 2020-12) → **Jolt 2** (key-values → NGSI-LD normalized) → PublishKafka keyed by the entity id.
Each branch validates against a fixed schema for its model (the schema's `type` enum rejects a mismatched type).
Flows are built in code by `nifi/setup_flows.py` with shared builders in `nifi/nifi_api.py`; the Phase 1
NiFi groups were deleted.

## Consequences

Two Jolt specs per model, but every step is inspectable in the NiFi UI and the verdict is the official one.
