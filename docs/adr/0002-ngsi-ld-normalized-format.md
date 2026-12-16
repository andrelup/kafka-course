# 0002. Publish NGSI-LD normalized entities

- Status: accepted
- Date: 2026-12-15

## Context

Smart Data Models come in key-values form (plain attributes) and NGSI-LD normalized form
(`Property` / `Relationship` / `GeoProperty` with `value`, `unitCode`, `observedAt`, `@context`).

## Decision

The curated topics carry the **normalized** form, with `@context` = the model repo's `context.jsonld`
at the pinned commit plus the NGSI-LD v1.8 core context. Units go in `unitCode` (UN/CEFACT), and
measured attributes carry `observedAt`.

## Consequences

Messages are ready for an NGSI-LD context broker and keep units and observation times explicit.
Validation happens on the key-values form, because that is what the official schemas describe (ADR 0004).
