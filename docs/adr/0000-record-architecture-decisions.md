# 0000. Record architecture decisions

- Status: accepted
- Date: 2026-12-16

## Context

Phase 2 took many decisions in conversation, in the design doc
(`docs/superpowers/specs/2026-12-15-phase2-smart-data-models-design.md`) and during implementation.
They need a short, stable record that explains *why* the system is the way it is.

## Decision

Record each architecturally significant decision as an ADR in `docs/adr/`, numbered `NNNN-title.md`,
with the sections Status, Context, Decision and Consequences (Michael Nygard's format).
An ADR is never rewritten after it is accepted: a later decision supersedes it with a new ADR,
and the old one gets `Status: superseded by NNNN`.

## Consequences

The design doc stays the full specification; ADRs are the short "why" index that points into it.
