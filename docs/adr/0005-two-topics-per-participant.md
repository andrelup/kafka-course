# 0005. Two topics per participant: curated and cuarentena

- Status: accepted
- Date: 2026-12-15

## Context

Phase 1 had one topic per source. Bad data (a faulty sensor, malformed JSON, an unknown device) must
not be lost: it is needed for analysis and troubleshooting.

## Decision

Each participant publishes only to:

- `<participant>.curated`: every entity that could be mapped and passed official validation.
- `<participant>.cuarentena`: every input that could not, with headers `quarantine.reason`
  (`invalid-json`, `unknown-device`, `mapping-failed`, `sdm-invalid`), `quarantine.errors`,
  `quarantine.source`, `quarantine.model` (when known), `quarantine.entity`, `quarantine.at`.

Every failure relationship in NiFi is routed to the quarantine, and routes are mutually exclusive:
each entity ends up in exactly one topic and an input with no derivable entity is quarantined once.
The inventory source is quarantined per item, so one bad warehouse entry does not block the others.
Kafka Connect writes one file per topic (`<p>.curated.jsonl`, `<p>.cuarentena.log`).

## Consequences

Consumers read one topic per participant. A snapshot source (inventory) re-quarantines the same bad item
on every snapshot until it is fixed.
