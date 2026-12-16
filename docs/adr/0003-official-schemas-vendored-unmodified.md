# 0003. Validate with the official schemas, vendored and never edited

- Status: accepted
- Date: 2026-12-15

## Context

The official `schema.json` files `$ref` shared commons (`common-schema.json`, `Environment-schema.json`)
by URL. Letting NiFi download them at runtime needs internet and gives unpinned versions; the
`Environment-schema.json` `$id` also does not match its URL, so NiFi cannot resolve it by `$id`.

## Decision

- `sdm/fetch_sdm.py` vendors the model schemas **and the commons** from GitHub, pinned to commits, with
  SHA-256 hashes in `sdm/manifest.json` (`--verify` checks them). The files are never edited.
- `sdm/bundle.py` builds, at setup time, one self-contained schema per model: the unmodified documents
  are embedded under `$defs` and the `$ref` targets are rewritten to local pointers.
  A unit test proves the bundle gives the same verdicts as the originals.
- No range or plausibility rules of our own: a value is valid exactly when the official schema says so.

## Consequences

- Offline, reproducible validation that is the same for every participant.
- Updating a model is an explicit step (re-pin, re-fetch, review the diff).
- Implausible but schema-valid values (e.g. a negative stock) reach the curated topic.
