# 0007. Participants: one NiFi group each, identity from a NiFi parameter

- Status: accepted
- Date: 2026-12-15

## Context

The system is decentralised: participants (`org-a` = organisation A, `org-b`) run the same pipeline and
must never produce colliding entities. The participant could be taken from the data or configured.

## Decision

- One NiFi instance with one process group per participant, each bound to its own Parameter Context
  (`participant.id`, ports, databases). Participants are declared in `participants.json`.
- The participant id comes **only** from the NiFi parameter, never from the payload, so a source
  cannot claim to be another participant.
- Entity ids include it: `urn:ngsi-ld:<Type>:<participant>:<local id>` (also relationship targets).
- Each participant has its own ports, ERP database and inventory database; simulators take `--participant`.

## Consequences

The same device id (e.g. `AQ-001`) gives different entities per participant, and an e2e test proves no
data leaks between participants. Adding a participant is a config entry plus a deploy.
