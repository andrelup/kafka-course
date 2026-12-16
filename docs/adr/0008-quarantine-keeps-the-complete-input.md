# 0008. The quarantine keeps the complete input, whatever the source

- Status: accepted
- Date: 2026-12-16

## Context

An automated security review flagged that customers' email and phone entered NiFi and, on a failure,
the quarantine topic. For a while the flows read only the columns/fields the mapping needed
(data minimisation). That made the quarantine less useful for troubleshooting: the input as it
really arrived could not be reconstructed.

## Decision

The quarantine body is the **complete object as it arrived**, for every source: the HTTP body, the
OPC-UA agent payload, the full ERP row (all columns) and the full Mongo document (including `_id`).
The curated output is unchanged: Jolt emits only the model's attributes.

## Consequences

- Faulty inputs can be analysed and replayed exactly.
- Personal data of the source systems (customers' contact fields) appears in `<p>.cuarentena`.
  Here the data is fictional; a real deployment needs access control and retention on that topic.
- Known limits: bodies over 1 MB are cut, and non-UTF-8 bytes are replaced.
