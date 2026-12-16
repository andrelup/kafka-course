# 0006. Replace invoices with work orders

- Status: accepted
- Date: 2026-12-15

## Context

No official Smart Data Model fits an invoice. Inventing one would break ADR 0001.

## Decision

Drop invoices (tables, flow, simulator writes, topics). The ERP now holds manufacturing **work orders**
(`work_orders` table), mapped to the official `ManufacturingMachineOperation`, whose `machine`
relationship points to the OPC-UA `ManufacturingMachine` entities. Customers stay, as `Organization`.

## Consequences

The ERP data now connects to the plant data (work order → machine) instead of to billing.
