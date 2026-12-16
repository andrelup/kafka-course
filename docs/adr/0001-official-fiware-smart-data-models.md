# 0001. Map every source to official FIWARE Smart Data Models

- Status: accepted
- Date: 2026-12-15

## Context

The system will be decentralised: several participants exchange data and must follow external
standards that are the same for everyone. The Phase 1 message shapes (`project`, `schemaVersion`,
`origin`...) were our own test format, and so were the source formats of the simulators.

## Decision

Every message published as valid data is an entity of an official FIWARE Smart Data Model:

| Source | SDM type |
|---|---|
| HTTP sensors TEMP-* (vendor A) | `IndoorEnvironmentObserved` |
| HTTP sensor AQ-001 (vendor B) | `AirQualityObserved` |
| OPC-UA numeric variables | `DeviceMeasurement` |
| OPC-UA `running` variable | `ManufacturingMachine` |
| ERP `customers` | `Organization` |
| ERP `work_orders` | `ManufacturingMachineOperation` (see ADR 0006) |
| Mongo stock, one per SKU × warehouse | `InventoryItem` |

The models are kept as they are; when a source does not fit, the source or the simulator changes
(e.g. OPC-UA EngineeringUnits added to the server, ADR 0006 for invoices). Attributes the model does
not define are not emitted. Provenance uses `dataProvider` (participant) and `source` (source system URI).

## Consequences

- Any participant or consumer can read the data with the public model documentation.
- Some source fields (customers' email/phone/segment, product price/category) never reach the curated
  topic; they stay in the source systems (and in quarantine, ADR 0008).
