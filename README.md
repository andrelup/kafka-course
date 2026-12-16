# kafka-course

My learning repo for Apache Kafka, Kafka Connect and Apache NiFi.
Notes, exercises and experiments.

> Learning code, not production-ready. All data is simulated and fictional.

## What it does

Two simulated organizations (`org-a`, `org-b`) each publish their data to Kafka as official
[FIWARE Smart Data Models](https://smartdatamodels.org) in NGSI-LD normalized format:

```
 IoT (HTTP) · OPC-UA machines · ERP (PostgreSQL) · Inventory (MongoDB)
        │
        ▼   one NiFi process group per participant: Jolt → validate with the official schema → Jolt
      NiFi ──> Kafka: <participant>.curated     valid entities
                      <participant>.cuarentena  rejected inputs, reason in the headers
                  │
                  ▼
            Kafka Connect: one file sink per topic ──> connect_output/<topic>.jsonl (curated) or .log (cuarentena)
```

| Source | Smart Data Model |
|---|---|
| HTTP sensors, vendor A | `IndoorEnvironmentObserved` |
| HTTP sensors, vendor B | `AirQualityObserved` |
| OPC-UA variables | `DeviceMeasurement` (numbers), `ManufacturingMachine` (`running`) |
| ERP customers | `Organization` |
| ERP work orders | `ManufacturingMachineOperation` |
| Inventory stock (per SKU and warehouse) | `InventoryItem` |

A faulty sensor (`TEMP-003`) sometimes sends bad readings; they end up in `<participant>.cuarentena` with
`quarantine.reason` (`invalid-json`, `unknown-device`, `mapping-failed`, `sdm-invalid`) and other
`quarantine.*` headers. Details, ports and message shapes: [CLAUDE.md](CLAUDE.md). Design:
[docs/superpowers/specs](docs/superpowers/specs/2026-12-15-phase2-smart-data-models-design.md).

## Quick start

```bash
cp .env.example .env                      # then set the passwords
docker compose up -d --build              # kafka, nifi, connect, postgres, mongo
pip install -r requirements.txt
python sdm/fetch_sdm.py --verify          # the vendored official SDM files are intact
python nifi/setup_flows.py                # builds the NiFi groups (org-a and org-b); UI: https://localhost:8443/nifi
python connect/register_sinks.py          # one file sink per topic

python iot_simulator.py --count 5         # also: simulators/opcua_server.py + opcua_agent.py, db_simulator.py
python iot_simulator.py --count 5 --participant org-b   # every simulator takes --participant
# OPC-UA: server and agent need the same participant (org-b: opc.tcp://127.0.0.1:4841/org-b/line-1/)
python simulators/opcua_server.py --participant org-b
python simulators/opcua_agent.py --participant org-b

python sdm/check_curated.py --participant org-a         # do the curated entities conform to the SDM?
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic org-a.cuarentena \
  --from-beginning --property print.headers=true        # why were inputs rejected?
```

Reseed the databases: `docker compose rm -sf postgres mongo`, remove the `streamstore_postgres_data` and
`streamstore_mongo_data` volumes, and `docker compose up -d`.

Tests: `python -m unittest discover -s tests/unit -t .` (unit) and `python -m unittest discover -s tests/e2e -t .`
(full e2e suite; needs the stack running and the flows deployed). Set `E2E_PARTICIPANT=org-b` to run it
against the other participant. `test_participants` needs both participants deployed.

Upgrading from Phase 1: the old topics (`iot.measurements`, `erp.*`, `inventory.stock`) and connectors are
removed; see "Phase-1 leftovers" in [CLAUDE.md](CLAUDE.md).
