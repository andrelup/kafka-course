# CLAUDE.md

Learning repo ("nebula" project) for Apache Kafka, Kafka Connect and Apache NiFi.
Learning code — keep it simple and readable, not production-hardened. All data is simulated and fictional.

## Architecture

```
 HTTP IoT devices    iot_simulator.py ──────────── POST :8081/iot ───┐
 OPC-UA machines     simulators/opcua_server.py                       │
                     └─ simulators/opcua_agent.py  POST :8082/opcua ─┤
 ERP (PostgreSQL)    customers, invoices, invoice_lines  (incremental)├──> NiFi ──> Kafka ──> Kafka Connect
 Inventory (MongoDB) products + stock per warehouse     (snapshot)   ┘   (Jolt)    topics    (file sinks)
                     simulators/db_simulator.py writes to both databases
```

- **NiFi** (`apache/nifi:2.6.0` + PostgreSQL JDBC driver, see `nifi/Dockerfile`) maps every source to the
  project model and publishes to Kafka. One process group per source, created through the REST API by
  `nifi/setup_flows.py` (skips existing groups; `--recreate [--only <text>]` rebuilds them).
  Jolt specs live in `nifi/*.jolt.json`, one per source/entity.
- **Kafka** (`cp-kafka` KRaft, single node). Host clients use `localhost:9092`, containers use `kafka:29092`.
- **Kafka Connect** sinks topics to `./connect_output` (connector configs in `connect/`).
- **PostgreSQL** (`postgres:17`, seed `db/postgres/init.sql`) and **MongoDB** (`mongo:8`, seed `db/mongo/init.js`).
  Seeds run only when the volume is empty: to reseed, `docker compose rm -sf postgres mongo` and remove
  the `streamstore_postgres_data` / `streamstore_mongo_data` volumes.

### Sources → topics

| Source | Enters NiFi through | Topic | Key |
|---|---|---|---|
| HTTP IoT devices (vendor formats A/B) | `ListenHTTP :8081/iot` | `iot.measurements` | — |
| OPC-UA machines (PRESS-01, CONVEYOR-01) | agent → `ListenHTTP :8082/opcua` | `iot.measurements` | — |
| ERP `customers` | `QueryDatabaseTableRecord`, max-value `updated_at`, every 10 s | `erp.customers` | `customerId` |
| ERP `invoices` | same, max-value `updated_at` | `erp.invoices` | `invoiceId` |
| ERP `invoice_lines` | same, max-value `line_id` (insert-only) | `erp.invoice-lines` | `invoiceId` |
| Inventory `inventory.products` | `GetMongo` full snapshot every 60 s | `inventory.stock` | `sku` |

Notes worth remembering:
- Polling a table only sees the **latest state** at each run: an invoice created and paid between two
  runs arrives once, already `PAID`. Real CDC (Debezium, Mongo change streams) would see every change.
- `updated_at` is kept by a trigger; the `>` comparison of the max-value column can miss rows committed
  late with an older timestamp (acceptable here, a known limit of query-based CDC).
- NiFi 2.x has no built-in OPC-UA processor, hence the **agent/gateway** pattern (like OPC Publisher,
  Kepware or Node-RED at the edge): the agent is an OPC-UA client that subscribes to the PLC's variables.
- On Windows use `127.0.0.1`, not `localhost`, in HTTP clients: `localhost` tries IPv6 first and the
  ports are bound to IPv4 only (+2 s per request).

### Message shapes (schemaVersion 1.0)

Every message carries `project`, `schemaVersion`, `source` ("nifi") and `origin` (http | opcua | postgres | mongodb).

```json
// iot.measurements
{"deviceId": "PRESS-01", "deviceType": "opcua_machine", "observedAt": "2026-12-15T10:52:18+00:00",
 "measurements": {"pressure": 153.9}, "origin": "opcua", ...}
// erp.invoices  (also entity: customer / invoiceLine / productStock in the other topics)
{"invoiceId": 5, "invoiceNumber": "F2026-000005", "customerId": "C-0002", "issueDate": "2026-12-15",
 "amounts": {"net": 326.55, "tax": 68.58, "total": 395.13}, "status": "ISSUED", "entity": "invoice", ...}
```

## Commands

```bash
cp .env.example .env                      # then set the passwords
docker compose up -d --build              # kafka, nifi, connect, postgres, mongo
pip install -r requirements.txt           # into .venv
python nifi/setup_flows.py                # NiFi UI: https://localhost:8443/nifi
python iot_simulator.py --count 5
python simulators/opcua_server.py         # terminal 1 (opc.tcp://127.0.0.1:4840/nebula/line-1/)
python simulators/opcua_agent.py          # terminal 2
python simulators/db_simulator.py --count 5
for c in iot erp inventory; do curl -X PUT -H "Content-Type: application/json" \
  --data @connect/$c-file-sink.json 127.0.0.1:8083/connectors/$c-file-sink/config; done
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic erp.invoices \
  --from-beginning --property print.key=true
```

## Conventions

- Code, comments, docs and commit messages in English; Conventional Commits.
- Secrets only in `.env` (gitignored); every published port is bound to `127.0.0.1`.
- Python: standard library where possible; extra deps go in `requirements.txt`.
- Each NiFi flow is defined in code (`nifi/setup_flows.py`), never only by hand in the UI.

## Roadmap

1. **Phase 1 — more sources** (done): ERP in PostgreSQL, inventory in MongoDB and OPC-UA machines.
2. **Phase 2 — Smart Data Models** (next): map the messages to FIWARE Smart Data Models (NGSI-LD).
   - Docs: https://smartdatamodels.org — repos: https://github.com/smart-data-models (`dataModel.<Name>`,
     each with `schema.json`, `example.json` / `example.jsonld` (key-values) and normalized examples).
   - NGSI-LD v1.8 property types: `Property`, `Relationship`, `GeoProperty`, plus `LanguageProperty`
     (`languageMap`), `ListProperty` (`valueList`) and `JsonProperty` (`json`, verbatim, no `unitCode`).
   - Candidates, not verified yet (check each `schema.json` first): `DeviceMeasurement` / `Device`
     (dataModel.Device), `AirQualityObserved` (dataModel.Environment), `WeatherObserved` (dataModel.Weather),
     `ManufacturingMachine` for OPC-UA machines. For customers, invoices and stock, search the
     CrossSector / SmartManufacturing domains; if nothing fits, decide whether to extend a model.
