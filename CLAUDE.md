# CLAUDE.md

Learning repo ("nebula" project) for Apache Kafka, Kafka Connect and Apache NiFi.
Learning code — keep it simple and readable, not production-hardened. All data is simulated and fictional.

## Architecture

Two simulated **participants** (organizations `org-a` and `org-b`, in `participants.json`) run side by side
on one machine. Each one has its own sources, ports, databases and topics, and publishes its data as
official **FIWARE Smart Data Models** (SDM) in **NGSI-LD normalized** format.

```
 per participant (org-a shown; org-b uses other ports and databases)

 HTTP IoT devices    iot_simulator.py ─────────────── POST :8081/iot ───┐
 OPC-UA machines     simulators/opcua_server.py                          │
                     └─ simulators/opcua_agent.py ─── POST :8082/opcua ─┤      org-a.curated   (valid SDM entities)
 ERP (PostgreSQL)    erp_org_a: customers, work_orders  (incremental) ───├─> NiFi ─> Kafka ─> Kafka Connect ─> connect_output/*
 Inventory (MongoDB) inventory_org_a: products + stock   (snapshot)  ────┘  (Jolt +  org-a.cuarentena (rejected inputs + reason headers)
                     simulators/db_simulator.py writes to both databases    SDM validation)
```

- **NiFi** (`apache/nifi:2.6.0` + PostgreSQL JDBC driver, see `nifi/Dockerfile`): one top-level process group
  per participant, each with one child group per source (`FLOWS` in `nifi/setup_flows.py`). Everything that
  changes between participants (participant id, ports, database names) is a **Parameter Context** value
  (`#{participant.id}`, `#{iot.port}`, `#{opcua.port}`, `#{erp.database}`, `#{inventory.database}`), so the
  flow definition is the same for all. The participant identity never comes from the incoming data.
  Each flow: Jolt 1 (source → SDM key-values, `nifi/jolt/*.kv.jolt.json`) → `ValidateJson` with the official
  schema → Jolt 2 (key-values → NGSI-LD normalized, `nifi/jolt/<Model>.ngsi.jolt.json`) → `PublishKafka`.
  Any failure goes to quarantine instead. Flows are created through the REST API by `nifi/setup_flows.py`.
- **Official SDM schemas** live unmodified in `sdm/` (7 models + the common schemas they reference), pinned to a
  commit per repo and hashed in `sdm/manifest.json` (`sdm/fetch_sdm.py --verify`). `sdm/bundle.py` embeds the
  referenced commons into one self-contained schema per model (in memory), so NiFi validates without internet.
  Nothing official is ever edited, and we add no range or plausibility rules of our own.
- **Kafka** (`cp-kafka` KRaft, single node, with a healthcheck). Host clients use `localhost:9092`, containers
  use `kafka:29092`.
- **Kafka Connect** writes each topic to its own file in `./connect_output` (`connect/register_sinks.py`):
  `<participant>.curated.jsonl` and `<participant>.cuarentena.log` (quarantine bodies are not always valid JSON).
  `FileStreamSinkConnector` writes the message body only, never the headers.
- **PostgreSQL** (`postgres:17`) and **MongoDB** (`mongo:8`) hold one database per participant
  (`erp_org_a`, `erp_org_b`, `inventory_org_a`, `inventory_org_b`), created and seeded by `db/postgres/init.sql`
  (+ `erp.sql`) and `db/mongo/init.js`. Seeds run only when the volume is empty: to reseed,
  `docker compose rm -sf postgres mongo` and remove the `streamstore_postgres_data` / `streamstore_mongo_data`
  volumes.

### Participants

| | org-a | org-b |
|---|---|---|
| IoT HTTP / OPC-UA agent → NiFi | 8081 / 8082 | 8091 / 8092 |
| OPC-UA server (`ApplicationUri`) | 4840 (`urn:org-a:line-1`) | 4841 (`urn:org-b:line-1`) |
| PostgreSQL database | `erp_org_a` | `erp_org_b` |
| MongoDB database | `inventory_org_a` | `inventory_org_b` |
| Topics | `org-a.curated`, `org-a.cuarentena` | `org-b.curated`, `org-b.cuarentena` |

Both use the same local ids (`TEMP-001`, `AQ-001`, `PRESS-01`, `C-0001`, `SKU-1001`, `WO-000001`…) on purpose:
entity ids are `urn:ngsi-ld:<Type>:<participant>:<local id>`, so they never collide.
`participants.json` is the single source of truth (setup script, simulators and tests read it through
`participants.py`), including the device registry (fictional coordinates per device).

### Sources → SDM types

| Source | Enters NiFi through | SDM type (repo) | Entity id (after `<participant>:`) |
|---|---|---|---|
| HTTP vendor A (`TEMP-001..003`) | `ListenHTTP :8081/iot` | `IndoorEnvironmentObserved` (Environment) | device id |
| HTTP vendor B (`AQ-001`) | same | `AirQualityObserved` (Environment) | device id |
| OPC-UA numeric variables (PRESS-01, CONVEYOR-01) | agent → `ListenHTTP :8082/opcua` | `DeviceMeasurement` (Device) | `<machine>.<variable>` |
| OPC-UA `running` variable | same | `ManufacturingMachine` (ManufacturingMachine) | machine |
| ERP `customers` | `QueryDatabaseTableRecord`, max-value `updated_at`, every 10 s | `Organization` (Organization) | customer id |
| ERP `work_orders` | same | `ManufacturingMachineOperation` (ManufacturingMachine) | work order id |
| Inventory `products` | `GetMongo` full snapshot every 60 s | `InventoryItem` (PredictiveMaintenance), one per SKU × warehouse | `<sku>.<warehouse>` |

Notes worth remembering:
- Our sources adapt to the SDM, never the other way round. Fields a model does not define are dropped:
  customers' `email`, `phone`, `segment`; products' `category`, `unitPrice`, `currency`, `reorderPoint`.
- **Quarantine keeps the complete input**, whatever the source: the HTTP body, the OPC-UA agent payload, the full
  ERP row (every column, no `Columns to Return`) and the full Mongo document (`_id` included). So customers'
  `email`, `phone` and `segment` appear in `<p>.cuarentena` (fictional data), while `<p>.curated` carries only
  the attributes of the model.
- IoT device locations come from a device registry (`participants.json`); an unregistered id is quarantined.
- `iot_simulator.py` has a faulty sensor, `TEMP-003`, that now and then sends a bad reading (truncated JSON,
  `"temp": "N/A"`, no `ts`, negative `hum`, or the unregistered `TEMP-999`) so quarantine has something to catch.
- Polling a table only sees the **latest state** at each run: a work order created and finished between two
  runs arrives once, already `finished`. Real CDC (Debezium, Mongo change streams) would see every change.
- `updated_at` is kept by a trigger; the `>` comparison of the max-value column can miss rows committed
  late with an older timestamp (acceptable here, a known limit of query-based CDC).
- NiFi 2.x has no built-in OPC-UA processor, hence the **agent/gateway** pattern (like OPC Publisher,
  Kepware or Node-RED at the edge): the agent is an OPC-UA client that subscribes to the PLC's variables and
  forwards the value plus its `EngineeringUnits` (UN/CEFACT code) to NiFi.
- Known limits of quarantine: non-UTF-8 bytes in a body are replaced; bodies are cut at 1 MB with no marker;
  a record Kafka rejects permanently (larger than about 1 MB) loops on PublishKafka `failure` forever;
  the inventory snapshot re-quarantines the same bad item every 60 s.
- On Windows use `127.0.0.1`, not `localhost`, in HTTP clients: `localhost` tries IPv6 first and the
  ports are bound to IPv4 only (+2 s per request).

### Topics and quarantine

- `<participant>.curated`: one NGSI-LD normalized entity per message, Kafka key = entity id.
- `<participant>.cuarentena`: the **original input** as it entered the flow (HTTP body, the ERP row as JSON,
  the whole Mongo product document as stored, without `_id`),
  with the reason in Kafka **headers**. Only for analysis; nothing reprocesses it.
- Every entity derived from an input ends up in exactly one topic. An inventory product gives several items:
  each is handled alone, so a failing item is quarantined (once per failing item) with the whole
  product document as body while the valid ones are published.

| Header | Content |
|---|---|
| `quarantine.reason` | `invalid-json` · `unknown-device` · `mapping-failed` · `sdm-invalid` |
| `quarantine.errors` | a fixed description of the reason; only `sdm-invalid` carries the validator's `json.validation.errors` |
| `quarantine.source` | `iot-http` · `opcua` · `erp` · `inventory` |
| `quarantine.model` | expected SDM type, when known |
| `quarantine.entity` | id of the entity that failed, when known |
| `quarantine.at` | time quarantined (ISO 8601 UTC) |

### Message example (`org-a.curated`, key `urn:ngsi-ld:AirQualityObserved:org-a:AQ-001`)

```json
{"id": "urn:ngsi-ld:AirQualityObserved:org-a:AQ-001", "type": "AirQualityObserved",
 "dateObserved": {"type": "Property", "value": "2026-12-15T10:52:18+00:00"},
 "pm25": {"type": "Property", "value": 23, "unitCode": "GQ", "observedAt": "2026-12-15T10:52:18+00:00"},
 "no2": {"type": "Property", "value": 41, "unitCode": "GQ", "observedAt": "2026-12-15T10:52:18+00:00"},
 "location": {"type": "GeoProperty", "value": {"type": "Point", "coordinates": [-3.7038, 40.4168]}},
 "dataProvider": {"type": "Property", "value": "org-a"},
 "source": {"type": "Property", "value": "urn:org-a:iot-http"},
 "@context": ["https://raw.githubusercontent.com/smart-data-models/dataModel.Environment/<pinned sha>/context.jsonld",
              "https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.8.jsonld"]}
```

Provenance uses SDM attributes: `dataProvider` = participant id, `source` = a URI of the source system
(`urn:<participant>:iot-http`, `:line-1` for OPC-UA, `:erp`, `:inventory`).

## Commands

```bash
cp .env.example .env                      # then set the passwords
docker compose up -d --build              # kafka, nifi, connect, postgres, mongo
pip install -r requirements.txt           # into .venv
python sdm/fetch_sdm.py --verify          # vendored official SDM files match the manifest
python nifi/setup_flows.py                # every participant; NiFi UI: https://localhost:8443/nifi
python nifi/setup_flows.py --participant org-b [--recreate]   # only one; --recreate rebuilds it
python connect/register_sinks.py          # one file sink per topic (and removes the Phase-1 connectors)

# simulators: one terminal each; add --participant org-b for the second participant (default org-a)
python iot_simulator.py --count 5
python simulators/opcua_server.py         # opc.tcp://127.0.0.1:4840/org-a/line-1/
python simulators/opcua_agent.py
# the OPC-UA server and agent of a participant must use the same --participant, e.g. org-b:
python simulators/opcua_server.py --participant org-b   # opc.tcp://127.0.0.1:4841/org-b/line-1/
python simulators/opcua_agent.py --participant org-b    # forwards to NiFi :8092
python simulators/db_simulator.py --count 5

python sdm/check_curated.py --participant org-a   # curated entities conform to the official SDM?
# quarantine reasons are in the headers
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic org-a.cuarentena \
  --from-beginning --property print.headers=true
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic org-a.curated \
  --from-beginning --property print.key=true

python -m unittest discover -s tests/unit -t .    # unit tests (no containers needed)
python -m unittest tests.e2e.test_nifi_setup      # e2e tests need the compose stack and the NiFi flows
python -m unittest discover -s tests/e2e -t .     # the full e2e suite (E2E_PARTICIPANT=org-b for the other one)
# test_participants needs both participants deployed
```

Phase-1 leftovers: if the old connectors and topics still exist, `register_sinks.py` deletes the connectors;
the topics are removed with
`docker exec kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic 'iot\.measurements|erp\..*|inventory\.stock'`.
`setup_flows.py` removes the four old root NiFi groups by name.

## Conventions

- Code, comments, docs and commit messages in English; Conventional Commits.
- Secrets only in `.env` (gitignored); every published port is bound to `127.0.0.1`.
- Python: standard library where possible; extra deps go in `requirements.txt`.
- Each NiFi flow is defined in code (`nifi/setup_flows.py`), never only by hand in the UI.
- Official SDM files in `sdm/` are never edited by hand (re-run `fetch_sdm.py` after changing the pinned commits).
- Architecture decisions are recorded as ADRs in `docs/adr/` (Nygard format); a new decision supersedes an old ADR, it never rewrites it.

## Roadmap

1. **Phase 1 — more sources** (done): ERP in PostgreSQL, inventory in MongoDB and OPC-UA machines.
2. **Phase 2 — Smart Data Models** (done): every source mapped to official SDM (NGSI-LD normalized), validated
   against the official schemas, two participants, a quarantine topic and file sinks per topic.
   Design: `docs/superpowers/specs/2026-12-15-phase2-smart-data-models-design.md`.
3. **Next (ideas, not planned):** a context broker (Orion-LD, Scorpio) consuming `<participant>.curated`,
   exchange between participants (data-space connector), real CDC.
