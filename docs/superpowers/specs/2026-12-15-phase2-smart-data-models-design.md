# Phase 2 — Smart Data Models (NGSI-LD) design

Date: 2026-12-15 · Status: draft for review

## 1. Intent and why

This repo simulates participants of a future **decentralized system** (data-space style). Every
participant publishes its data under the same external standard so that anyone can consume it without
bilateral agreements: the official **FIWARE Smart Data Models (SDM)**, in **NGSI-LD normalized** format.

A participant is an organization identified by a short **participant id** (`org-a` = "organization A",
`org-b`, …). Two participants, `org-a` and `org-b`, run side by side on one machine, each with its own
sources and its own topics.

The SDM are the fixed contract. **Our sources, simulators and current "project model" are test material
and adapt to the SDM; the SDM never adapt to us.** Nothing in the official files is edited, patched or
"fixed" locally, and we add no rules of our own on top of them.

This is still a learning repo: NiFi (Jolt, ValidateJson, routing of failures), NGSI-LD and the quarantine
pattern are the things to learn. Keep it simple and readable.

## 2. Goals

1. Exactly **two Kafka topics per participant** replace all current ones:
   - `<participant>.curated` (e.g. `org-a.curated`): every message is one NGSI-LD entity, normalized
     format, that passed validation against the official SDM schema of its type.
   - `<participant>.cuarentena` (e.g. `org-a.cuarentena`): every input that could not be turned into a
     valid SDM entity, kept unchanged, with the reason in Kafka headers. Only for analysis and
     troubleshooting; nothing reprocesses it.
2. Official SDM schemas and the common schemas they depend on are **downloaded, stored unmodified,
   pinned to a commit and verifiable** (hashes), and NiFi validates with them **without internet**.
3. ERP invoices are replaced by **production work orders** (`ManufacturingMachineOperation`).
4. A **faulty sensor** in the simulator produces inputs that end up in quarantine.
5. **Two participants** (`org-a`, `org-b`) on **one NiFi, one process group per participant** (7.7).
   The participant identity is a NiFi parameter, never taken from the incoming data.

## 3. Non-goals

- No context broker (Orion-LD, Scorpio) in this phase. The messages must be broker-ready, but nothing
  consumes them except the file sinks.
- No plausibility or range rules of our own (a 500 °C reading passes if the SDM allows it).
- No `Device`, `DeviceModel`, `Person` or `ManufacturingMachineModel` entities.
- No reprocessing of quarantined data, no Kafka schema registry, no real CDC.
- No exchange between participants (no broker, no data-space connector): they only run side by side
  and publish to their own topics in the shared Kafka.
- No separate NiFi instance per participant (rejected: about 2 GB of memory each, duplicated compose).

## 4. Anti-goals (a failure even if it "works")

- Editing any official SDM file, or working around an SDM quirk with a local rule.
- Emitting attributes that the model does not define (the official schemas do not use
  `additionalProperties: false`, so validation would not catch them: the mapping must not produce them).
- Any check that makes our verdict differ from what another participant gets with the official schemas.
- Losing data: every entity derived from an input ends up in exactly one of the two topics, and an input
  from which no entity can be derived (unparseable, unmappable) ends up in quarantine once.
- NiFi needing internet at runtime to validate.
- Taking the participant identity from the incoming data: a device does not know which organization
  owns it, and a device or a buggy simulator must not be able to publish as another participant.
- Two participants producing the same entity id.

## 5. Constraints (verified)

**NiFi 2.6.0** (checked on the running instance through the REST API):
- `ValidateJson`: JSON Schema `DRAFT_2020_12` (default); relationships `valid`, `invalid`, `failure`;
  writes the `json.validation.errors` attribute; schema from the `JSON Schema` property or by name from a
  `StandardJsonSchemaRegistry` controller service (`Schema Access Strategy` = `SCHEMA_NAME_PROPERTY`,
  `Schema Name` supports Expression Language).
- `JoltTransformJSON`: the `Jolt Specification` supports Expression Language with FlowFile attributes.
- `LookupAttribute` (`matched` / `unmatched` / `failure`) with `SimpleKeyValueLookupService` exist.
- `PublishKafka`: `Kafka Key` and `FlowFile Attribute Header Pattern` (attributes → Kafka headers).

**Official SDM schemas** (checked on GitHub, official list updated 2026-12-10):
- All are JSON Schema draft 2020-12 and describe the **key-values** representation
  (e.g. `"pm25": {"type": "number", "minimum": 0}`). There is no official schema for the normalized form.
- Every model references `https://smart-data-models.github.io/data-models/common-schema.json`
  (`GSMA-Commons`, `Location-Commons`, …), which itself references its own `EntityIdentifierType` by
  absolute URL. The GitHub Pages copy is identical to `smart-data-models/data-models/common-schema.json`.
- `AirQualityObserved` also references
  `https://raw.githubusercontent.com/smart-data-models/dataModel.Environment/master/Environment-schema.json`
  (`airQualityLevel`), but that file declares `$id`
  `https://smart-data-models.github.io/dataModel.Environment/Environment-schema.json`. Because the
  reference URL and the `$id` differ, resolving references through embedded `$id`s does not work.
- Attribute descriptions start with the NGSI-LD kind: `Property.`, `Relationship.` or `GeoProperty.`.
- Official normalized examples (`examples/example-normalized.jsonld`) are **inconsistent** (e.g. the
  `DeviceMeasurement` example writes `refDevice` as a `Property` and `location` as a `Property`) and use
  different `@context`s. They are not a reliable reference; the schema descriptions are.
- Known quirks we keep as they are: `IndoorEnvironmentObserved.temperature` has `minimum: 0`;
  `IndoorEnvironmentObserved.relativeHumidity` has no maximum (only `AirQualityObserved` caps it at 1).

**Project conventions** (CLAUDE.md): flows defined in `nifi/setup_flows.py`, standard library where
possible (extra deps in `requirements.txt`), English, ports bound to `127.0.0.1`, secrets in `.env`.

## 6. Approaches considered

How mapping and validation are built in NiFi:

| Approach | Trade-off | Decision |
|---|---|---|
| A. Jolt to normalized, then ValidateJson against local schemas written for the normalized form | One Jolt per flow, but the schemas would be ours, not the official ones | Rejected: breaks "official SDM, same for everyone" |
| **A'. Jolt 1 (source → SDM key-values) → ValidateJson with the official schema → Jolt 2 (key-values → normalized)** | Two Jolts per flow; validation is exactly the official one | **Chosen** |
| B. One Python processor per source | Readable code, but hides the logic and skips Jolt/ValidateJson, half of what the repo is for | Rejected |
| C. Map in NiFi, validate in a separate consumer | Needs an intermediate topic | Rejected: only two topics |

How the official schemas get into NiFi:

| Option | Decision |
|---|---|
| Let NiFi download the `$ref`s at runtime | Rejected: internet at runtime, unpinned versions |
| Compound document: embed the commons and resolve them by their `$id` | Rejected: the `Environment-schema.json` URL/`$id` mismatch (section 5) |
| **Bundle at setup time from the unmodified vendored files, rewriting `$ref` targets to local pointers and removing `$id`/`$schema` from the embedded documents** | **Chosen**; equivalence proven by a test (section 9) |

## 7. Design

### 7.1 Model mapping

All entity ids follow **`urn:ngsi-ld:<Type>:<participant>:<local id>`**, e.g.
`urn:ngsi-ld:AirQualityObserved:org-a:AQ-001`, so two participants with a device `AQ-001` never collide
(the official id pattern accepts `:`). The same rule applies to relationship targets (`refDevice`,
`machine`). The Kafka key in `<participant>.curated` is the entity id.
Provenance uses SDM attributes from `GSMA-Commons`, replacing the old `project` / `schemaVersion` /
`source` / `origin` fields: `dataProvider` = the participant id; `source` = a URI of the source system
(the OPC-UA `ApplicationUri` `urn:<participant>:line-1`; `urn:<participant>:iot-http`,
`urn:<participant>:erp`, `urn:<participant>:inventory` for the others).

| Source | SDM type (repo) | Local id (after `<participant>:`) | Attributes (key-values, before Jolt 2) |
|---|---|---|---|
| HTTP vendor A (`TEMP-001`, `TEMP-002`): `id`, `type: temperature`, `temp`, `hum` (%), `ts` | `IndoorEnvironmentObserved` (Environment) | device id | `dateObserved`←`ts`, `temperature`←`temp`, `relativeHumidity`←`hum`/100, `location` (device registry) |
| HTTP vendor B (`AQ-001`): `deviceId`, `kind: air_quality`, `readings.pm25`, `readings.no2`, `timestamp` | `AirQualityObserved` (Environment) | device id | `dateObserved`, `pm25`, `no2`, `location` (device registry) |
| OPC-UA numeric variables (`temperature`, `pressure`, `cycleCount`, `speed`, `motorCurrent`) | `DeviceMeasurement` (Device) | `<machine>.<variable>`, e.g. `PRESS-01.pressure` | `numValue`, `controlledProperty`←variable, `unit`←OPC-UA EngineeringUnits (UN/CEFACT code), `dateObserved`←`SourceTimestamp`, `refDevice`→`urn:ngsi-ld:ManufacturingMachine:<participant>:<machine>` |
| OPC-UA `running` variable | `ManufacturingMachine` (ManufacturingMachine) | machine, e.g. `PRESS-01` | `status` (`"running"` / `"stopped"`), `online`: `true` |
| New ERP table `work_orders` (polled by `updated_at`) | `ManufacturingMachineOperation` (ManufacturingMachine) | work order, e.g. `WO-000001` | `machine`→`urn:ngsi-ld:ManufacturingMachine:<participant>:<machine>`, `operationType` (e.g. `["process"]`), `description`, `status`, `result`, `plannedStartAt`, `plannedEndAt`, `startedAt`, `endedAt`, `operationOutput` (`{"unitsPlanned": …, "unitsProduced": …}`), `dateCreated`, `dateModified` |
| ERP `customers` | `Organization` (Organization) | customer id, e.g. `C-0001` | `name`, `legalName`←`name`, `taxID`←`tax_id`, `address` {`streetAddress`, `addressLocality`, `postalCode`, `addressCountry`}, `dateCreated`, `dateModified` |
| Mongo `inventory.products` (snapshot every 60 s) | `InventoryItem` (PredictiveMaintenance) | `<sku>.<warehouse>`, e.g. `SKU-1001.MAD-01` | one entity per SKU × warehouse: `itemNumber`←`sku`, `warehouseID`←`warehouse`, `physicalStock`←`quantity`, `name`, `dateModified`←`updatedAt` |

Dropped because the models do not define them: customers' `email`, `phone`, `segment`; products'
`category`, `unitPrice`, `currency`, `reorderPoint`. They stay in the source systems.
`IndoorEnvironmentObserved` / `AirQualityObserved` get no `refDevice` (no `Device` entities exist).

### 7.2 Topics and message contents

- **`<participant>.curated`**: one JSON object per message, the entity in NGSI-LD normalized form (7.5).
- **`<participant>.cuarentena`**: the message body is the **complete original input as it arrived**, whatever
  the source: the HTTP body, the OPC-UA agent payload, the full ERP row (every column, so customers' `email`,
  `phone` and `segment` are there; fictional data) and the full Mongo document (`_id` included), not the
  intermediate key-values. Curated output keeps carrying only model attributes. Headers (FlowFile attributes matched by the header pattern):

  | Header | Content |
  |---|---|
  | `quarantine.reason` | `invalid-json` · `unknown-device` · `mapping-failed` · `sdm-invalid` |
  | `quarantine.errors` | a fixed description of the reason; only `sdm-invalid` carries the validator's `json.validation.errors` |
  | `quarantine.source` | `iot-http` · `opcua` · `erp` · `inventory` |
  | `quarantine.model` | expected SDM type, when known |
  | `quarantine.entity` | id of the entity that failed, when known (needed for the inventory, below) |
  | `quarantine.at` | time the message was quarantined (ISO 8601 UTC) |

  **Inventory, one document → several entities (design call):** each `InventoryItem` is handled on its
  own. Valid items are published; a failing item is quarantined with the **whole original product
  document** as body and its id in `quarantine.entity`. So a document can appear in both topics, and in
  quarantine once per failing item. Rejected: all-or-nothing per product (needs merge or wait/notify
  before publishing, the hardest part of the build for little gain) and quarantining only a slice of
  the document (no longer the original input).

### 7.3 Flow shape (inside each participant group, one process group per source, as today)

```
entry ─ keep original ─ [parse/extract ids] ─ [device lookup] ─ Jolt 1 (source → SDM key-values)
      ─ [SplitJson for inventory] ─ ValidateJson (official SDM, chosen by type)
      ─ Jolt 2 (key-values → normalized) ─ key = $.id ─ PublishKafka #{participant.id}.curated

any failure (unparseable input, Jolt failure, lookup unmatched, ValidateJson invalid/failure)
      ─ set quarantine.* attributes ─ restore original body ─ PublishKafka #{participant.id}.cuarentena
```

Everything participant-specific (participant id in ids, `dataProvider` and `source`; topic names;
listening ports; database names) comes from the participant's **Parameter Context** (`#{…}`), so the
flow definition is the same for every participant.

- **IoT HTTP** (`ListenHTTP :8081/iot`): the device id is read from the raw body (`id` or `deviceId`);
  a body that is not JSON goes to quarantine as `invalid-json`. `LookupAttribute` with a
  `SimpleKeyValueLookupService` (the **device registry**: fixed, fictional coordinates per device,
  defined in `setup_flows.py`) adds the location; `unmatched` → `unknown-device`. Jolt 1 picks the SDM
  type from the vendor field (`type: temperature` → `IndoorEnvironmentObserved`,
  `kind: air_quality` → `AirQualityObserved`) and injects the location through Expression Language.
- **OPC-UA** (`ListenHTTP :8082/opcua`): routed on `DisplayName`: `running` → Jolt 1 for
  `ManufacturingMachine`, everything else → Jolt 1 for `DeviceMeasurement`.
- **ERP** (PostgreSQL): `customers` and `work_orders`, each `QueryDatabaseTableRecord` → `SplitJson` →
  the common chain.
- **Inventory** (MongoDB): Jolt 1 turns one product into an array of `InventoryItem`, then `SplitJson`;
  from there each item follows the chain on its own (per item, see 7.2).
- **ValidateJson** selects the schema by entity type (`Schema Name` = `${sdm.type}`, read from `$.type`
  of the key-values) from a `StandardJsonSchemaRegistry` that holds one bundled schema per model.
  An unknown type fails → quarantine.

### 7.4 Official SDM files: vendoring and bundling

- A new top-level folder **`sdm/`** holds byte-for-byte copies of:
  - the 7 model `schema.json` files and their `examples/example.json` (used by tests);
  - `common-schema.json` (repo `smart-data-models/data-models`) and `Environment-schema.json`
    (repo `smart-data-models/dataModel.Environment`);
  - `manifest.json`: for every file, the original URL(s) by which schemas reference it, the repo, the
    pinned commit SHA and the SHA-256 of the content.
- **`sdm/fetch_sdm.py`** (standard library) downloads the files at the pinned commits and writes the
  manifest; `--verify` recomputes the hashes and fails if any local file differs. Updating the SDM
  version means changing the pinned commits and re-running it; nobody edits the files by hand.
- **Bundling** (an importable module, e.g. `sdm/bundle.py`, used by `setup_flows.py` and the tests):
  for a model, load its official schema, collect every external `$ref` recursively (including the ones
  inside the commons), map each URL to its vendored file through the manifest, embed each referenced
  document under `$defs`, and rewrite each `$ref` target to the matching local pointer. Internal `#/…`
  references inside an embedded document must be rewritten to point inside its new location.
- **Embedded `$id` and `$schema` are removed (design call).** In draft 2020-12 a `$id` inside a
  subschema starts a new resource, so `#` inside it would mean that document's own root, and pointing
  at it by its absolute `$id` would look like an external reference that NiFi might try to download.
  Removing the `$id` and `$schema` of the *embedded* documents makes `#` the bundle root. The model
  schema at the root keeps its own. Nothing else changes, and the vendored files stay untouched: only
  the in-memory bundle differs, and test 9.2 proves it gives the same verdicts as the official files.
- The bundled schemas are generated in memory and loaded into the registry; they are not stored as files.

### 7.5 Jolt 2: NGSI-LD normalized conventions

- `id` and `type` unchanged.
- Each attribute becomes the kind declared at the start of its description in the official schema:
  `Property.` → `{"type": "Property", "value": v}`; `Relationship.` → `{"type": "Relationship",
  "object": v}`; `GeoProperty.` → `{"type": "GeoProperty", "value": v}`.
- Measured attributes carry `observedAt` = `dateObserved` and, when the quantity has a unit, `unitCode`
  (UN/CEFACT): `temperature` `CEL`; `pm25`, `no2` `GQ` (µg/m³, as in the official example);
  `relativeHumidity` none (fraction 0–1, as in the official examples); `DeviceMeasurement.numValue` the
  value of `unit`.
- `@context`: the model repo's `context.jsonld` at the pinned commit, plus the NGSI-LD core context
  `https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.8.jsonld`.
- Jolt 2 adds no attribute and drops none (besides `@context` and the sub-attributes above).

### 7.6 Changes to sources and simulators

- **`iot_simulator.py`**: vendor formats A and B stay different (that is what NiFi normalizes). New
  **faulty sensor** `TEMP-003` (vendor A, registered) that sends valid readings most of the time and,
  randomly, one of: truncated JSON (`invalid-json`); `"temp": "N/A"` (`sdm-invalid`, type); no `ts`
  (`sdm-invalid`, required `dateObserved`); negative `hum` (`sdm-invalid`, `minimum: 0`); a reading with
  an unregistered id such as `TEMP-999` (`unknown-device`). Each faulty send is printed with its
  expected outcome. Every case must be one the **official** schemas catch (see the quirks in section 5:
  humidity over 100 % is *not* caught for `IndoorEnvironmentObserved`).
- **`simulators/opcua_server.py`**: every numeric variable gets the standard OPC-UA `EngineeringUnits`
  property (EUInformation, UN/CEFACT namespace): `temperature` `CEL`, `pressure` `BAR`, `speed` `MTS`,
  `motorCurrent` `AMP`, `cycleCount` `C62`.
- **`simulators/opcua_agent.py`**: reads each variable's `EngineeringUnits` at subscribe time, decodes
  the UN/CEFACT common code from `UnitId`, and adds it to the forwarded payload.
- **`db/postgres/init.sql`**: remove `invoices` and `invoice_lines`; add `work_orders` with columns that
  mirror the SDM attributes, `status` constrained to the official enum (`planned`, `scheduled`,
  `ongoing`, `finished`, `cancelled`), `result` to the official enum (`ok`, `success`, `suspended`,
  `aborted`, `failed`) or null, `updated_at` kept by the existing trigger function, and a few seed rows.
  Reseeding requires removing the Postgres volume (as documented in CLAUDE.md).
- **`simulators/db_simulator.py`**: no more invoices or payments. Work order lifecycle: create
  (`planned`), start (`ongoing`, `startedAt`), finish (`finished` with `result` and `unitsProduced`,
  `endedAt`) or cancel. Customers keep changing and signing up. Stock keeps moving without invoices:
  a *dispatch* takes units out of a warehouse; restocking stays.
- **NiFi**: the old Jolt specs and the "project model" disappear; new specs per source/model (Jolt 1)
  and per model (Jolt 2). `setup_flows.py` builds the participant groups (7.7) with the new chains and
  the registry. This layout is final: **the four current root groups ("IoT ingestion", "OPC-UA
  ingestion", "ERP ingestion (PostgreSQL)", "Inventory ingestion (MongoDB)") are deleted** with their
  queues, controller services and incremental state, and `setup_flows.py` no longer knows them. It
  removes them by name when it builds the participant groups; nothing else at the root is touched.
- **Kafka Connect**: the three file sinks are replaced by two (`org-a.curated`, `org-a.cuarentena`).
  The quarantine file is `<participant>.cuarentena.log`, not `.jsonl`: bodies can be non-JSON, truncated or
  multi-line. `FileStreamSinkConnector` does not write headers; the quarantine reasons are read with
  `kafka-console-consumer --property print.headers=true`.
- **Old topics** (`iot.measurements`, `erp.*`, `inventory.stock`) and connectors are deleted; the
  commands go in the docs.
- **Docs**: README and CLAUDE.md (architecture, topics, message shapes, commands, roadmap status).

### 7.7 Participants

- **One NiFi, one top-level process group per participant** (`org-a`, `org-b`), each containing the
  four source groups and bound to its own **Parameter Context** with at least `participant.id`, the two
  listening ports and the two database names. NiFi parameters can be referenced in any property,
  including the Jolt specifications and the topic names.
- **`participants.json`** (repo root, single source of truth read by `setup_flows.py` and by every
  simulator): per participant its id, HTTP ports, OPC-UA port, database names and device registry
  (fictional coordinates; `org-a` around Madrid, `org-b` around Barcelona, for example).

  | | org-a | org-b |
  |---|---|---|
  | IoT HTTP / OPC-UA agent → NiFi | 8081 / 8082 | 8091 / 8092 |
  | OPC-UA server (`ApplicationUri`) | 4840 (`urn:org-a:line-1`) | 4841 (`urn:org-b:line-1`) |
  | PostgreSQL database (same server) | `erp_org_a` | `erp_org_b` |
  | MongoDB database (same server) | `inventory_org_a` | `inventory_org_b` |
  | Topics | `org-a.curated`, `org-a.cuarentena` | `org-b.curated`, `org-b.cuarentena` |

- Both participants use the **same local ids** on purpose (`TEMP-001`, `AQ-001`, `PRESS-01`, `C-0001`,
  `SKU-1001`, `WO-000001`…), which shows that their entity ids do not collide.
- **`setup_flows.py --participant org-b`** creates (or with `--recreate`, rebuilds) that participant's
  group and Parameter Context; without the flag it handles every participant in `participants.json`.
- **Simulators** take **`--participant org-a|org-b`** (default `org-a`) and use that participant's
  ports, OPC-UA endpoint and databases. Running both means one terminal per participant and simulator.
  If a simulator sends its organization in the payload, NiFi ignores it.
- **Shared infrastructure**: one Kafka (topics per participant), one PostgreSQL and one MongoDB server
  (one database per participant, both created and seeded by the init scripts), one Kafka Connect.
  `docker-compose.yaml` publishes the `org-b` NiFi ports too (bound to `127.0.0.1`).
- **Order of work (design call):** everything is built parameterized by participant from the start, but
  `org-b` is brought up as the **last step**, once `org-a` works end to end, so problems are not debugged
  twice.

## 8. Data flow example

Vendor B body `{"deviceId": "AQ-001", "kind": "air_quality", "readings": {"pm25": 23, "no2": 41},
"timestamp": "2026-12-15T10:52:18+00:00"}` becomes, after Jolt 1 and a valid ValidateJson:

```json
{"id": "urn:ngsi-ld:AirQualityObserved:org-a:AQ-001", "type": "AirQualityObserved",
 "dateObserved": "2026-12-15T10:52:18+00:00", "pm25": 23, "no2": 41,
 "location": {"type": "Point", "coordinates": [-3.73, 40.31]},
 "dataProvider": "org-a", "source": "urn:org-a:iot-http"}
```

and after Jolt 2 is published to `org-a.curated` with key `urn:ngsi-ld:AirQualityObserved:org-a:AQ-001`:

```json
{"id": "urn:ngsi-ld:AirQualityObserved:org-a:AQ-001", "type": "AirQualityObserved",
 "dateObserved": {"type": "Property", "value": "2026-12-15T10:52:18+00:00"},
 "pm25": {"type": "Property", "value": 23, "unitCode": "GQ", "observedAt": "2026-12-15T10:52:18+00:00"},
 "no2": {"type": "Property", "value": 41, "unitCode": "GQ", "observedAt": "2026-12-15T10:52:18+00:00"},
 "location": {"type": "GeoProperty", "value": {"type": "Point", "coordinates": [-3.73, 40.31]}},
 "dataProvider": {"type": "Property", "value": "org-a"},
 "source": {"type": "Property", "value": "urn:org-a:iot-http"},
 "@context": ["https://raw.githubusercontent.com/smart-data-models/dataModel.Environment/<pinned sha>/context.jsonld",
              "https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.8.jsonld"]}
```

## 9. Verification (definition of done)

1. **Vendored files are official**: `fetch_sdm.py --verify` passes.
2. **Bundle equivalence** (unit test, Python `jsonschema` + `referencing`): for each model, the official
   files (with a resolver mapping each official URL to its vendored file and refusing any other
   retrieval) and the bundle give the same verdict on the official `example.json` (valid) and on the
   faulty-sensor cases (invalid). The bundles contain no external `$ref` (so NiFi cannot fetch anything).
3. **Curated conformance check** (`sdm/check_curated.py`, usable by any participant): reads a
   participant's `<participant>.curated` topic, and for each entity checks that every attribute's NGSI-LD kind matches its schema
   description, turns it back into key-values and validates it against the official bundle.
4. **End-to-end**: with the simulators running, every derived entity lands in exactly one topic (and
   every input that yields no entity lands in quarantine once); each faulty
   case lands in `org-a.cuarentena` with the expected `quarantine.reason`; valid inputs of all 7 types
   appear in `org-a.curated`.
5. **Two participants**: with `org-a` and `org-b` simulators running at the same time, each
   participant's data appears only in its own topics, every id carries its participant, and the same
   local ids (`AQ-001`, `PRESS-01`…) produce different entity ids.

## 10. Known limits

- Polling sees only the latest state: a work order created and finished between two polls arrives once,
  already `finished` (same lesson as the invoices before).
- In draft 2020-12, `format` (e.g. `date-time`) is an annotation unless the validator asserts it; NiFi's
  validator may let a malformed timestamp through. Faulty-sensor cases must not rely on it.
- Values the SDM allow pass even when absurd (no own ranges, by decision).
- Official quirks stay (section 5).

## 11. Left to the builder

File names and folder layout inside `nifi/` and `tests/`; processor layout and names; exact Jolt specs;
device registry coordinates (fictional); how the original body is kept and restored for quarantine;
scope of the schema registry service (per group or shared); test framework (standard `unittest`
preferred); details of `fetch_sdm.py` and of the UN/CEFACT `UnitId` encoding; adding `jsonschema` to
`requirements.txt`; exact format of `participants.json`; how the init scripts create and seed one
database per participant; one Connect file sink per participant or per topic.
