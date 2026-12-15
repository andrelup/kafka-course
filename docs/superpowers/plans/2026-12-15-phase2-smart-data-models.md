# Phase 2 — Smart Data Models (NGSI-LD) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every source of every participant is mapped by NiFi to official FIWARE Smart Data Models in NGSI-LD normalized form and published to `<participant>.curated`; everything else lands, unchanged, in `<participant>.cuarentena`.

**Architecture:** One NiFi, one process group per participant (`org-a`, `org-b`) bound to its own Parameter Context. Each source flow does Jolt 1 (source → SDM key-values) → ValidateJson with the **official** SDM schema (bundled locally from vendored, unmodified files) → Jolt 2 (key-values → normalized) → Kafka; every failure goes to the quarantine sub-chain, which restores the original body and adds `quarantine.*` headers.

**Tech Stack:** Apache NiFi 2.6.0 (REST API from Python), Kafka (cp-kafka 7.8.3, KRaft), Kafka Connect, PostgreSQL 17, MongoDB 8, Python 3 (standard library, `unittest`, plus `jsonschema`, `confluent-kafka`, `asyncua`, `psycopg`, `pymongo`).

**Spec:** `docs/superpowers/specs/2026-12-15-phase2-smart-data-models-design.md` (read it before any task; section numbers below refer to it).

## Global Constraints

- Official SDM files are **never edited**; no range or plausibility rules of our own; no attribute that the model does not define is emitted.
- Entity ids: `urn:ngsi-ld:<Type>:<participant>:<local id>` (also for `refDevice` and `machine` targets). Kafka key of a curated message = entity id.
- Topics: `<participant>.curated`, `<participant>.cuarentena` only.
- Quarantine headers: `quarantine.reason` ∈ {`invalid-json`, `unknown-device`, `mapping-failed`, `sdm-invalid`}, `quarantine.errors`, `quarantine.source` ∈ {`iot-http`, `opcua`, `erp`, `inventory`}, `quarantine.model`, `quarantine.entity`, `quarantine.at` (ISO 8601 UTC). Body = the original input.
- `dataProvider` = participant id; `source` = `urn:<participant>:iot-http` | the OPC-UA `ApplicationUri` (`urn:<participant>:line-1`) | `urn:<participant>:erp` | `urn:<participant>:inventory`.
- `@context` of every curated entity: `[<model repo context.jsonld at the pinned commit>, "https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.8.jsonld"]`.
- unitCodes: `temperature` `CEL`; `pm25`, `no2` `GQ`; `relativeHumidity` none; `DeviceMeasurement.numValue` = value of `unit`. Measured attributes carry `observedAt` = `dateObserved`.
- Participants: org-a → HTTP 8081/8082, OPC-UA 4840, `erp_org_a`, `inventory_org_a`; org-b → 8091/8092, 4841, `erp_org_b`, `inventory_org_b`.
- Participant identity comes from the NiFi Parameter Context, never from the payload.
- JSON Schema `DRAFT_2020_12`. NiFi must not need internet to validate.
- Standard library where possible; extra deps in `requirements.txt`. Tests with `unittest`.
- English for code, comments, docs and commits; Conventional Commits. Ports bound to `127.0.0.1`; secrets only in `.env`. HTTP clients on Windows use `127.0.0.1`, not `localhost`.
- Work on branch `feat/phase2-smart-data-models`; never push `main`.

## Review Focus

- **Kafka down or restarting while NiFi publishes**: data must wait and retry, not vanish (the current flows auto-terminate PublishKafka `failure`). Pinned by `test_no_failure_relationship_is_auto_terminated` in Task 6.
- **Mongo product with no `stock` array or an empty one**: Jolt 1 yields no item and SplitJson emits nothing, so the input would silently disappear; it must go to quarantine as `mapping-failed`. Pinned by `test_product_without_stock_is_quarantined` in Task 10.
- **Empty or non-UTF-8 HTTP body**: must land in quarantine as `invalid-json`, not be dropped. Pinned by `test_empty_body_is_quarantined` and `test_non_utf8_body_is_quarantined` in Task 7.
- **Large body (200 KB)**: the original kept in an attribute must not be truncated (ExtractText's default capture limit is 1024 chars). Pinned by `test_large_body_is_quarantined_unchanged` in Task 7.
- **Re-running `setup_flows.py`**: without `--recreate` it must be a no-op for existing participants and must never touch root groups other than the four legacy ones. Pinned by `test_rerun_without_recreate_is_noop` and `test_unrelated_root_groups_untouched` in Task 6.

## File structure

| Path | Responsibility |
|---|---|
| `participants.json`, `participants.py` | Single source of truth per participant (ports, databases, device registry) and its loader |
| `sdm/fetch_sdm.py`, `sdm/manifest.json`, `sdm/<repo>/…` | Vendored official SDM files (byte-for-byte), pinned commits, hashes |
| `sdm/bundle.py` | Self-contained schema per model from the vendored files (in memory) |
| `sdm/check_curated.py` | Conformance check of normalized entities; CLI over a curated topic |
| `.gitattributes` | Keeps `sdm/**` byte-exact (no CRLF conversion) |
| `nifi/nifi_api.py` | NiFi REST helpers and the `Group` builder (moved out of `setup_flows.py`) |
| `nifi/setup_flows.py` | Participant groups, Parameter Contexts, shared services, the four source flows, legacy cleanup |
| `nifi/jolt/*.kv.jolt.json` | Jolt 1 per source/model (7 files) |
| `nifi/jolt/<Model>.ngsi.jolt.json` | Jolt 2 per model (7 files) |
| `simulators/unece.py` | UN/CEFACT common code ↔ OPC-UA `UnitId` |
| `db/postgres/init.sql`, `db/postgres/erp.sql` | One ERP database per participant; `customers` + `work_orders` |
| `db/mongo/init.js` | One inventory database per participant |
| `connect/register_sinks.py` | One file sink per topic; removes legacy connectors |
| `tests/unit/…` | Offline tests |
| `tests/e2e/support.py`, `tests/e2e/test_*.py` | Tests against the running stack (`E2E_PARTICIPANT`, default `org-a`) |

Removed: `nifi/*.jolt.json` (old project model), `connect/*-file-sink.json`, tables `invoices` / `invoice_lines`.

Run commands: unit `python -m unittest discover -s tests/unit -t . -v`; e2e (stack up, flows deployed) `python -m unittest discover -s tests/e2e -t . -v`.

---

### Task 1: Participants configuration

**Files:**
- Create: `participants.json`, `participants.py`, `tests/__init__.py`, `tests/unit/__init__.py`, `tests/unit/test_participants.py`
- Modify: `requirements.txt` (add `jsonschema>=4.18`)

**Interfaces:**
- Produces: `load_participants() -> dict[str, dict]`, `get_participant(pid: str) -> dict` (raises `KeyError` naming the known ids). Each participant dict has keys `iot_port: int`, `opcua_agent_port: int`, `opcua_server_port: int`, `erp_database: str`, `inventory_database: str`, `devices: dict[str, list[float]]` (`[lon, lat]`).

- [ ] **Step 1: Write the failing tests** in `tests/unit/test_participants.py`

```python
def test_both_participants_are_defined(self):
    self.assertEqual(sorted(load_participants()), ["org-a", "org-b"])
def test_org_a_values(self):
    p = get_participant("org-a")
    self.assertEqual((p["iot_port"], p["opcua_agent_port"], p["opcua_server_port"]), (8081, 8082, 4840))
    self.assertEqual((p["erp_database"], p["inventory_database"]), ("erp_org_a", "inventory_org_a"))
def test_org_b_values(self):  # 8091, 8092, 4841, erp_org_b, inventory_org_b
def test_same_registered_devices_and_no_temp_999(self):
    for pid in ("org-a", "org-b"):
        devices = get_participant(pid)["devices"]
        self.assertEqual(sorted(devices), ["AQ-001", "TEMP-001", "TEMP-002", "TEMP-003"])
        self.assertTrue(all(len(c) == 2 for c in devices.values()))
def test_unknown_participant_raises(self):
    with self.assertRaises(KeyError): get_participant("org-z")
```

- [ ] **Step 2: Run** `python -m unittest tests.unit.test_participants -v` → FAIL (`ModuleNotFoundError: participants`)
- [ ] **Step 3: Create `participants.json`** with the values above (fictional coordinates: org-a around Madrid, org-b around Barcelona) **and `participants.py`** (reads the JSON next to it with `pathlib`/`json`).
- [ ] **Step 4: Run** the same command → PASS
- [ ] **Step 5: Commit** `git add participants.json participants.py tests/ requirements.txt && git commit -m "feat: add participants configuration shared by NiFi setup and simulators"`

---

### Task 2: Vendor the official SDM files

**Files:**
- Create: `sdm/__init__.py`, `sdm/fetch_sdm.py`, `sdm/manifest.json` (generated), vendored files under `sdm/<repo>/<repo path>`, `.gitattributes`, `tests/unit/test_fetch_sdm.py`

**Interfaces:**
- Produces: `SDM_DIR: Path`; `FILES: list[dict]` (each `{"repo", "path", "ref_urls"}`); `PINS: dict[str, str]` (repo → commit SHA); `MODELS: dict[str, dict]` (type → `{"repo", "schema", "example"}`); `fetch(pins=PINS, root=SDM_DIR) -> None` (downloads from `https://raw.githubusercontent.com/<org>/<repo>/<sha>/<path>`, writes files and `manifest.json`); `verify(root=SDM_DIR) -> list[str]` (one message per missing or changed file, empty if all match); `latest_commits() -> dict[str, str]` (current `master` SHA per repo via the GitHub API). CLI: no args = fetch; `--verify` (exit 1 on mismatch); `--latest` (prints SHAs to paste into `PINS`).
- Manifest format (consumed by Task 3):

```json
{"files": [{"local": "data-models/common-schema.json", "repo": "smart-data-models/data-models",
            "path": "common-schema.json", "commit": "<sha>", "sha256": "<hex>",
            "ref_urls": ["https://smart-data-models.github.io/data-models/common-schema.json"]}],
 "models": {"AirQualityObserved": {"schema": "dataModel.Environment/AirQualityObserved/schema.json",
            "example": "dataModel.Environment/AirQualityObserved/examples/example.json",
            "context": "https://raw.githubusercontent.com/smart-data-models/dataModel.Environment/<sha>/context.jsonld"}}}
```

- Files to vendor: `data-models/common-schema.json`; `dataModel.Environment/Environment-schema.json` with `ref_urls` = `https://raw.githubusercontent.com/smart-data-models/dataModel.Environment/master/Environment-schema.json` **and** `https://smart-data-models.github.io/dataModel.Environment/Environment-schema.json`; and `schema.json` + `examples/example.json` of `AirQualityObserved`, `IndoorEnvironmentObserved` (dataModel.Environment), `DeviceMeasurement` (dataModel.Device), `ManufacturingMachine`, `ManufacturingMachineOperation` (dataModel.ManufacturingMachine), `Organization` (dataModel.Organization), `InventoryItem` (dataModel.PredictiveMaintenance).

- [ ] **Step 1: Write the failing tests** in `tests/unit/test_fetch_sdm.py`

```python
def test_verify_passes_on_vendored_files(self):
    self.assertEqual(verify(), [])
def test_verify_detects_a_changed_byte(self):
    # copy SDM_DIR to a TemporaryDirectory, append b" " to one schema, then:
    self.assertEqual(len(verify(root=tmp)), 1)
def test_every_external_ref_is_vendored(self):
    # collect every "$ref" not starting with "#" in all vendored *.json, strip the "#fragment";
    # each URL must be in some manifest file's ref_urls
def test_all_seven_models_in_manifest(self):
    self.assertEqual(sorted(load_json(SDM_DIR / "manifest.json")["models"]), sorted([
        "AirQualityObserved", "DeviceMeasurement", "IndoorEnvironmentObserved", "InventoryItem",
        "ManufacturingMachine", "ManufacturingMachineOperation", "Organization"]))
def test_sdm_files_are_not_text_converted(self):
    out = subprocess.run(["git", "check-attr", "text", "sdm/data-models/common-schema.json"],
                         capture_output=True, text=True).stdout
    self.assertIn("text: unset", out)
```

- [ ] **Step 2: Run** `python -m unittest tests.unit.test_fetch_sdm -v` → FAIL (module missing)
- [ ] **Step 3: Write `.gitattributes`** with `sdm/** -text` (git on this machine converts LF→CRLF; without this the hashes break on checkout) **and implement `sdm/fetch_sdm.py`** with the interface above (stdlib `urllib`, `hashlib`, `json`, `argparse`).
- [ ] **Step 4: Pin and download**: `python sdm/fetch_sdm.py --latest`, paste the SHAs into `PINS`, then `python sdm/fetch_sdm.py`. Expected: 16 files written plus `sdm/manifest.json`.
- [ ] **Step 5: Run** the tests → PASS; also `python sdm/fetch_sdm.py --verify` → exit 0
- [ ] **Step 6: Commit** `git add .gitattributes sdm/ tests/unit/test_fetch_sdm.py && git commit -m "feat(sdm): vendor official Smart Data Models schemas pinned to commits"`

---

### Task 3: Bundle the official schemas

**Files:**
- Create: `sdm/bundle.py`, `tests/unit/test_bundle.py`, `tests/unit/sdm_samples.py`

**Interfaces:**
- Consumes: `sdm/manifest.json` (Task 2).
- Produces: `load_manifest() -> dict`; `model_types() -> list[str]` (sorted, 7); `official_schema_path(model_type: str) -> Path`; `context_url(model_type: str) -> str`; `bundle_schema(model_type: str) -> dict`. `tests/unit/sdm_samples.py` exports `VALID: dict[str, dict]` and `INVALID: dict[str, list[dict]]` (key-values samples per model), reused by Tasks 4 and 7–10.

Bundling rules (spec 7.4): collect every external `$ref` recursively (also inside the embedded commons); map each URL without fragment to its vendored file through `ref_urls`; embed each document once under `$defs` (key: its `local` path with `/` → `_`); rewrite `"<url>#<frag>"` → `"#/$defs/<key><frag>"`; rewrite internal `"#/…"` refs inside an embedded document → `"#/$defs/<key>/…"`; remove `$id` and `$schema` from embedded documents only; leave everything else untouched.

- [ ] **Step 1: Write the samples** in `tests/unit/sdm_samples.py`: one valid key-values entity per model built exactly as spec 7.1 maps it (ids with `org-a`), and invalid ones that the official schemas catch: AirQualityObserved `pm25: -1`; IndoorEnvironmentObserved `temperature: "N/A"`, `relativeHumidity: -0.05`, no `dateObserved`; DeviceMeasurement `numValue: "N/A"`; ManufacturingMachine `online: "yes"`; ManufacturingMachineOperation `status: "done"`; Organization `taxID: 123`; InventoryItem without `physicalStock`.
- [ ] **Step 2: Write the failing tests** in `tests/unit/test_bundle.py`

```python
def test_bundles_have_no_external_refs(self):
    for t in model_types():
        refs = all_refs(bundle_schema(t))           # helper in the test
        self.assertTrue(all(r.startswith("#") for r in refs), t)
def test_same_verdict_as_official_files(self):
    # official: Draft202012Validator(official schema) with a referencing.Registry whose retrieve()
    #           maps each manifest ref_url to the vendored file and raises for anything else
    # bundle:   Draft202012Validator(bundle_schema(t)) with no registry
    # for each model: official example.json + VALID[t] + every INVALID[t]:
    self.assertEqual(sorted(e.message for e in official.iter_errors(doc)),
                     sorted(e.message for e in bundled.iter_errors(doc)))
def test_valid_samples_are_valid_and_invalid_samples_are_invalid(self): ...
def test_context_url_is_pinned(self):
    self.assertRegex(context_url("AirQualityObserved"),
                     r"^https://raw\.githubusercontent\.com/smart-data-models/dataModel\.Environment/[0-9a-f]{40}/context\.jsonld$")
```

- [ ] **Step 3: Run** `python -m unittest tests.unit.test_bundle -v` → FAIL
- [ ] **Step 4: Implement `sdm/bundle.py`** with the interface and rules above.
- [ ] **Step 5: Run** → PASS
- [ ] **Step 6: Commit** `git add sdm/bundle.py tests/unit/ && git commit -m "feat(sdm): bundle official schemas with their commons for offline validation"`

---

### Task 4: Curated conformance checker

**Files:**
- Create: `sdm/check_curated.py`, `tests/unit/test_check_curated.py`

**Interfaces:**
- Consumes: `bundle_schema`, `context_url`, `model_types` (Task 3).
- Produces: `to_key_values(entity: dict) -> dict` (drops `@context`; `Property`/`GeoProperty` → `value`; `Relationship` → `object`; drops `unitCode`/`observedAt`); `attribute_kinds(model_type: str) -> dict[str, str]` (attribute → `"Property"` | `"Relationship"` | `"GeoProperty"`, read from the leading word of each description in the bundle, following local `$ref`s; no prefix → `"Property"`); `check_entity(entity: dict, participant: str | None = None) -> list[str]` (empty = conforming). CLI: `python sdm/check_curated.py --participant org-a [--limit N]` reads `<participant>.curated` from the beginning at `localhost:9092`, prints one line per non-conforming entity and a summary, exits 1 if any.
- `check_entity` reports: unknown `type`; attribute not defined by the model; wrong NGSI-LD kind; `unitCode`/`observedAt` on a non-`Property`; `@context` not equal to `[context_url(type), core v1.8]`; id not matching `^urn:ngsi-ld:<type>:<participant>:.+$` when `participant` is given; every official-schema error of `to_key_values(entity)`.

- [ ] **Step 1: Write the failing tests** using the spec section 8 normalized `AirQualityObserved` (with the real pinned context URL) and `VALID` from `sdm_samples`

```python
def test_spec_example_conforms(self):
    self.assertEqual(check_entity(SPEC_EXAMPLE, participant="org-a"), [])
def test_relationship_written_as_property_is_reported(self):  # DeviceMeasurement refDevice as Property
def test_attribute_outside_model_is_reported(self):           # Organization with "email"
def test_schema_violation_is_reported(self):                  # pm25 value -1
def test_wrong_participant_in_id_is_reported(self):            # participant="org-b"
def test_wrong_context_is_reported(self):
def test_kinds_come_from_schema(self):
    self.assertEqual(attribute_kinds("ManufacturingMachineOperation")["machine"], "Relationship")
    self.assertEqual(attribute_kinds("AirQualityObserved")["location"], "GeoProperty")
def test_round_trip_of_valid_samples(self):  # normalize each VALID[t] by the spec 7.5 rules in the test, check == []
```

- [ ] **Step 2: Run** `python -m unittest tests.unit.test_check_curated -v` → FAIL
- [ ] **Step 3: Implement `sdm/check_curated.py`** (consumer via `confluent_kafka`, unique `group.id`, `auto.offset.reset=earliest`, stop after 10 s without messages or `--limit`).
- [ ] **Step 4: Run** → PASS
- [ ] **Step 5: Commit** `git add sdm/check_curated.py tests/unit/test_check_curated.py && git commit -m "feat(sdm): add conformance checker for curated NGSI-LD entities"`

---

### Task 5: One database per participant

**Files:**
- Create: `db/postgres/erp.sql`, `tests/e2e/__init__.py`, `tests/e2e/support.py`, `tests/e2e/test_databases.py`
- Modify: `db/postgres/init.sql` (only creates the databases and includes `erp.sql` in each), `db/mongo/init.js`, `docker-compose.yaml` (mount `./db/postgres/erp.sql:/erp/erp.sql:ro`; publish `127.0.0.1:8091:8091` and `127.0.0.1:8092:8092` on `nifi`)

**Interfaces:**
- Produces (`tests/e2e/support.py`): `PARTICIPANT = os.getenv("E2E_PARTICIPANT", "org-a")`; `CONF = get_participant(PARTICIPANT)`; `require_stack() -> None` (raises `unittest.SkipTest` if Kafka `localhost:9092` or NiFi `https://localhost:8443` is unreachable); `pg_connect(database: str)`; `mongo_db(name: str)`; `post(port: int, path: str, body: bytes) -> int` (to `127.0.0.1`); `Message = namedtuple("Message", "key value headers")`; `class TopicWatcher(topic: str)` — context manager that, on enter, assigns all partitions at their high watermark, and `wait_for(predicate: Callable[[Message], bool], timeout: float = 30) -> Message` (raises `AssertionError` on timeout); `as_json(msg) -> dict`.
- `erp.sql`: current `customers` table, trigger function and seed unchanged; `invoices`/`invoice_lines` removed; new table:

```sql
CREATE TABLE work_orders (
    work_order_id    VARCHAR(12)  PRIMARY KEY,            -- WO-000001
    machine_id       VARCHAR(20)  NOT NULL,               -- OPC-UA object name: PRESS-01, CONVEYOR-01
    operation_type   VARCHAR(20)  NOT NULL DEFAULT 'process',
    description      VARCHAR(200) NOT NULL,
    status           VARCHAR(10)  NOT NULL DEFAULT 'planned'
                     CHECK (status IN ('planned', 'scheduled', 'ongoing', 'finished', 'cancelled')),
    result           VARCHAR(10)  CHECK (result IN ('ok', 'success', 'suspended', 'aborted', 'failed')),
    planned_start_at TIMESTAMPTZ  NOT NULL,
    planned_end_at   TIMESTAMPTZ  NOT NULL,
    started_at       TIMESTAMPTZ,
    ended_at         TIMESTAMPTZ,
    units_planned    INT          NOT NULL CHECK (units_planned > 0),
    units_produced   INT          NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT now()
);  -- + BEFORE UPDATE trigger with touch_updated_at(), + 3 seed rows (planned, ongoing, finished/ok)
```

- `init.sql` (run by psql, so meta-commands work): `CREATE DATABASE erp_org_a; CREATE DATABASE erp_org_b;` then `\connect erp_org_a` `\i /erp/erp.sql` `\connect erp_org_b` `\i /erp/erp.sql`. `init.js`: same products seeded into `inventory_org_a` and `inventory_org_b`.

- [ ] **Step 1: Write the failing test** `tests/e2e/test_databases.py` (for both participants)

```python
def test_erp_tables(self):  # tables == {"customers", "work_orders"}; customers seed has 6 rows
def test_work_order_status_must_be_official(self):
    with self.assertRaises(psycopg.errors.CheckViolation):
        cur.execute("INSERT INTO work_orders (work_order_id, machine_id, description, status, "
                    "planned_start_at, planned_end_at, units_planned) "
                    "VALUES ('WO-T', 'PRESS-01', 't', 'done', now(), now(), 1)")
def test_inventory_has_six_products(self):
    self.assertEqual(mongo_db(CONF["inventory_database"])["products"].count_documents({}), 6)
```

- [ ] **Step 2: Run** `python -m unittest tests.e2e.test_databases -v` → FAIL (databases do not exist)
- [ ] **Step 3: Write `erp.sql`, `init.sql`, `init.js`, compose changes**
- [ ] **Step 4: Reseed** (destroys only the simulated local data): `docker compose rm -sf postgres mongo`, `docker volume rm streamstore_postgres_data streamstore_mongo_data`, `docker compose up -d`
- [ ] **Step 5: Run** the test → PASS
- [ ] **Step 6: Commit** `git add db/ docker-compose.yaml tests/e2e/ && git commit -m "feat(db): one ERP and inventory database per participant, work orders replace invoices"`

---

### Task 6: NiFi participant skeleton

**Files:**
- Create: `nifi/nifi_api.py`, `tests/e2e/test_nifi_setup.py`
- Modify: `nifi/setup_flows.py` (rewrite: participants, legacy cleanup); delete `nifi/*.jolt.json`

**Interfaces:**
- Consumes: `load_participants`, `get_participant` (Task 1); `bundle_schema`, `model_types` (Task 3).
- Produces in `nifi/nifi_api.py` (moved from `setup_flows.py`: `call`, `login`, `wait`, `key_of`, `allowed`, `resolve`, `Group` and its methods `service`, `processor`, `connect`, `chain`, `kafka`, `jolt`, `key_from_json`), plus:
  - `create_parameter_context(token, name: str, params: dict[str, str]) -> str`; `delete_parameter_context(token, name: str) -> None`; `Group.bind_parameter_context(context_id: str) -> None`; `Group.child(name: str, x: int, y: int) -> Group`
  - `Group.schema_registry(name: str, schemas: dict[str, str]) -> str` (StandardJsonSchemaRegistry, one dynamic property per model type, value = JSON text of the bundle)
  - `Group.device_registry(name: str, devices: dict[str, list[float]]) -> str` (SimpleKeyValueLookupService; keys `<device>.lon` / `<device>.lat`)
  - `Group.entry(source: str, x, y) -> processor`: UpdateAttribute setting `participant.id` = `#{participant.id}` and `quarantine.source` = source, then ExtractText `raw.payload` = `(?s)^(.*)$` with Maximum Capture Group Length and Maximum Buffer Size = 1 MB. Returns the UpdateAttribute (its input); `Group.entry_out(entry) -> processor` gives the ExtractText (its output, `matched`; `unmatched` = empty body → quarantine `invalid-json`).
  - `Group.quarantine(kafka_id: str, x, y) -> dict[str, processor]`: one UpdateAttribute per reason (sets `quarantine.reason`, `quarantine.errors` = `${json.validation.errors}` or a fixed text, `quarantine.at` = `${now():format("yyyy-MM-dd'T'HH:mm:ss'Z'", "GMT")}`) → ReplaceText (Always Replace, `${raw.payload}`; its `failure` also goes to the publisher) → PublishKafka `#{participant.id}.cuarentena`, FlowFile Attribute Header Pattern `quarantine\..*`.
  - `Group.sdm_tail(model_type: str, registry_id: str, kafka_id: str, quarantine: dict, x, y) -> processor`: EvaluateJsonPath (`quarantine.entity` = `$.id`, `quarantine.model` = model_type) → ValidateJson (`SCHEMA_NAME_PROPERTY`, Schema Name = the model type literal, the registry; `invalid` → `sdm-invalid`, `failure` → `mapping-failed`) → Jolt 2 `nifi/jolt/<model_type>.ngsi.jolt.json` with `@@SDM_CONTEXT@@` replaced by `context_url(model_type)` before upload (failure → `mapping-failed`) → EvaluateJsonPath `kafka.key` = `$.id` → PublishKafka `#{participant.id}.curated`. Returns the first processor. (A fixed schema name per branch is stricter than `${sdm.type}` in spec 7.3 and equivalent for valid data. `invalid` means the data breaks the official schema; `failure` means it could not be validated at all.)
  - Every PublishKafka: `success` auto-terminated, `failure` connected back to itself.
- `setup_flows.py`: `LEGACY_GROUPS = ("IoT ingestion", "OPC-UA ingestion", "ERP ingestion (PostgreSQL)", "Inventory ingestion (MongoDB)")`; CLI `--participant <id>` (default: all in `participants.json`), `--recreate`; for each participant: skip if the group exists (print `"<id>" already exists: skipped (use --recreate to rebuild it)`), else create Parameter Context `<id>` with `participant.id`, `iot.port`, `opcua.port`, `erp.database`, `inventory.database`, the group `<id>`, and at its level the Kafka service, the schema registry (all 7 bundles) and the device registry; `FLOWS` (filled by Tasks 7–10) builds child groups. Legacy groups are deleted by name on every run (existing `delete_group`), nothing else at the root is touched.
- **Rule for every Jolt spec:** never write `#{` (NiFi parameter syntax; `##{` is its escape and collides with Jolt `#` literals). The participant reaches Jolt only as the FlowFile attribute `${participant.id}`.

- [ ] **Step 1: Write the failing tests** `tests/e2e/test_nifi_setup.py`

```python
def test_legacy_groups_removed(self):        # none of LEGACY_GROUPS among root groups
def test_participant_group_has_parameters(self):
    # group PARTICIPANT bound to context PARTICIPANT with participant.id, iot.port, opcua.port,
    # erp.database, inventory.database equal to participants.json
def test_schema_registry_holds_all_models(self):
    # 7 dynamic properties == model_types(); every value parses as JSON with no "$ref" starting "http"
def test_no_failure_relationship_is_auto_terminated(self):
    # walk all processors under the participant group; autoTerminatedRelationships must not include
    # "failure", "invalid" or "unmatched" (only exception: GetMongo "failure")
def test_rerun_without_recreate_is_noop(self):
    out = run_setup("--participant", PARTICIPANT)   # subprocess
    self.assertIn("already exists: skipped", out)   # and the group id is unchanged
def test_unrelated_root_groups_untouched(self):
    # create root group "keep-me", run setup, assert it still exists, delete it in tearDown
```

- [ ] **Step 2: Run** `python -m unittest tests.e2e.test_nifi_setup -v` → FAIL
- [ ] **Step 3: Implement `nifi/nifi_api.py` and the new `setup_flows.py`** (with `FLOWS = []` for now); delete the old Jolt specs.
- [ ] **Step 4: Deploy** `python nifi/setup_flows.py --participant org-a` → prints the group and no validation errors; the four legacy groups are gone.
- [ ] **Step 5: Run** the tests → PASS (`test_no_failure_relationship_is_auto_terminated` passes trivially until flows exist; it guards Tasks 7–10)
- [ ] **Step 6: Commit** `git add nifi/ tests/e2e/test_nifi_setup.py && git commit -m "feat(nifi): participant groups with parameter contexts and shared SDM services"`

---

### Task 7: IoT HTTP flow and faulty sensor

**Files:**
- Create: `nifi/jolt/iot-vendor-a.kv.jolt.json` (→ IndoorEnvironmentObserved), `nifi/jolt/iot-vendor-b.kv.jolt.json` (→ AirQualityObserved), `nifi/jolt/IndoorEnvironmentObserved.ngsi.jolt.json`, `nifi/jolt/AirQualityObserved.ngsi.jolt.json`, `tests/unit/test_iot_simulator.py`, `tests/e2e/test_iot_http.py`
- Modify: `nifi/setup_flows.py` (add `iot_http_flow`), `iot_simulator.py`

**Interfaces:**
- Consumes: Task 6 builders; `get_participant`.
- Produces: `faulty_reading(rng: random.Random, device_id: str) -> tuple[bytes, str]` in `iot_simulator.py`, second element ∈ {`"curated"`, `"invalid-json"`, `"sdm-invalid"`, `"unknown-device"`}; CLI `--participant` (default `org-a`), devices `TEMP-001`, `TEMP-002`, `AQ-001` and faulty `TEMP-003` (vendor A).
- Flow: ListenHTTP `#{iot.port}` / `iot` → entry(`iot-http`) → EvaluateJsonPath (`vendor.a.id` = `$.id`, `vendor.a.type` = `$.type`, `vendor.b.id` = `$.deviceId`, `vendor.b.kind` = `$.kind`; failure → `invalid-json`) → RouteOnAttribute by the vendor field, as spec 7.3 says (`vendor-a` = `${vendor.a.type:equals('temperature')}`, `vendor-b` = `${vendor.b.kind:equals('air_quality')}`; unmatched, e.g. `"type": "humidity"` → `mapping-failed`) → per vendor: LookupAttribute (`device.lon` = `${vendor.x.id}.lon`, `device.lat` = `${vendor.x.id}.lat`; unmatched → `unknown-device`) → Jolt 1 (location as strings from `${device.lon}`/`${device.lat}`, then `=toDouble`; `relativeHumidity` = `hum`/100; failure → `mapping-failed`) → `sdm_tail(model)`.

- [ ] **Step 1: Write the failing unit tests** `tests/unit/test_iot_simulator.py`

```python
def test_faulty_sensor_covers_every_case(self):
    rng = random.Random(1); seen = {}
    for _ in range(500):
        body, expected = faulty_reading(rng, "TEMP-003"); seen.setdefault(expected, []).append(body)
    self.assertEqual(set(seen), {"curated", "invalid-json", "sdm-invalid", "unknown-device"})
def test_invalid_json_bodies_do_not_parse(self):    # json.loads raises for every "invalid-json"
def test_sdm_invalid_bodies(self):                   # each has temp "N/A", or no "ts", or hum < 0
def test_unknown_device_uses_temp_999(self):         # json.loads(body)["id"] == "TEMP-999"
```

- [ ] **Step 2: Write the failing e2e tests** `tests/e2e/test_iot_http.py` (unique `ts` per test; match curated by key + `dateObserved.value`, quarantine by body)

```python
def test_vendor_a_reading_is_curated(self):
    # POST {"id":"TEMP-001","type":"temperature","temp":21.5,"hum":48.0,"ts":T}
    # key == f"urn:ngsi-ld:IndoorEnvironmentObserved:{PARTICIPANT}:TEMP-001"
    # temperature == {"type":"Property","value":21.5,"unitCode":"CEL","observedAt":T}
    # relativeHumidity value == 0.48; location value coordinates == CONF["devices"]["TEMP-001"]
    # dataProvider value == PARTICIPANT; source value == f"urn:{PARTICIPANT}:iot-http"
    # check_entity(entity, participant=PARTICIPANT) == []
def test_vendor_b_reading_is_curated(self):         # AQ-001 pm25 23 no2 41, unitCode "GQ"
def test_payload_participant_is_ignored(self):      # extra "participant":"org-x" → id has PARTICIPANT, no "participant" attr
def test_truncated_json_is_quarantined(self):       # reason invalid-json, body == sent bytes, source iot-http
def test_temp_not_a_number_is_quarantined(self):    # reason sdm-invalid, model IndoorEnvironmentObserved, errors != ""
def test_missing_ts_is_quarantined(self):           # sdm-invalid
def test_negative_humidity_is_quarantined(self):    # sdm-invalid
def test_unregistered_device_is_quarantined(self):  # TEMP-999 → unknown-device
def test_empty_body_is_quarantined(self):           # b"" → invalid-json
def test_non_utf8_body_is_quarantined(self):        # b"\xff\xfe junk" → invalid-json (body may differ)
def test_large_body_is_quarantined_unchanged(self): # 200 KB invalid JSON → body == sent bytes
def test_unknown_vendor_type_is_quarantined(self):  # {"id":"TEMP-001","type":"humidity","hum":50,"ts":T} → mapping-failed, body == sent bytes
def test_special_characters_survive_quarantine(self):
    # TEMP-999 reading with "note": "Plaza de España $1 \\ ${x}" (UTF-8) → unknown-device,
    # body == sent bytes (ReplaceText and Expression Language must not touch $1, \ or ${x})
```

- [ ] **Step 3: Run both** → FAIL
- [ ] **Step 4: Implement** `faulty_reading` and `--participant` in `iot_simulator.py` (prints each faulty send with its expected outcome); the four Jolt specs; `iot_http_flow` in `FLOWS`.
- [ ] **Step 5: Redeploy** `python nifi/setup_flows.py --participant org-a --recreate`
- [ ] **Step 6: Run** unit + e2e tests and `tests.e2e.test_nifi_setup` → PASS
- [ ] **Step 7: Smoke**: `python iot_simulator.py --count 20` then `python sdm/check_curated.py --participant org-a` → exit 0
- [ ] **Step 8: Commit** `git add nifi/ iot_simulator.py tests/ && git commit -m "feat(nifi): map HTTP sensors to SDM with a quarantine for faulty readings"`

---

### Task 8: OPC-UA flow with engineering units

**Files:**
- Create: `simulators/__init__.py`, `simulators/unece.py`, `nifi/jolt/opcua-measurement.kv.jolt.json`, `nifi/jolt/opcua-machine.kv.jolt.json`, `nifi/jolt/DeviceMeasurement.ngsi.jolt.json`, `nifi/jolt/ManufacturingMachine.ngsi.jolt.json`, `tests/unit/test_unece.py`, `tests/e2e/test_opcua.py`
- Modify: `simulators/opcua_server.py`, `simulators/opcua_agent.py`, `nifi/setup_flows.py` (add `opcua_flow`)

**Interfaces:**
- Produces: `code_to_unit_id(code: str) -> int`, `unit_id_to_code(unit_id: int) -> str` (OPC-UA Part 8: up to 3 ASCII chars packed big-endian into the lower 24 bits).
- Server: `--participant`; endpoint `opc.tcp://127.0.0.1:<opcua_server_port>/<participant>/line-1/`, namespace/ApplicationUri `urn:<participant>:line-1`; `EngineeringUnits` (EUInformation, NamespaceUri `http://www.opcfoundation.org/UA/units/un/cefact`) on `temperature` CEL, `pressure` BAR, `speed` MTS, `motorCurrent` AMP, `cycleCount` C62.
- Agent: `--participant`; reads `EngineeringUnits` once per variable; payload gains top-level `"EngineeringUnits": "<code>"` (omitted for `running`); sends to `127.0.0.1:<opcua_agent_port>/opcua`.
- Flow: ListenHTTP `#{opcua.port}` / `opcua` → entry(`opcua`) → EvaluateJsonPath `opcua.variable` = `$.DisplayName` (failure → `invalid-json`) → RouteOnAttribute `running` vs other → Jolt 1 machine / measurement → `sdm_tail`. `source` = payload `ApplicationUri`; ManufacturingMachine `status` = `"running"`/`"stopped"`, `online` = true.

- [ ] **Step 1: Write the failing unit tests**

```python
def test_known_codes(self):
    self.assertEqual({c: code_to_unit_id(c) for c in ("CEL", "BAR", "MTS", "AMP", "C62")},
                     {"CEL": 4408652, "BAR": 4342098, "MTS": 5067859, "AMP": 4279632, "C62": 4404786})
def test_round_trip(self):  # unit_id_to_code(code_to_unit_id(c)) == c for the five codes and "KG"
```

- [ ] **Step 2: Write the failing e2e tests** `tests/e2e/test_opcua.py` (POST agent-format payloads to `CONF["opcua_agent_port"]`)

```python
def test_measurement_is_curated(self):
    # {"ApplicationUri": f"urn:{P}:line-1", "NodeId": "ns=2;s=PRESS-01.pressure", "Object": "PRESS-01",
    #  "DisplayName": "pressure", "EngineeringUnits": "BAR",
    #  "Value": {"Value": 153.9, "StatusCode": "Good", "SourceTimestamp": T}}
    # key == f"urn:ngsi-ld:DeviceMeasurement:{P}:PRESS-01.pressure"; numValue value 153.9 unitCode "BAR"
    # unit value "BAR"; controlledProperty value "pressure"
    # refDevice == {"type": "Relationship", "object": f"urn:ngsi-ld:ManufacturingMachine:{P}:PRESS-01"}
    # source value == f"urn:{P}:line-1"; check_entity(...) == []
def test_running_false_updates_machine(self):   # key ...ManufacturingMachine:{P}:PRESS-01, status "stopped", online true
def test_non_numeric_value_is_quarantined(self): # "Value": "N/A" → sdm-invalid, model DeviceMeasurement
```

- [ ] **Step 3: Run both** → FAIL
- [ ] **Step 4: Implement** `unece.py`, server and agent changes (simulators add the repo root to `sys.path` to import `participants`), the four Jolt specs, `opcua_flow`.
- [ ] **Step 5: Redeploy** `python nifi/setup_flows.py --participant org-a --recreate`
- [ ] **Step 6: Run** unit + e2e tests → PASS
- [ ] **Step 7: Smoke**: server in one terminal, `python simulators/opcua_agent.py --seconds 10` in another; then `python sdm/check_curated.py --participant org-a` → exit 0. Stop the server.
- [ ] **Step 8: Commit** `git add simulators/ nifi/ tests/ && git commit -m "feat(opcua): publish engineering units and map machines to SDM"`

---

### Task 9: ERP flow and work orders simulator

**Files:**
- Create: `nifi/jolt/erp-customers.kv.jolt.json`, `nifi/jolt/erp-work-orders.kv.jolt.json`, `nifi/jolt/Organization.ngsi.jolt.json`, `nifi/jolt/ManufacturingMachineOperation.ngsi.jolt.json`, `tests/e2e/test_erp.py`
- Modify: `nifi/setup_flows.py` (add `erp_flow`), `simulators/db_simulator.py`

**Interfaces:**
- Flow: DBCP `jdbc:postgresql://postgres:5432/#{erp.database}`; JsonRecordSetWriter with **Suppress Null Values = Always Suppress** (a JSON `null` would fail the official `string` types; absent is valid) and the current date/timestamp formats; per table (`customers`, `work_orders`, max-value column `updated_at`, every 10 s): QueryDatabaseTableRecord → SplitJson `$.*` → entry(`erp`) → Jolt 1 → `sdm_tail`. Mapping per spec 7.1; `operationType` = `[operation_type]`; `operationOutput` = `{"unitsPlanned", "unitsProduced"}`; `dateCreated`/`dateModified` from `created_at`/`updated_at`; `source` = `urn:<participant>:erp`.
- `db_simulator.py`: `--participant`; DSNs use the participant databases; removes `sale`/`pay_invoice`; adds `create_work_order`, `start_work_order` (`ongoing`, `started_at`), `finish_work_order` (`finished`, `result` `ok` or `failed`, `units_produced`, `ended_at`), `cancel_work_order`, `dispatch` (takes units out of a warehouse in Mongo); keeps `update_customer`, `new_customer`, `restock`. Ids `WO-%06d`, machines `PRESS-01` / `CONVEYOR-01`.

- [ ] **Step 1: Write the failing e2e tests** `tests/e2e/test_erp.py` (insert rows with random ids, delete them in `tearDown`; timeout 40 s)

```python
def test_new_customer_is_curated(self):
    # key == f"urn:ngsi-ld:Organization:{P}:{cid}"; legalName and name == row name; taxID == tax_id
    # address value has streetAddress, addressLocality, postalCode, addressCountry
    # no "email", "phone" or "segment" attribute; check_entity(...) == []
def test_planned_work_order_is_curated(self):
    # key ...ManufacturingMachineOperation:{P}:{woid}; status value "planned"; operationType value ["process"]
    # machine == {"type": "Relationship", "object": f"urn:ngsi-ld:ManufacturingMachine:{P}:PRESS-01"}
    # operationOutput value == {"unitsPlanned": 300, "unitsProduced": 0}; no "startedAt", no "result"
def test_work_order_update_is_published_again(self):  # UPDATE status='ongoing', started_at=now() → status "ongoing" with startedAt
```

- [ ] **Step 2: Run** → FAIL
- [ ] **Step 3: Implement** the Jolt specs, `erp_flow`, simulator changes.
- [ ] **Step 4: Redeploy** `python nifi/setup_flows.py --participant org-a --recreate`
- [ ] **Step 5: Run** e2e tests → PASS
- [ ] **Step 6: Smoke**: `python simulators/db_simulator.py --count 5` (prints work order and dispatch lines, no invoices) then `python sdm/check_curated.py --participant org-a` → exit 0
- [ ] **Step 7: Commit** `git add nifi/ simulators/db_simulator.py tests/e2e/test_erp.py && git commit -m "feat(erp): map customers and work orders to SDM, drop invoices"`

---

### Task 10: Inventory flow with per-item quarantine

**Files:**
- Create: `nifi/jolt/inventory-products.kv.jolt.json`, `nifi/jolt/InventoryItem.ngsi.jolt.json`, `tests/e2e/test_inventory.py`
- Modify: `nifi/setup_flows.py` (add `inventory_flow`)

**Interfaces:**
- Flow: GetMongo (`#{inventory.database}`.`products`, projection `{"_id": 0}`, every 60 s) → entry(`inventory`) → Jolt 1 (array of InventoryItem, one per `stock` entry; id `urn:ngsi-ld:InventoryItem:${participant.id}:<sku>.<warehouse>`; failure → `mapping-failed`) → check that the array is not empty (e.g. EvaluateJsonPath `item.count` = `$.length()` + RouteOnAttribute `${item.count:gt(0)}`; empty or missing → `mapping-failed`) → SplitJson `$.*` (children keep `raw.payload`) → `sdm_tail("InventoryItem")`. `source` = `urn:<participant>:inventory`.

- [ ] **Step 1: Write the failing e2e tests** `tests/e2e/test_inventory.py` (insert test products with random SKUs into `CONF["inventory_database"]`, delete them in `tearDown`; timeout 90 s)

```python
def test_product_becomes_one_item_per_warehouse(self):
    # stock MAD-01 qty 5, BCN-01 qty 7 → keys ...InventoryItem:{P}:{sku}.MAD-01 and .BCN-01
    # physicalStock values 5 and 7; warehouseID and itemNumber; check_entity(...) == []
def test_invalid_item_is_quarantined_alone(self):
    # MAD-01 quantity "lots", BCN-01 quantity 3 → BCN-01 item curated;
    # quarantine message with quarantine.entity == f"urn:ngsi-ld:InventoryItem:{P}:{sku}.MAD-01",
    # reason sdm-invalid, body is the whole product document (both warehouses present)
def test_product_without_stock_is_quarantined(self):  # no "stock" field → mapping-failed, body has the sku
```

- [ ] **Step 2: Run** → FAIL
- [ ] **Step 3: Implement** the Jolt specs and `inventory_flow`.
- [ ] **Step 4: Redeploy** `python nifi/setup_flows.py --participant org-a --recreate`
- [ ] **Step 5: Run** all e2e tests → PASS (including `test_nifi_setup`)
- [ ] **Step 6: Commit** `git add nifi/ tests/e2e/test_inventory.py && git commit -m "feat(inventory): map stock to one SDM InventoryItem per warehouse"`

---

### Task 11: Kafka Connect sinks, legacy cleanup and docs

**Files:**
- Create: `connect/register_sinks.py`, `tests/unit/test_register_sinks.py`
- Delete: `connect/iot-file-sink.json`, `connect/erp-file-sink.json`, `connect/inventory-file-sink.json`
- Modify: `README.md`, `CLAUDE.md`

**Interfaces:**
- Produces: `sink_configs(participants: dict[str, dict]) -> dict[str, dict]` — per topic `<p>.curated` / `<p>.cuarentena` a connector named `<topic>-file-sink` with `FileStreamSinkConnector`, `tasks.max` `1`, `topics` = topic, `file` = `/data/output/<topic>.jsonl`. CLI: PUTs every config to `http://127.0.0.1:8083/connectors/<name>/config` and DELETEs `iot-file-sink`, `erp-file-sink`, `inventory-file-sink` (404 ignored).

- [ ] **Step 1: Write the failing test**

```python
def test_two_sinks_per_participant(self):
    cfg = sink_configs({"org-a": {}, "org-b": {}})
    self.assertEqual(sorted(cfg), ["org-a.cuarentena-file-sink", "org-a.curated-file-sink",
                                   "org-b.cuarentena-file-sink", "org-b.curated-file-sink"])
    self.assertEqual(cfg["org-a.curated-file-sink"]["file"], "/data/output/org-a.curated.jsonl")
```

- [ ] **Step 2: Run** `python -m unittest tests.unit.test_register_sinks -v` → FAIL
- [ ] **Step 3: Implement** `register_sinks.py`; delete the old JSON configs.
- [ ] **Step 4: Apply**: `docker ps` shows `connect` healthy (it was `unhealthy` on 2026-12-15: check `docker logs connect` first), then `python connect/register_sinks.py`; `curl -s 127.0.0.1:8083/connectors` lists only the new sinks; delete the old topics: `docker exec kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic 'iot\.measurements|erp\..*|inventory\.stock'`
- [ ] **Step 5: Update docs**: README and CLAUDE.md (architecture diagram, participants table, sources → SDM types table, topics and quarantine headers, message example from spec section 8, new commands: `fetch_sdm.py --verify`, `setup_flows.py --participant`, simulators `--participant`, `register_sinks.py`, `check_curated.py`, consumer with `--property print.headers=true`, reseed with volumes; roadmap: Phase 2 done).
- [ ] **Step 6: Run** the unit test → PASS
- [ ] **Step 7: Commit** `git add connect/ README.md CLAUDE.md tests/unit/test_register_sinks.py && git commit -m "docs: document participants, SDM topics and quarantine; add per-topic sinks"`

---

### Task 12: Bring up org-b and final verification

**Files:**
- Create: `tests/e2e/test_participants.py`

**Interfaces:**
- Consumes: everything above.

- [ ] **Step 1: Write the failing e2e test** `tests/e2e/test_participants.py`

```python
def test_same_local_id_gives_different_entities(self):
    # POST the same vendor-B AQ-001 reading (same T) to org-a 8081 and org-b 8091
    # org-a.curated key == "urn:ngsi-ld:AirQualityObserved:org-a:AQ-001"
    # org-b.curated key == "urn:ngsi-ld:AirQualityObserved:org-b:AQ-001"
def test_no_cross_participant_leak(self):
    # after a POST to org-a only, org-b.curated receives no key containing ":org-a:" within 15 s
```

- [ ] **Step 2: Run** `python -m unittest tests.e2e.test_participants -v` → FAIL (org-b not deployed)
- [ ] **Step 3: Deploy org-b**: `python nifi/setup_flows.py --participant org-b`
- [ ] **Step 4: Run** the test → PASS; then the whole e2e suite for org-b: `E2E_PARTICIPANT=org-b python -m unittest discover -s tests/e2e -t . -v` → PASS
- [ ] **Step 5: Final verification**: `python -m unittest discover -s tests/unit -t . -v`; `python sdm/fetch_sdm.py --verify`; run every simulator for both participants (one terminal each) for a minute; `python sdm/check_curated.py --participant org-a` and `--participant org-b` → exit 0; `org-a.cuarentena` holds only the faulty-sensor and test inputs. Stop every simulator and OPC-UA server started here.
- [ ] **Step 6: Commit** `git add tests/e2e/test_participants.py && git commit -m "test(e2e): two participants publish non-colliding entities"`
