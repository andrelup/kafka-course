"""Creates the NiFi ingestion flows through the NiFi REST API, one process group per source.

  IoT ingestion                  ListenHTTP :8081/iot    -> Jolt -> PublishKafka iot.measurements
  OPC-UA ingestion               ListenHTTP :8082/opcua  -> Jolt -> PublishKafka iot.measurements
  ERP ingestion (PostgreSQL)     per table: QueryDatabaseTableRecord -> SplitJson -> Jolt
                                            -> EvaluateJsonPath (key) -> PublishKafka erp.<table>
  Inventory ingestion (MongoDB)  GetMongo (snapshot every 60 s) -> Jolt -> EvaluateJsonPath (key)
                                            -> PublishKafka inventory.stock

Groups that already exist are skipped. --recreate deletes them first (their queued data
and the incremental state of QueryDatabaseTableRecord are lost).

Run with the containers up:  python nifi/setup_flows.py [--recreate] [--only MongoDB]
"""
import argparse
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent


def load_dotenv(path=HERE.parent / ".env"):
    """Read KEY=VALUE lines from the project's .env without overriding real env vars."""
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())


load_dotenv()
BASE = "https://localhost:8443/nifi-api"
USER = os.getenv("NIFI_USERNAME", "admin")
PASSWORD = os.getenv("NIFI_PASSWORD") or sys.exit("Set NIFI_PASSWORD in .env (see .env.example)")
KAFKA_BOOTSTRAP = "kafka:29092"   # internal Docker listener

# Source databases, as seen from the NiFi container
POSTGRES_URL = f"jdbc:postgresql://postgres:5432/{os.getenv('POSTGRES_DB', 'nebula')}"
POSTGRES_USER = os.getenv("POSTGRES_USER", "nebula")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD") or sys.exit("Set POSTGRES_PASSWORD in .env")
POSTGRES_DRIVER = "/opt/nifi/drivers/postgresql.jar"   # added by nifi/Dockerfile
MONGO_URI = "mongodb://mongo:27017/?authSource=admin"
MONGO_USER = os.getenv("MONGO_USER", "nebula")
MONGO_PASSWORD = os.getenv("MONGO_PASSWORD") or sys.exit("Set MONGO_PASSWORD in .env")

# ERP tables read incrementally. The maximum-value column is what NiFi remembers between runs:
# updated_at catches inserts and updates, line_id only inserts (invoice lines never change).
ERP_TABLES = [
    # table,          max-value column, topic,              Kafka key,        Jolt spec
    ("customers",     "updated_at",     "erp.customers",     "$.customerId",   "erp_customers.jolt.json"),
    ("invoices",      "updated_at",     "erp.invoices",      "$.invoiceId",    "erp_invoices.jolt.json"),
    ("invoice_lines", "line_id",        "erp.invoice-lines", "$.invoiceId",    "erp_invoice_lines.jolt.json"),
]

# Local development only: NiFi runs on localhost with a self-signed certificate.
CTX = ssl._create_unverified_context()


# --------------------------------------------------------------------------- REST helpers

def call(method, path, token=None, body=None, form=None):
    headers, data = {}, None
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    if form is not None:
        data = urllib.parse.urlencode(form).encode()
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, context=CTX) as r:
            txt = r.read().decode()
    except urllib.error.HTTPError as e:
        raise SystemExit(f"{method} {path} -> {e.code}: {e.read().decode()}")
    try:
        return json.loads(txt)
    except ValueError:
        return txt


def login():
    for _ in range(36):  # NiFi can take a minute to start
        try:
            return call("POST", "/access/token", form={"username": USER, "password": PASSWORD})
        except (SystemExit, OSError):
            time.sleep(5)
    raise SystemExit("NiFi is not reachable on https://localhost:8443")


def wait(check, what, timeout=60):
    for _ in range(timeout):
        if check():
            return
        time.sleep(1)
    raise SystemExit(f"Timed out waiting for {what}")


def key_of(descriptors, *names):
    """Return the property key whose name or display name matches one of `names`."""
    for key, d in descriptors.items():
        if key in names or d.get("displayName") in names:
            return key
    raise SystemExit(f"Property {names} not found. Available: {[d.get('displayName') for d in descriptors.values()]}")


def allowed(descriptor, text):
    """Return the allowable value whose value or display name contains `text`."""
    for v in descriptor.get("allowableValues") or []:
        av = v["allowableValue"]
        if text.lower() in av["value"].lower() or text.lower() in av.get("displayName", "").lower():
            return av["value"]
    raise SystemExit(f"No allowable value like {text!r} in {descriptor.get('displayName')}")


def resolve(descriptors, props):
    """Map {display name (or tuple of candidates): value} to {property key: value}.
    Names starting with '+' are dynamic properties and are passed through as they are."""
    out = {}
    for names, value in props.items():
        if isinstance(names, str) and names.startswith("+"):
            out[names[1:]] = value
        else:
            out[key_of(descriptors, *(names if isinstance(names, tuple) else (names,)))] = value
    return out


# --------------------------------------------------------------------------- components

class Group:
    def __init__(self, token, group_id):
        self.token, self.id = token, group_id

    def service(self, ptype, name, props):
        """Create, configure and enable a controller service scoped to this group."""
        cs = call("POST", f"/process-groups/{self.id}/controller-services", self.token, {
            "revision": {"version": 0}, "component": {"type": ptype, "name": name}})
        d = cs["component"]["descriptors"]
        props = {k: (v(d) if callable(v) else v) for k, v in props.items()}
        cs = call("PUT", f"/controller-services/{cs['id']}", self.token, {
            "revision": cs["revision"], "component": {"id": cs["id"], "properties": resolve(d, props)}})
        call("PUT", f"/controller-services/{cs['id']}/run-status", self.token,
             {"revision": cs["revision"], "state": "ENABLED"})

        def enabled():
            c = call("GET", f"/controller-services/{cs['id']}", self.token)["component"]
            if c.get("validationErrors"):
                raise SystemExit(f"{name}: {c['validationErrors']}")
            return c["state"] == "ENABLED"
        wait(enabled, f"controller service {name}")
        return cs["id"]

    def processor(self, ptype, name, x, y, props=None, auto_terminate=(), schedule=None):
        """Create and configure a processor. `props` values may be callables(descriptors)."""
        p = call("POST", f"/process-groups/{self.id}/processors", self.token, {
            "revision": {"version": 0},
            "component": {"type": ptype, "name": name, "position": {"x": x, "y": y}}})
        d = p["component"]["config"]["descriptors"]
        props = {k: (v(d) if callable(v) else v) for k, v in (props or {}).items()}
        config = {"properties": resolve(d, props), "autoTerminatedRelationships": list(auto_terminate)}
        if schedule:
            config["schedulingPeriod"] = schedule
        return call("PUT", f"/processors/{p['id']}", self.token, {
            "revision": p["revision"], "component": {"id": p["id"], "config": config}})

    def connect(self, src, dst, relationships):
        call("POST", f"/process-groups/{self.id}/connections", self.token, {
            "revision": {"version": 0},
            "component": {
                "source": {"id": src["id"], "groupId": self.id, "type": "PROCESSOR"},
                "destination": {"id": dst["id"], "groupId": self.id, "type": "PROCESSOR"},
                "selectedRelationships": relationships}})

    def chain(self, *steps):
        """Connect processors in a row: chain(p1, "success", p2, "matched", p3)."""
        for i in range(0, len(steps) - 2, 2):
            self.connect(steps[i], steps[i + 2], [steps[i + 1]])

    def kafka(self, name):
        return self.service("org.apache.nifi.kafka.service.Kafka3ConnectionService", name,
                            {("Bootstrap Servers", "bootstrap.servers"): KAFKA_BOOTSTRAP})

    def jolt(self, name, spec_file, x, y):
        def dsl_chain(d):
            return allowed(d[key_of(d, "Jolt Transform", "Jolt Transformation DSL", "Jolt Transform DSL")], "chain")
        return self.processor("org.apache.nifi.processors.jolt.JoltTransformJSON", name, x, y, {
            ("Jolt Transform", "Jolt Transformation DSL", "Jolt Transform DSL"): dsl_chain,
            "Jolt Specification": (HERE / spec_file).read_text(encoding="utf-8"),
        }, auto_terminate=["failure"])

    def key_from_json(self, json_path, x, y):
        """EvaluateJsonPath: copy one JSON field into the kafka.key attribute."""
        return self.processor("org.apache.nifi.processors.standard.EvaluateJsonPath",
                              f"Extract Kafka key ({json_path})", x, y, {
                                  "Destination": lambda d: allowed(d[key_of(d, "Destination")], "attribute"),
                                  "+kafka.key": json_path,
                              }, auto_terminate=["unmatched", "failure"])

    def publish(self, kafka_cs, topic, x, y, keyed=False):
        props = {"Kafka Connection Service": kafka_cs, "Topic Name": topic}
        p = self.processor("org.apache.nifi.kafka.processors.PublishKafka", f"Publish to {topic}", x, y)
        d = p["component"]["config"]["descriptors"]
        if any(v.get("displayName") == "Transactions Enabled" for v in d.values()):
            props["Transactions Enabled"] = "false"
        if keyed:
            props["Kafka Key"] = "${kafka.key}"
        props = {k: (v(d) if callable(v) else v) for k, v in props.items()}
        return call("PUT", f"/processors/{p['id']}", self.token, {
            "revision": p["revision"], "component": {"id": p["id"], "config": {
                "properties": resolve(d, props), "autoTerminatedRelationships": ["success", "failure"]}}})


# --------------------------------------------------------------------------- flows

def iot_http_flow(g):
    kafka = g.kafka("Kafka (IoT)")
    listen = g.processor("org.apache.nifi.processors.standard.ListenHTTP", "Receive device readings (HTTP)", 0, 0,
                         {"Listening Port": "8081", "Base Path": "iot"})
    jolt = g.jolt("Normalize to project model", "iot_model.jolt.json", 0, 220)
    publish = g.publish(kafka, "iot.measurements", 0, 440)
    g.chain(listen, "success", jolt, "success", publish)


def opcua_flow(g):
    kafka = g.kafka("Kafka (OPC-UA)")
    listen = g.processor("org.apache.nifi.processors.standard.ListenHTTP", "Receive OPC-UA data changes (agent)", 0, 0,
                         {"Listening Port": "8082", "Base Path": "opcua"})
    jolt = g.jolt("Normalize to project model", "opcua_model.jolt.json", 0, 220)
    publish = g.publish(kafka, "iot.measurements", 0, 440)
    g.chain(listen, "success", jolt, "success", publish)


def erp_postgres_flow(g):
    kafka = g.kafka("Kafka (ERP)")
    dbcp = g.service("org.apache.nifi.dbcp.DBCPConnectionPool", "PostgreSQL (ERP)", {
        "Database Connection URL": POSTGRES_URL,
        "Database Driver Class Name": "org.postgresql.Driver",
        ("Database Driver Location(s)", "Database Driver Locations"): POSTGRES_DRIVER,
        "Database User": POSTGRES_USER,
        "Password": POSTGRES_PASSWORD,
    })
    writer = g.service("org.apache.nifi.json.JsonRecordSetWriter", "JSON writer (ERP)", {
        "Date Format": "yyyy-MM-dd",
        "Timestamp Format": "yyyy-MM-dd'T'HH:mm:ssxxx",
    })
    for i, (table, max_col, topic, key_path, spec) in enumerate(ERP_TABLES):
        x = i * 450
        query = g.processor("org.apache.nifi.processors.standard.QueryDatabaseTableRecord",
                            f"Read new/changed rows: {table}", x, 0, {
                                "Database Connection Pooling Service": dbcp,
                                "Table Name": table,
                                "Maximum-value Columns": max_col,
                                "Record Writer": writer,
                                "Use Avro Logical Types": "true",   # numbers and dates keep their types
                            }, schedule="10 sec")
        split = g.processor("org.apache.nifi.processors.standard.SplitJson", "One message per row", x, 200,
                            {"JsonPath Expression": "$.*"}, auto_terminate=["original", "failure"])
        jolt = g.jolt(f"Map {table} to project model", spec, x, 400)
        key = g.key_from_json(key_path, x, 600)
        publish = g.publish(kafka, topic, x, 800, keyed=True)
        g.chain(query, "success", split, "split", jolt, "success", key, "matched", publish)


def inventory_mongo_flow(g):
    kafka = g.kafka("Kafka (Inventory)")
    mongo = g.service("org.apache.nifi.mongodb.MongoDBControllerService", "MongoDB (Inventory)", {
        "Mongo URI": MONGO_URI,
        "Database User": MONGO_USER,
        "Password": MONGO_PASSWORD,
    })
    get = g.processor("org.apache.nifi.processors.mongodb.GetMongo", "Stock snapshot (all products)", 0, 0, {
        "Client Service": mongo,
        "Mongo Database Name": "inventory",
        "Mongo Collection Name": "products",
        "Projection": '{"_id": 0}',
        "JSON Type": lambda d: allowed(d[key_of(d, "JSON Type")], "standard"),
        "Date Format": "yyyy-MM-dd'T'HH:mm:ssXXX",   # SimpleDateFormat: UTC is written as "Z"
    }, auto_terminate=["original", "failure"], schedule="60 sec")
    jolt = g.jolt("Add project metadata", "inventory_stock.jolt.json", 0, 220)
    key = g.key_from_json("$.sku", 0, 440)
    publish = g.publish(kafka, "inventory.stock", 0, 660, keyed=True)
    g.chain(get, "success", jolt, "success", key, "matched", publish)


FLOWS = [
    ("IoT ingestion", iot_http_flow, 0),
    ("OPC-UA ingestion", opcua_flow, 300),
    ("ERP ingestion (PostgreSQL)", erp_postgres_flow, 600),
    ("Inventory ingestion (MongoDB)", inventory_mongo_flow, 900),
]


# --------------------------------------------------------------------------- group lifecycle

def delete_group(token, group_id, name):
    call("PUT", f"/flow/process-groups/{group_id}", token, {"id": group_id, "state": "STOPPED"})
    call("PUT", f"/flow/process-groups/{group_id}/controller-services", token, {"id": group_id, "state": "DISABLED"})
    wait(lambda: all(cs["component"]["state"] == "DISABLED" for cs in call(
        "GET", f"/flow/process-groups/{group_id}/controller-services?includeAncestorGroups=false",
        token)["controllerServices"]), f"services of {name} to disable")
    drop = call("POST", f"/process-groups/{group_id}/empty-all-connections-requests", token)["dropRequest"]
    wait(lambda: call("GET", f"/process-groups/{group_id}/empty-all-connections-requests/{drop['id']}",
                      token)["dropRequest"]["finished"], f"queues of {name} to empty")
    call("DELETE", f"/process-groups/{group_id}/empty-all-connections-requests/{drop['id']}", token)
    for _ in range(30):   # processors may still be finishing their last run
        version = call("GET", f"/process-groups/{group_id}", token)["revision"]["version"]
        try:
            call("DELETE", f"/process-groups/{group_id}?version={version}", token)
            print(f"Deleted {name}")
            return
        except SystemExit:
            time.sleep(1)
    raise SystemExit(f"Could not delete {name}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--recreate", action="store_true", help="delete and recreate the groups that exist")
    parser.add_argument("--only", help="only the groups whose name contains this text, e.g. --only MongoDB")
    args = parser.parse_args()

    token = login()
    root = call("GET", "/flow/process-groups/root", token)["processGroupFlow"]
    existing = {pg["component"]["name"]: pg["id"] for pg in root["flow"]["processGroups"]}

    for name, build, y in FLOWS:
        if args.only and args.only.lower() not in name.lower():
            continue
        if name in existing:
            if not args.recreate:
                print(f'"{name}" already exists: skipped (use --recreate to rebuild it)')
                continue
            delete_group(token, existing[name], name)
        group_id = call("POST", f"/process-groups/{root['id']}/process-groups", token, {
            "revision": {"version": 0}, "component": {"name": name, "position": {"x": 600, "y": y}}})["id"]
        build(Group(token, group_id))
        call("PUT", f"/flow/process-groups/{group_id}", token, {"id": group_id, "state": "RUNNING"})

        print(f"{name}:")
        for p in call("GET", f"/process-groups/{group_id}/processors", token)["processors"]:
            c = p["component"]
            print(f"  {c['name']}: {c['state']} {c.get('validationErrors') or ''}")


if __name__ == "__main__":
    main()
