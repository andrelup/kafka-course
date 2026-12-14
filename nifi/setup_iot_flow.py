"""Creates the IoT ingestion flow in NiFi through its REST API.

Flow (inside the "IoT ingestion" process group):

    ListenHTTP (:8081/iot)  ->  JoltTransformJSON (raw -> common model)  ->  PublishKafka (iot.measurements)

Run once, with the containers up:  python nifi/setup_iot_flow.py
"""
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

def load_dotenv(path=Path(__file__).resolve().parent.parent / ".env"):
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
TOPIC = "iot.measurements"
GROUP_NAME = "IoT ingestion"
JOLT_SPEC = Path(__file__).with_name("iot_model.jolt.json").read_text(encoding="utf-8")

# Local development only: NiFi runs on localhost with a self-signed certificate.
CTX = ssl._create_unverified_context()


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


def key_of(descriptors, *names):
    """Return the property key whose name or display name matches one of `names`."""
    for key, d in descriptors.items():
        if key in names or d.get("displayName") in names:
            return key
    raise SystemExit(f"Property {names} not found. Available: {[d.get('displayName') for d in descriptors.values()]}")


def create_processor(token, group, ptype, name, y):
    return call("POST", f"/process-groups/{group}/processors", token, {
        "revision": {"version": 0},
        "component": {"type": ptype, "name": name, "position": {"x": 0, "y": y}},
    })


def configure(token, proc, properties, auto_terminate=()):
    return call("PUT", f"/processors/{proc['id']}", token, {
        "revision": proc["revision"],
        "component": {"id": proc["id"], "config": {
            "properties": properties, "autoTerminatedRelationships": list(auto_terminate)}},
    })


def connect(token, group, src, dst, relationships):
    call("POST", f"/process-groups/{group}/connections", token, {
        "revision": {"version": 0},
        "component": {
            "source": {"id": src["id"], "groupId": group, "type": "PROCESSOR"},
            "destination": {"id": dst["id"], "groupId": group, "type": "PROCESSOR"},
            "selectedRelationships": relationships,
        },
    })


def main():
    token = login()
    root = call("GET", "/flow/process-groups/root", token)["processGroupFlow"]
    for pg in root["flow"]["processGroups"]:
        if pg["component"]["name"] == GROUP_NAME:
            raise SystemExit(f'"{GROUP_NAME}" already exists in NiFi. Delete it in the UI to recreate it.')

    group = call("POST", f"/process-groups/{root['id']}/process-groups", token, {
        "revision": {"version": 0},
        "component": {"name": GROUP_NAME, "position": {"x": 600, "y": 0}},
    })["id"]

    # Kafka connection service, scoped to the group
    cs = call("POST", f"/process-groups/{group}/controller-services", token, {
        "revision": {"version": 0},
        "component": {"type": "org.apache.nifi.kafka.service.Kafka3ConnectionService", "name": "Kafka (IoT)"},
    })
    cs = call("PUT", f"/controller-services/{cs['id']}", token, {
        "revision": cs["revision"],
        "component": {"id": cs["id"], "properties": {
            key_of(cs["component"]["descriptors"], "Bootstrap Servers", "bootstrap.servers"): KAFKA_BOOTSTRAP}},
    })
    call("PUT", f"/controller-services/{cs['id']}/run-status", token,
         {"revision": cs["revision"], "state": "ENABLED"})

    # 1. Receive readings over HTTP
    listen = create_processor(token, group, "org.apache.nifi.processors.standard.ListenHTTP",
                              "Receive device readings (HTTP)", 0)
    d = listen["component"]["config"]["descriptors"]
    listen = configure(token, listen, {
        key_of(d, "Listening Port"): "8081",
        key_of(d, "Base Path"): "iot",
    })

    # 2. Normalize every vendor format into the common model
    jolt = create_processor(token, group, "org.apache.nifi.processors.jolt.JoltTransformJSON",
                            "Normalize to project model", 220)
    d = jolt["component"]["config"]["descriptors"]
    dsl_key = key_of(d, "Jolt Transform", "Jolt Transformation DSL", "Jolt Transform DSL")
    chain = next(v["allowableValue"]["value"] for v in d[dsl_key]["allowableValues"]
                 if "chain" in v["allowableValue"]["value"].lower())
    jolt = configure(token, jolt, {
        dsl_key: chain,
        key_of(d, "Jolt Specification"): JOLT_SPEC,
    }, auto_terminate=["failure"])

    # 3. Publish to the Kafka event bus
    publish = create_processor(token, group, "org.apache.nifi.kafka.processors.PublishKafka",
                               "Publish to Kafka", 440)
    d = publish["component"]["config"]["descriptors"]
    props = {
        key_of(d, "Kafka Connection Service"): cs["id"],
        key_of(d, "Topic Name"): TOPIC,
    }
    try:
        props[key_of(d, "Transactions Enabled")] = "false"
    except SystemExit:
        pass
    publish = configure(token, publish, props, auto_terminate=["success", "failure"])

    connect(token, group, listen, jolt, ["success"])
    connect(token, group, jolt, publish, ["success"])

    call("PUT", f"/flow/process-groups/{group}", token, {"id": group, "state": "RUNNING"})
    for p in (listen, jolt, publish):
        cur = call("GET", f"/processors/{p['id']}", token)["component"]
        print(f"{cur['name']}: {cur['state']} {cur.get('validationErrors') or ''}")


if __name__ == "__main__":
    main()
