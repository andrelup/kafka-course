"""NiFi REST API helpers and the Group builder used by setup_flows.py.

The builders only use parameters (#{...}) for what changes between participants (participant id,
topics, ports, databases), so the same calls build the flows of every participant group.

Common shape of a source flow (spec 7.3), built by the source flows in setup_flows.py:

  listener / query ─ entry(source) ─ entry_out ─ [parse, lookup, Jolt 1] ─ sdm_tail(model)
  every failure ─ quarantine[reason] ─ restore original body ─ PublishKafka #{participant.id}.cuarentena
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

from sdm.bundle import context_url

HERE = Path(__file__).resolve().parent
JOLT_DIR = HERE / "jolt"


def load_dotenv(path=HERE.parent / ".env"):
    """Read KEY=VALUE lines from the project's .env without overriding real env vars."""
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())


load_dotenv()
# 127.0.0.1, not localhost: on Windows localhost tries IPv6 first (+2 s per request). Without the
# localhost Host header NiFi rejects a request sent to the IP address (400 Invalid SNI).
BASE = "https://127.0.0.1:8443/nifi-api"
HOST_HEADER = "localhost:8443"
USER = os.getenv("NIFI_USERNAME", "admin")
PASSWORD = os.getenv("NIFI_PASSWORD") or sys.exit("Set NIFI_PASSWORD in .env (see .env.example)")
KAFKA_BOOTSTRAP = "kafka:29092"   # internal Docker listener

# Local development only: NiFi runs on localhost with a self-signed certificate.
CTX = ssl._create_unverified_context()

UPDATE_ATTRIBUTE = "org.apache.nifi.processors.attributes.UpdateAttribute"
EXTRACT_TEXT = "org.apache.nifi.processors.standard.ExtractText"
REPLACE_TEXT = "org.apache.nifi.processors.standard.ReplaceText"
EVALUATE_JSON_PATH = "org.apache.nifi.processors.standard.EvaluateJsonPath"
VALIDATE_JSON = "org.apache.nifi.processors.standard.ValidateJson"
JOLT_TRANSFORM = "org.apache.nifi.processors.jolt.JoltTransformJSON"
PUBLISH_KAFKA = "org.apache.nifi.kafka.processors.PublishKafka"

MAX_BODY = 1024 * 1024   # the original body kept in raw.payload is cut at 1 MB

# quarantine.errors per reason: the validator's message, or a fixed text for the other reasons
QUARANTINE_ERRORS = {
    "invalid-json": "The body is empty or is not valid JSON",
    "unknown-device": "The device is not in the participant's device registry",
    "mapping-failed": "The input could not be mapped to its Smart Data Model",
    "sdm-invalid": "${json.validation.errors}",
}
QUARANTINE_AT = """${now():format("yyyy-MM-dd'T'HH:mm:ss'Z'", "GMT")}"""


# --------------------------------------------------------------------------- REST helpers

def call(method, path, token=None, body=None, form=None):
    headers, data = {"Host": HOST_HEADER}, None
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
    raise SystemExit(f"NiFi is not reachable on {BASE}")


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


# --------------------------------------------------------------------------- parameter contexts

def create_parameter_context(token, name: str, params: dict[str, str]) -> str:
    """Create a Parameter Context with plain (not sensitive) parameters and return its id."""
    return call("POST", "/parameter-contexts", token, {
        "revision": {"version": 0},
        "component": {"name": name, "parameters": [
            {"parameter": {"name": key, "value": value, "sensitive": False}} for key, value in params.items()]}})["id"]


def delete_parameter_context(token, name: str) -> None:
    """Delete the Parameter Context with this name, if there is one (it must not be bound to any group)."""
    for ctx in call("GET", "/flow/parameter-contexts", token)["parameterContexts"]:
        if ctx["component"]["name"] == name:
            call("DELETE", f"/parameter-contexts/{ctx['id']}?version={ctx['revision']['version']}", token)
            print(f'Deleted Parameter Context "{name}"')


# --------------------------------------------------------------------------- components

class Group:
    def __init__(self, token, group_id):
        self.token, self.id = token, group_id
        self._entry_outputs = {}   # entry UpdateAttribute id -> its ExtractText

    def bind_parameter_context(self, context_id: str) -> None:
        revision = call("GET", f"/process-groups/{self.id}", self.token)["revision"]
        call("PUT", f"/process-groups/{self.id}", self.token, {
            "revision": revision, "component": {"id": self.id, "parameterContext": {"id": context_id}}})

    def child(self, name: str, x: int, y: int) -> "Group":
        """Create a child group bound to the same Parameter Context (parameters are not inherited)."""
        component = {"name": name, "position": {"x": x, "y": y}}
        context = call("GET", f"/process-groups/{self.id}", self.token)["component"].get("parameterContext")
        if context:
            component["parameterContext"] = {"id": context["id"]}
        child = call("POST", f"/process-groups/{self.id}/process-groups", self.token, {
            "revision": {"version": 0}, "component": component})
        return Group(self.token, child["id"])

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

    # ----------------------------------------------------------------------- shared services

    def kafka(self, name):
        return self.service("org.apache.nifi.kafka.service.Kafka3ConnectionService", name,
                            {("Bootstrap Servers", "bootstrap.servers"): KAFKA_BOOTSTRAP})

    def schema_registry(self, name: str, schemas: dict[str, str]) -> str:
        """StandardJsonSchemaRegistry: one dynamic property per schema name, value = the schema JSON text."""
        props = {"JSON Schema Version": "DRAFT_2020_12"}
        props.update({f"+{schema_name}": text for schema_name, text in schemas.items()})
        return self.service("org.apache.nifi.schemaregistry.services.StandardJsonSchemaRegistry", name, props)

    def device_registry(self, name: str, devices: dict[str, list[float]]) -> str:
        """SimpleKeyValueLookupService with the keys <device>.lon and <device>.lat."""
        props = {}
        for device, (lon, lat) in devices.items():
            props[f"+{device}.lon"] = str(lon)
            props[f"+{device}.lat"] = str(lat)
        return self.service("org.apache.nifi.lookup.SimpleKeyValueLookupService", name, props)

    # ----------------------------------------------------------------------- processors

    def jolt(self, name, spec_file, x, y, replacements=None):
        """JoltTransformJSON with a chain spec read from nifi/jolt/. The caller routes its "failure"."""
        spec = (JOLT_DIR / spec_file).read_text(encoding="utf-8")
        for old, new in (replacements or {}).items():
            spec = spec.replace(old, new)
        if "#{" in spec:   # NiFi would read it as a parameter reference
            raise SystemExit(f"{spec_file}: a Jolt spec must not contain '#{{'")

        def dsl_chain(d):
            return allowed(d[key_of(d, "Jolt Transform", "Jolt Transformation DSL", "Jolt Transform DSL")], "chain")
        return self.processor(JOLT_TRANSFORM, name, x, y, {
            ("Jolt Transform", "Jolt Transformation DSL", "Jolt Transform DSL"): dsl_chain,
            "Jolt Specification": spec,
        })

    def key_from_json(self, json_path, x, y):
        """EvaluateJsonPath: copy one JSON field into the kafka.key attribute. The caller routes
        "unmatched" and "failure"."""
        return self.processor(EVALUATE_JSON_PATH, f"Extract Kafka key ({json_path})", x, y, {
            "Destination": lambda d: allowed(d[key_of(d, "Destination")], "attribute"),
            "+kafka.key": json_path,
        })

    def publish(self, kafka_cs, topic, x, y, keyed=False, header_pattern=None):
        """PublishKafka. "success" is auto-terminated; "failure" loops back to it (retry, never drop)."""
        props = {"Kafka Connection Service": kafka_cs, "Topic Name": topic}
        p = self.processor(PUBLISH_KAFKA, f"Publish to {topic}", x, y)
        d = p["component"]["config"]["descriptors"]
        if any(v.get("displayName") == "Transactions Enabled" for v in d.values()):
            props["Transactions Enabled"] = "false"
        if keyed:
            props["Kafka Key"] = "${kafka.key}"
        if header_pattern:
            props["FlowFile Attribute Header Pattern"] = header_pattern
        p = call("PUT", f"/processors/{p['id']}", self.token, {
            "revision": p["revision"], "component": {"id": p["id"], "config": {
                "properties": resolve(d, props), "autoTerminatedRelationships": ["success"]}}})
        self.connect(p, p, ["failure"])
        return p

    # ----------------------------------------------------------------------- flow building blocks

    def entry(self, source: str, x, y):
        """First steps of every source flow: tag the FlowFile and keep its original body in raw.payload.
        Returns the UpdateAttribute (the input); entry_out() gives the ExtractText (the output)."""
        tag = self.processor(UPDATE_ATTRIBUTE, f"Tag participant and source ({source})", x, y, {
            "+participant.id": "#{participant.id}",
            "+quarantine.source": source,
        })
        keep = self.processor(EXTRACT_TEXT, "Keep the original body (raw.payload)", x, y + 150, {
            "+raw.payload": "(?s)^(.*)$",
            "Include Capture Group 0": "false",   # otherwise the body is also stored in raw.payload.0 and .1
            "Maximum Capture Group Length": str(MAX_BODY),
            "Maximum Buffer Size": "1 MB",
        })
        self.chain(tag, "success", keep)
        self._entry_outputs[tag["id"]] = keep
        return tag

    def entry_out(self, entry):
        """The ExtractText of an entry: "matched" goes on, "unmatched" (empty body) → quarantine invalid-json."""
        return self._entry_outputs[entry["id"]]

    def quarantine(self, kafka_id: str, x, y, *, reasons=tuple(QUARANTINE_ERRORS)) -> dict:
        """Quarantine lane: {reason: UpdateAttribute}. Each one sets the quarantine.* attributes, then the
        original body is restored and published to #{participant.id}.cuarentena with those headers.
        Pass only the `reasons` the flow feeds: NiFi marks an UpdateAttribute with no input as invalid."""
        restore = self.processor(REPLACE_TEXT, "Restore the original body", x, y + 200, {
            "Replacement Strategy": "Always Replace",
            "Evaluation Mode": "Entire text",
            "Replacement Value": "${raw.payload}",
        })
        publish = self.publish(kafka_id, "#{participant.id}.cuarentena", x, y + 400,
                               header_pattern=r"quarantine\..*")
        self.connect(restore, publish, ["success", "failure"])
        lane = {}
        for i, reason in enumerate(reasons):
            lane[reason] = self.processor(UPDATE_ATTRIBUTE, f"Quarantine: {reason}", x + (i - 1) * 400, y, {
                "+quarantine.reason": reason,
                "+quarantine.errors": QUARANTINE_ERRORS[reason],
                "+quarantine.at": QUARANTINE_AT,
            })
            self.connect(lane[reason], restore, ["success"])
        return lane

    def sdm_tail(self, model_type: str, registry_id: str, kafka_id: str, quarantine: dict, x, y):
        """Common end of every source flow, from SDM key-values to #{participant.id}.curated:
        validate with the official schema, Jolt 2 to NGSI-LD normalized, key = entity id, publish.
        Returns the first processor."""
        failed = quarantine["mapping-failed"]
        model = self.processor(UPDATE_ATTRIBUTE, f"Expected model: {model_type}", x, y, {
            "+quarantine.model": model_type,
        })
        entity = self.processor(EVALUATE_JSON_PATH, "Read the entity id", x, y + 150, {
            "Destination": "flowfile-attribute",
            "+quarantine.entity": "$.id",
        })
        validate = self.processor(VALIDATE_JSON, f"Validate {model_type} (official SDM)", x, y + 300, {
            "Schema Access Strategy": "SCHEMA_NAME_PROPERTY",
            "Schema Name": model_type,
            "JSON Schema Registry": registry_id,
        })
        normalize = self.jolt(f"{model_type} to NGSI-LD normalized", f"{model_type}.ngsi.jolt.json", x, y + 450,
                              replacements={"@@SDM_CONTEXT@@": context_url(model_type)})
        key = self.key_from_json("$.id", x, y + 600)
        publish = self.publish(kafka_id, "#{participant.id}.curated", x, y + 750, keyed=True)
        self.chain(model, "success", entity, "matched", validate, "valid", normalize, "success",
                   key, "matched", publish)
        self.connect(entity, failed, ["unmatched", "failure"])
        self.connect(validate, quarantine["sdm-invalid"], ["invalid"])
        self.connect(validate, failed, ["failure"])
        self.connect(normalize, failed, ["failure"])
        self.connect(key, failed, ["unmatched", "failure"])
        return model
