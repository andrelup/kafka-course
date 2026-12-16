"""Builds one NiFi process group per participant (participants.json) through the NiFi REST API.

  <participant>   root group bound to the Parameter Context <participant>
    Kafka, SDM schema registry (one official schema per model), device registry
    one child group per source flow (FLOWS):
      IoT HTTP      ListenHTTP #{iot.port}/iot, vendor A -> IndoorEnvironmentObserved,
                    vendor B -> AirQualityObserved
      OPC-UA        ListenHTTP #{opcua.port}/opcua (from the agent), running -> ManufacturingMachine,
                    other variables -> DeviceMeasurement
      ERP           PostgreSQL #{erp.database}, polled every 10 s by updated_at:
                    customers -> Organization, work_orders -> ManufacturingMachineOperation
      Inventory     MongoDB #{inventory.database}, snapshot every 60 s: one InventoryItem per stock entry

Everything that changes between participants (participant id, listening ports, database names,
topic names) comes from the Parameter Context (#{...}), so the flows are the same for all of them.

Every run deletes the four root groups of the old project model (LEGACY_GROUPS) by name; nothing
else at the root is touched. A participant group that already exists is skipped; --recreate deletes
it and its Parameter Context first (its queued data and incremental state are lost).

Run with the containers up:  python nifi/setup_flows.py [--participant org-a] [--recreate]
"""
import argparse
import json
import os
import sys
import time
from collections import namedtuple
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))   # repo root: participants, sdm, nifi

from nifi.nifi_api import (EVALUATE_JSON_PATH, UPDATE_ATTRIBUTE, Group, allowed, call, create_parameter_context,
                           delete_parameter_context, key_of, login, wait)
from participants import load_participants
from sdm.bundle import bundle_schema, model_types

LEGACY_GROUPS = ("IoT ingestion", "OPC-UA ingestion", "ERP ingestion (PostgreSQL)",
                 "Inventory ingestion (MongoDB)")

LISTEN_HTTP = "org.apache.nifi.processors.standard.ListenHTTP"
ROUTE_ON_ATTRIBUTE = "org.apache.nifi.processors.standard.RouteOnAttribute"
LOOKUP_ATTRIBUTE = "org.apache.nifi.processors.standard.LookupAttribute"
QUERY_TABLE = "org.apache.nifi.processors.standard.QueryDatabaseTableRecord"
SPLIT_JSON = "org.apache.nifi.processors.standard.SplitJson"
GET_MONGO = "org.apache.nifi.processors.mongodb.GetMongo"

POSTGRES_DRIVER = "/opt/nifi/drivers/postgresql.jar"   # added by nifi/Dockerfile

# The whole product document is read (only _id is excluded): a failing item is quarantined with the document as
# stored in MongoDB. Jolt 1 emits only the attributes of the model, so curated messages are not affected.
INVENTORY_PROJECTION = '{"_id": 0}'

# Ids of the controller services every source flow shares, created at the participant group level
Services = namedtuple("Services", "kafka schemas devices")

# HTTP vendor formats (spec 7.1): (route relationship, attribute with the device id, SDM type, Jolt 1 spec)
IOT_VENDORS = (
    ("vendor-a", "vendor.a.id", "IndoorEnvironmentObserved", "iot-vendor-a.kv.jolt.json"),
    ("vendor-b", "vendor.b.id", "AirQualityObserved", "iot-vendor-b.kv.jolt.json"),
)

# OPC-UA variables (spec 7.1): (route relationship, SDM type, Jolt 1 spec)
OPCUA_BRANCHES = (
    ("machine", "ManufacturingMachine", "opcua-machine.kv.jolt.json"),
    ("measurement", "DeviceMeasurement", "opcua-measurement.kv.jolt.json"),
)

# ERP tables (spec 7.1): (table, SDM type, Jolt 1 spec, columns to read); both are read by their max-value
# column updated_at. Only the columns the Jolt spec maps are read, so the dropped ones (customers' email,
# phone, segment) never enter NiFi, nor a quarantine body.
ERP_TABLES = (
    ("customers", "Organization", "erp-customers.kv.jolt.json",
     "customer_id,name,tax_id,street,city,postal_code,country,created_at,updated_at"),
    ("work_orders", "ManufacturingMachineOperation", "erp-work-orders.kv.jolt.json",
     "work_order_id,machine_id,operation_type,description,status,result,planned_start_at,planned_end_at,"
     "started_at,ended_at,units_planned,units_produced,created_at,updated_at"),
)


# --------------------------------------------------------------------------- source flows

def iot_http_flow(g: Group, services: Services) -> None:
    """HTTP sensors: read the vendor fields, route by vendor, add the location from the device registry,
    Jolt 1 to SDM key-values, then the common SDM tail. Every way out but the curated topic is quarantine."""
    quarantine = g.quarantine(services.kafka, 1300, 500)   # this flow feeds all four reasons
    listen = g.processor(LISTEN_HTTP, "Receive device readings (HTTP)", 0, 0, {
        "Listening Port": "#{iot.port}",
        "Base Path": "iot",
    })
    entry = g.entry("iot-http", 0, 200)
    fields = g.processor(EVALUATE_JSON_PATH, "Read the vendor fields", 0, 500, {
        "Destination": "flowfile-attribute",
        "+vendor.a.id": "$.id",
        "+vendor.a.type": "$.type",
        "+vendor.b.id": "$.deviceId",
        "+vendor.b.kind": "$.kind",
    })
    # The two rules exclude each other: "Route to Property name" sends a copy to every rule that matches,
    # so a body with both vendor fields would become two inputs. It goes to unmatched (mapping-failed) once.
    route = g.processor(ROUTE_ON_ATTRIBUTE, "Route by vendor", 0, 650, {
        "Routing Strategy": "Route to Property name",
        "+vendor-a": "${vendor.a.type:equals('temperature'):and(${vendor.b.kind:equals('air_quality'):not()})}",
        "+vendor-b": "${vendor.b.kind:equals('air_quality'):and(${vendor.a.type:equals('temperature'):not()})}",
    })
    g.chain(listen, "success", entry)
    g.chain(g.entry_out(entry), "matched", fields, "matched", route)
    g.connect(g.entry_out(entry), quarantine["invalid-json"], ["unmatched"])   # empty body
    g.connect(fields, quarantine["invalid-json"], ["failure"])                 # not JSON
    # with Destination = flowfile-attribute a missing field is an empty attribute, not "unmatched";
    # it is routed anyway so that nothing can be dropped
    g.connect(fields, quarantine["mapping-failed"], ["unmatched"])
    g.connect(route, quarantine["mapping-failed"], ["unmatched"])              # no known vendor format

    for i, (vendor, id_attribute, model_type, spec) in enumerate(IOT_VENDORS):
        x = i * 450
        # from here on the expected model is known, also for unknown-device and Jolt 1 failures
        model = g.processor(UPDATE_ATTRIBUTE, f"Expected model: {model_type} ({vendor})", x, 800, {
            "+quarantine.model": model_type,
        })
        lookup = g.processor(LOOKUP_ATTRIBUTE, f"Look up the device location ({vendor})", x, 950, {
            "Lookup Service": services.devices,
            "Include Empty Values": "false",   # with "true" a missing key counts as matched
            "+device.lon": f"${{{id_attribute}}}.lon",
            "+device.lat": f"${{{id_attribute}}}.lat",
        })
        to_sdm = g.jolt(f"{vendor} to {model_type} key-values", spec, x, 1100)
        tail = g.sdm_tail(model_type, services.schemas, services.kafka, quarantine, x, 1250)
        g.chain(route, vendor, model, "success", lookup, "matched", to_sdm, "success", tail)
        g.connect(lookup, quarantine["unknown-device"], ["unmatched"])
        g.connect(lookup, quarantine["mapping-failed"], ["failure"])
        g.connect(to_sdm, quarantine["mapping-failed"], ["failure"])


def opcua_flow(g: Group, services: Services) -> None:
    """OPC-UA machines (JSON from simulators/opcua_agent.py): route on the variable name, Jolt 1 to SDM
    key-values, then the common SDM tail. There is no device lookup, so no unknown-device reason."""
    quarantine = g.quarantine(services.kafka, 700, 500, reasons=("invalid-json", "mapping-failed", "sdm-invalid"))
    listen = g.processor(LISTEN_HTTP, "Receive OPC-UA readings (HTTP)", 0, 0, {
        "Listening Port": "#{opcua.port}",
        "Base Path": "opcua",
    })
    entry = g.entry("opcua", 0, 200)
    fields = g.processor(EVALUATE_JSON_PATH, "Read the variable name and value", 0, 500, {
        "Destination": "flowfile-attribute",
        "+opcua.object": "$.Object",         # the machine name, part of the entity id
        "+opcua.variable": "$.DisplayName",
        "+opcua.running": "$.Value.Value",   # the machine status comes from the running variable
    })
    # The rules exclude each other (R14): an empty or missing Object or DisplayName matches none and goes
    # to unmatched (mapping-failed)
    has_object = "${opcua.object:isEmpty():not()}"
    route = g.processor(ROUTE_ON_ATTRIBUTE, "Route by variable", 0, 650, {
        "Routing Strategy": "Route to Property name",
        "+machine": f"${{opcua.variable:equals('running'):and({has_object}):and(${{opcua.running:equals('true'):or(${{opcua.running:equals('false')}})}})}}",
        "+machine-bad-value": f"${{opcua.variable:equals('running'):and({has_object}):and(${{opcua.running:equals('true'):or(${{opcua.running:equals('false')}}):not()}})}}",
        "+measurement": f"${{opcua.variable:isEmpty():not():and(${{opcua.variable:equals('running'):not()}}):and({has_object})}}",
    })
    g.chain(listen, "success", entry)
    g.chain(g.entry_out(entry), "matched", fields, "matched", route)
    g.connect(g.entry_out(entry), quarantine["invalid-json"], ["unmatched"])   # empty body
    g.connect(fields, quarantine["invalid-json"], ["failure"])                 # not JSON
    g.connect(fields, quarantine["mapping-failed"], ["unmatched"])
    g.connect(route, quarantine["mapping-failed"], ["unmatched"])              # no variable name
    # "running" whose value is not true/false: no state can be derived, so it must not become "stopped"
    bad_value = g.processor(UPDATE_ATTRIBUTE, "Expected model: ManufacturingMachine (bad running value)", 900, 800, {
        "+quarantine.model": "ManufacturingMachine",
    })
    g.chain(route, "machine-bad-value", bad_value, "success", quarantine["mapping-failed"])

    for i, (branch, model_type, spec) in enumerate(OPCUA_BRANCHES):
        x = i * 450
        model = g.processor(UPDATE_ATTRIBUTE, f"Expected model: {model_type} ({branch})", x, 800, {
            "+quarantine.model": model_type,
        })
        to_sdm = g.jolt(f"{branch} to {model_type} key-values", spec, x, 950)
        tail = g.sdm_tail(model_type, services.schemas, services.kafka, quarantine, x, 1100)
        g.chain(route, branch, model, "success", to_sdm, "success", tail)
        g.connect(to_sdm, quarantine["mapping-failed"], ["failure"])


def erp_flow(g: Group, services: Services) -> None:
    """ERP (PostgreSQL): each table is polled by updated_at, one FlowFile per row, Jolt 1 to SDM key-values,
    then the common SDM tail. A row cannot be empty nor unknown, so only mapping-failed and sdm-invalid."""
    quarantine = g.quarantine(services.kafka, 450, 1000, reasons=("mapping-failed", "sdm-invalid"))
    # the database comes from the Parameter Context, so the definition is the same for every participant
    dbcp = g.service("org.apache.nifi.dbcp.DBCPConnectionPool", "PostgreSQL (ERP)", {
        "Database Connection URL": "jdbc:postgresql://postgres:5432/#{erp.database}",
        "Database Driver Class Name": "org.postgresql.Driver",
        ("Database Driver Location(s)", "Database Driver Locations"): POSTGRES_DRIVER,
        "Database User": os.getenv("POSTGRES_USER", "nebula"),
        "Password": os.getenv("POSTGRES_PASSWORD") or sys.exit("Set POSTGRES_PASSWORD in .env"),
    })
    # a JSON null would fail the official string types; an absent attribute is valid
    writer = g.service("org.apache.nifi.json.JsonRecordSetWriter", "JSON writer (ERP)", {
        "Suppress Null Values": lambda d: allowed(d[key_of(d, "Suppress Null Values")], "always"),
        "Date Format": "yyyy-MM-dd",
        "Timestamp Format": "yyyy-MM-dd'T'HH:mm:ssxxx",
    })
    for i, (table, model_type, spec, columns) in enumerate(ERP_TABLES):
        x = i * 450
        query = g.processor(QUERY_TABLE, f"Read new/changed rows: {table}", x, 0, {
            "Database Connection Pooling Service": dbcp,
            "Table Name": table,
            "Columns to Return": columns,
            "Maximum-value Columns": "updated_at",
            "Record Writer": writer,
            "Use Avro Logical Types": "true",   # timestamps keep their type, so the writer formats them
        }, schedule="10 sec")
        # The query result (a JSON array) gets its own entry, so a SplitJson failure is quarantined with
        # that body and with quarantine.source and quarantine.model; the entry after the split then
        # replaces raw.payload by the row alone.
        batch = g.entry("erp", x, 150)
        model = g.processor(UPDATE_ATTRIBUTE, f"Expected model: {model_type} ({table})", x, 450, {
            "+quarantine.model": model_type,
        })
        split = g.processor(SPLIT_JSON, f"One message per row ({table})", x, 600,
                            {"JsonPath Expression": "$.*"}, auto_terminate=["original"])
        entry = g.entry("erp", x, 750)
        to_sdm = g.jolt(f"{table} to {model_type} key-values", spec, x, 1000)
        tail = g.sdm_tail(model_type, services.schemas, services.kafka, quarantine, x, 1150)
        g.chain(query, "success", batch)
        g.chain(g.entry_out(batch), "matched", model, "success", split, "split", entry)
        g.chain(g.entry_out(entry), "matched", to_sdm, "success", tail)
        g.connect(g.entry_out(batch), quarantine["mapping-failed"], ["unmatched"])   # empty result
        g.connect(split, quarantine["mapping-failed"], ["failure"])
        g.connect(g.entry_out(entry), quarantine["mapping-failed"], ["unmatched"])   # empty row
        g.connect(to_sdm, quarantine["mapping-failed"], ["failure"])


def inventory_flow(g: Group, services: Services) -> None:
    """Inventory (MongoDB): a snapshot of the products every 60 s. Jolt 1 turns one product into an array with
    one InventoryItem per stock entry, SplitJson separates them, and each item goes through the common SDM tail
    on its own. A failing item is quarantined alone: raw.payload is still the whole product document
    (as stored in MongoDB, without _id), because the split items inherit the attributes of their parent."""
    quarantine = g.quarantine(services.kafka, 450, 1100, reasons=("mapping-failed", "sdm-invalid"))
    # the participant's database comes from the Parameter Context, so the definition is the same for all
    mongo = g.service("org.apache.nifi.mongodb.MongoDBControllerService", "MongoDB (Inventory)", {
        "Mongo URI": "mongodb://mongo:27017/?authSource=admin",
        "Database User": os.getenv("MONGO_USER", "nebula"),
        "Password": os.getenv("MONGO_PASSWORD") or sys.exit("Set MONGO_PASSWORD in .env"),
    })
    get = g.processor(GET_MONGO, "Stock snapshot (products)", 0, 0, {
        "Client Service": mongo,
        "Mongo Database Name": "#{inventory.database}",
        "Mongo Collection Name": "products",
        "Projection": INVENTORY_PROJECTION,
        "JSON Type": lambda d: allowed(d[key_of(d, "JSON Type")], "standard"),
        "Date Format": "yyyy-MM-dd'T'HH:mm:ssXXX",   # SimpleDateFormat: UTC is written as "Z"
    }, auto_terminate=["original"], schedule="60 sec")
    entry = g.entry("inventory", 0, 150)
    model = g.processor(UPDATE_ATTRIBUTE, "Expected model: InventoryItem", 0, 450, {
        "+quarantine.model": "InventoryItem",
    })
    to_items = g.jolt("products to InventoryItem key-values", "inventory-products.kv.jolt.json", 0, 600)
    # a product without stock (missing or empty) gives no item at all: it must not vanish silently
    count = g.processor(EVALUATE_JSON_PATH, "Count the items", 0, 750, {
        "Destination": "flowfile-attribute",
        "+item.count": "$.length()",
    })
    route = g.processor(ROUTE_ON_ATTRIBUTE, "Has items?", 0, 900, {
        "Routing Strategy": "Route to Property name",
        "+has-items": "${item.count:gt(0)}",
    })
    split = g.processor(SPLIT_JSON, "One message per item", 450, 450,
                        {"JsonPath Expression": "$.*"}, auto_terminate=["original"])
    tail = g.sdm_tail("InventoryItem", services.schemas, services.kafka, quarantine, 450, 600)
    g.chain(get, "success", entry)
    g.chain(g.entry_out(entry), "matched", model, "success", to_items, "success", count, "matched",
            route, "has-items", split, "split", tail)
    g.connect(get, quarantine["mapping-failed"], ["failure"])
    g.connect(g.entry_out(entry), quarantine["mapping-failed"], ["unmatched"])   # empty document
    g.connect(to_items, quarantine["mapping-failed"], ["failure"])
    g.connect(count, quarantine["mapping-failed"], ["unmatched", "failure"])
    g.connect(route, quarantine["mapping-failed"], ["unmatched"])                # no stock entries
    g.connect(split, quarantine["mapping-failed"], ["failure"])


# Source flows, one child group each: (group name, build function).
# build(group: Group, services: Services) adds the processors of one source to its child group.
FLOWS = [
    ("IoT HTTP", iot_http_flow),
    ("OPC-UA", opcua_flow),
    ("ERP", erp_flow),
    ("Inventory", inventory_flow),
]


# --------------------------------------------------------------------------- group lifecycle

def delete_group(token, group_id, name):
    """Stop a group and everything inside it (child groups included), empty its queues and delete it."""
    call("PUT", f"/flow/process-groups/{group_id}", token, {"id": group_id, "state": "STOPPED"})
    call("PUT", f"/flow/process-groups/{group_id}/controller-services", token, {"id": group_id, "state": "DISABLED"})
    wait(lambda: all(cs["component"]["state"] == "DISABLED" for cs in call(
        "GET", f"/flow/process-groups/{group_id}/controller-services"
               "?includeAncestorGroups=false&includeDescendantGroups=true", token)["controllerServices"]),
         f"services of {name} to disable")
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


def components(token, group_id):
    """Every processor and controller service of a group and of its child groups."""
    processors = call("GET", f"/process-groups/{group_id}/processors?includeDescendantGroups=true",
                      token)["processors"]
    services = call("GET", f"/flow/process-groups/{group_id}/controller-services"
                           "?includeAncestorGroups=false&includeDescendantGroups=true", token)["controllerServices"]
    return [p["component"] for p in processors], [s["component"] for s in services]


def check_valid(token, group_id, name):
    """Wait until NiFi has validated every component; exit naming the ones with validation errors."""
    def validated():
        processors, services = components(token, group_id)
        return all(c.get("validationStatus") != "VALIDATING" for c in processors + services)
    wait(validated, f"validation of {name}")
    processors, services = components(token, group_id)
    errors = [f"  {c['name']}: {c['validationErrors']}" for c in processors + services if c.get("validationErrors")]
    if errors:
        raise SystemExit(f'"{name}" has components with validation errors:\n' + "\n".join(errors))


def print_group(token, group_id, name):
    groups = {group_id: name}
    for pg in call("GET", f"/process-groups/{group_id}/process-groups", token)["processGroups"]:
        groups[pg["id"]] = f"{name} / {pg['component']['name']}"
    processors, services = components(token, group_id)
    print(f'"{name}" built (Parameter Context "{name}"):')
    for c in services:
        print(f"  {groups.get(c['parentGroupId'], name)}: {c['name']} {c['state']}")
    for c in processors:
        print(f"  {groups.get(c['parentGroupId'], name)}: {c['name']} {c['state']}")


def build_participant(token, root_id, pid, conf, x, y):
    context_id = create_parameter_context(token, pid, {
        "participant.id": pid,
        "iot.port": str(conf["iot_port"]),
        "opcua.port": str(conf["opcua_agent_port"]),
        "erp.database": conf["erp_database"],
        "inventory.database": conf["inventory_database"],
    })
    group_id = call("POST", f"/process-groups/{root_id}/process-groups", token, {
        "revision": {"version": 0}, "component": {"name": pid, "position": {"x": x, "y": y}}})["id"]
    group = Group(token, group_id)
    group.bind_parameter_context(context_id)
    services = Services(
        kafka=group.kafka("Kafka"),
        schemas=group.schema_registry("SDM schemas (official, bundled)",
                                      {t: json.dumps(bundle_schema(t)) for t in model_types()}),
        devices=group.device_registry("Device registry", conf["devices"]),
    )
    for i, (name, build) in enumerate(FLOWS):
        build(group.child(name, i * 450, 0), services)
    check_valid(token, group_id, pid)
    call("PUT", f"/flow/process-groups/{group_id}", token, {"id": group_id, "state": "RUNNING"})
    print_group(token, group_id, pid)


def main():
    participants = load_participants()
    parser = argparse.ArgumentParser(description="Build the NiFi group of each participant.")
    parser.add_argument("--participant", choices=sorted(participants),
                        help="only this participant (default: every participant in participants.json)")
    parser.add_argument("--recreate", action="store_true",
                        help="delete and rebuild the participant groups that already exist")
    args = parser.parse_args()

    token = login()
    root = call("GET", "/flow/process-groups/root", token)["processGroupFlow"]
    groups = [(pg["component"]["name"], pg["id"]) for pg in root["flow"]["processGroups"]]

    for name, group_id in groups:
        if name in LEGACY_GROUPS:
            delete_group(token, group_id, name)

    for i, pid in enumerate(participants):
        if args.participant and pid != args.participant:
            continue
        existing = [group_id for name, group_id in groups if name == pid]
        if existing and not args.recreate:
            print(f'"{pid}" already exists: skipped (use --recreate to rebuild it)')
            continue
        if args.recreate:
            for group_id in existing:
                delete_group(token, group_id, pid)
            delete_parameter_context(token, pid)
        build_participant(token, root["id"], pid, participants[pid], 600, i * 300)


if __name__ == "__main__":
    main()
