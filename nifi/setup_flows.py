"""Builds one NiFi process group per participant (participants.json) through the NiFi REST API.

  <participant>   root group bound to the Parameter Context <participant>
    Kafka, SDM schema registry (one official schema per model), device registry
    one child group per source flow (FLOWS)

Everything that changes between participants (participant id, listening ports, database names,
topic names) comes from the Parameter Context (#{...}), so the flows are the same for all of them.

Every run deletes the four root groups of the old project model (LEGACY_GROUPS) by name; nothing
else at the root is touched. A participant group that already exists is skipped; --recreate deletes
it and its Parameter Context first (its queued data and incremental state are lost).

Run with the containers up:  python nifi/setup_flows.py [--participant org-a] [--recreate]
"""
import argparse
import json
import sys
import time
from collections import namedtuple
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))   # repo root: participants, sdm, nifi

from nifi.nifi_api import Group, call, create_parameter_context, delete_parameter_context, login, wait
from participants import load_participants
from sdm.bundle import bundle_schema, model_types

LEGACY_GROUPS = ("IoT ingestion", "OPC-UA ingestion", "ERP ingestion (PostgreSQL)",
                 "Inventory ingestion (MongoDB)")

# Ids of the controller services every source flow shares, created at the participant group level
Services = namedtuple("Services", "kafka schemas devices")

# Source flows, one child group each: (group name, build function).
# build(group: Group, services: Services) adds the processors of one source to its child group.
FLOWS = []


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
