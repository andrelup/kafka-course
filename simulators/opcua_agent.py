"""OPC-UA IoT agent (edge gateway): OPC-UA client -> HTTP -> NiFi.

NiFi 2.x has no built-in OPC-UA processor, so, as in real plants
(OPC Publisher, Kepware, Node-RED...), an agent next to the machines:

  1. connects to the OPC-UA server of the PLC,
  2. browses every machine object under Objects and subscribes to its variables,
  3. forwards each data change to NiFi as JSON (format inspired by OPC Publisher):

     {"ApplicationUri": "urn:org-a:line-1", "NodeId": "ns=2;s=PRESS-01.temperature",
      "Object": "PRESS-01", "DisplayName": "temperature", "EngineeringUnits": "CEL",
      "Value": {"Value": 71.3, "StatusCode": "Good", "SourceTimestamp": "2026-..."}}

EngineeringUnits (UN/CEFACT common code, decoded from the variable's EUInformation.UnitId) is read once per
variable and left out for variables without units (running).

Run:  python simulators/opcua_agent.py [--participant org-a]              (Ctrl+C to stop)
      python simulators/opcua_agent.py --seconds 10 (stops after 10 s)
"""
import argparse
import asyncio
import json
import sys
import urllib.request
from pathlib import Path

from asyncua import Client, ua

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))   # repo root: participants

from participants import get_participant
from simulators.unece import unit_id_to_code

PUBLISHING_INTERVAL_MS = 1000


def send(url, payload):
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status


class Forwarder:
    """asyncua subscription handler: queues every data change for the sender task."""

    def __init__(self, nodes, queue, namespace):
        self.nodes = nodes      # NodeId -> (object name, variable name, unit code or None)
        self.queue = queue
        self.namespace = namespace

    def datachange_notification(self, node, val, data):
        machine, variable, unit = self.nodes[node.nodeid]
        dv = data.monitored_item.Value
        ts = dv.SourceTimestamp or dv.ServerTimestamp
        payload = {
            "ApplicationUri": self.namespace,
            "NodeId": node.nodeid.to_string(),
            "Object": machine,
            "DisplayName": variable,
            "Value": {"Value": val, "StatusCode": dv.StatusCode.name,
                      "SourceTimestamp": ts.isoformat(timespec="seconds") if ts else None},
        }
        if unit:
            payload["EngineeringUnits"] = unit
        self.queue.put_nowait(payload)


async def sender(queue, url):
    while True:
        payload = await queue.get()
        try:
            status = await asyncio.to_thread(send, url, payload)
            print(f"{payload['NodeId']} = {payload['Value']['Value']} -> NiFi ({status})")
        except OSError as e:
            print(f"{payload['NodeId']} -> NiFi failed: {e}")
        finally:
            queue.task_done()


async def read_unit(var):
    """The UN/CEFACT code of the variable's EngineeringUnits property, or None when it has none."""
    for prop in await var.get_properties():
        if (await prop.read_browse_name()).Name == "EngineeringUnits":
            return unit_id_to_code((await prop.read_value()).UnitId)
    return None


async def main(participant, seconds):
    conf = get_participant(participant)
    endpoint = f"opc.tcp://127.0.0.1:{conf['opcua_server_port']}/{participant}/line-1/"
    namespace = f"urn:{participant}:line-1"
    # 127.0.0.1, not "localhost": on Windows it tries IPv6 first (+2 s per request)
    nifi_url = f"http://127.0.0.1:{conf['opcua_agent_port']}/opcua"
    queue = asyncio.Queue()
    async with Client(url=endpoint) as client:
        ns = await client.get_namespace_index(namespace)
        nodes = {}
        for obj in await client.nodes.objects.get_children(nodeclassmask=ua.NodeClass.Object):
            if obj.nodeid.NamespaceIndex != ns:
                continue  # skip the standard "Server" object
            machine = (await obj.read_browse_name()).Name
            for var in await obj.get_children(nodeclassmask=ua.NodeClass.Variable):
                nodes[var.nodeid] = (machine, (await var.read_browse_name()).Name, await read_unit(var))
        print(f"Connected to {endpoint}, subscribing to {len(nodes)} variables")

        sub = await client.create_subscription(PUBLISHING_INTERVAL_MS, Forwarder(nodes, queue, namespace))
        await sub.subscribe_data_change([client.get_node(n) for n in nodes])
        task = asyncio.create_task(sender(queue, nifi_url))
        try:
            await asyncio.sleep(seconds if seconds > 0 else float("inf"))
        finally:
            await sub.delete()
            await asyncio.wait_for(queue.join(), timeout=10)   # forward what is still queued
            task.cancel()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--participant", default="org-a", help="participant id in participants.json")
    parser.add_argument("--seconds", type=float, default=0, help="run time (0 = forever)")
    args = parser.parse_args()
    try:
        asyncio.run(main(args.participant, args.seconds))
    except KeyboardInterrupt:
        print("OPC-UA agent stopped")
