"""OPC-UA IoT agent (edge gateway): OPC-UA client -> HTTP -> NiFi.

NiFi 2.x has no built-in OPC-UA processor, so, as in real plants
(OPC Publisher, Kepware, Node-RED...), an agent next to the machines:

  1. connects to the OPC-UA server of the PLC,
  2. browses every machine object under Objects and subscribes to its variables,
  3. forwards each data change to NiFi as JSON (format inspired by OPC Publisher):

     {"ApplicationUri": "urn:nebula:line-1", "NodeId": "ns=1;s=PRESS-01.temperature",
      "Object": "PRESS-01", "DisplayName": "temperature",
      "Value": {"Value": 71.3, "StatusCode": "Good", "SourceTimestamp": "2026-..."}}

Run:  python simulators/opcua_agent.py              (Ctrl+C to stop)
      python simulators/opcua_agent.py --seconds 10 (stops after 10 s)
"""
import argparse
import asyncio
import json
import urllib.request

from asyncua import Client, ua

OPCUA_ENDPOINT = "opc.tcp://127.0.0.1:4840/nebula/line-1/"
NAMESPACE = "urn:nebula:line-1"
NIFI_URL = "http://127.0.0.1:8082/opcua"  # not "localhost": on Windows it tries IPv6 first (+2 s per request)
PUBLISHING_INTERVAL_MS = 1000


def send(payload):
    req = urllib.request.Request(NIFI_URL, data=json.dumps(payload).encode("utf-8"),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status


class Forwarder:
    """asyncua subscription handler: queues every data change for the sender task."""

    def __init__(self, nodes, queue):
        self.nodes = nodes      # NodeId -> (object name, variable name)
        self.queue = queue

    def datachange_notification(self, node, val, data):
        machine, variable = self.nodes[node.nodeid]
        dv = data.monitored_item.Value
        ts = dv.SourceTimestamp or dv.ServerTimestamp
        self.queue.put_nowait({
            "ApplicationUri": NAMESPACE,
            "NodeId": node.nodeid.to_string(),
            "Object": machine,
            "DisplayName": variable,
            "Value": {"Value": val, "StatusCode": dv.StatusCode.name,
                      "SourceTimestamp": ts.isoformat(timespec="seconds") if ts else None},
        })


async def sender(queue):
    while True:
        payload = await queue.get()
        try:
            status = await asyncio.to_thread(send, payload)
            print(f"{payload['NodeId']} = {payload['Value']['Value']} -> NiFi ({status})")
        except OSError as e:
            print(f"{payload['NodeId']} -> NiFi failed: {e}")
        finally:
            queue.task_done()


async def main(seconds):
    queue = asyncio.Queue()
    async with Client(url=OPCUA_ENDPOINT) as client:
        ns = await client.get_namespace_index(NAMESPACE)
        nodes = {}
        for obj in await client.nodes.objects.get_children(nodeclassmask=ua.NodeClass.Object):
            if obj.nodeid.NamespaceIndex != ns:
                continue  # skip the standard "Server" object
            machine = (await obj.read_browse_name()).Name
            for var in await obj.get_children(nodeclassmask=ua.NodeClass.Variable):
                nodes[var.nodeid] = (machine, (await var.read_browse_name()).Name)
        print(f"Connected to {OPCUA_ENDPOINT}, subscribing to {len(nodes)} variables")

        sub = await client.create_subscription(PUBLISHING_INTERVAL_MS, Forwarder(nodes, queue))
        await sub.subscribe_data_change([client.get_node(n) for n in nodes])
        task = asyncio.create_task(sender(queue))
        try:
            await asyncio.sleep(seconds if seconds > 0 else float("inf"))
        finally:
            await sub.delete()
            await asyncio.wait_for(queue.join(), timeout=10)   # forward what is still queued
            task.cancel()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=float, default=0, help="run time (0 = forever)")
    args = parser.parse_args()
    try:
        asyncio.run(main(args.seconds))
    except KeyboardInterrupt:
        print("OPC-UA agent stopped")
