"""Simulated OPC-UA server: the PLC of production line 1.

Address space (namespace "urn:<participant>:line-1"):

    Objects/
      PRESS-01/      temperature (CEL), pressure (BAR), cycleCount (C62), running
      CONVEYOR-01/   speed (MTS), motorCurrent (AMP), running

Every numeric variable has the standard EngineeringUnits property (EUInformation, UN/CEFACT codes in
brackets). Values change every second. An OPC-UA client (simulators/opcua_agent.py) subscribes to them and
forwards every data change to NiFi.

Run:  python simulators/opcua_server.py [--participant org-a]      (Ctrl+C to stop)
"""
import argparse
import asyncio
import random
import sys
from pathlib import Path

from asyncua import Server, ua

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))   # repo root: participants

from participants import get_participant
from simulators.unece import code_to_unit_id

UNITS_NAMESPACE = "http://www.opcfoundation.org/UA/units/un/cefact"


async def add_var(ns, parent, machine, name, value, variant_type, unit=None):
    # String node ids like "ns=1;s=PRESS-01.temperature" are easy to read in OPC-UA clients
    var = await parent.add_variable(ua.NodeId(f"{machine}.{name}", ns), ua.QualifiedName(name, ns),
                                    ua.Variant(value, variant_type))
    if unit:
        info = ua.EUInformation(NamespaceUri=UNITS_NAMESPACE, UnitId=code_to_unit_id(unit),
                                DisplayName=ua.LocalizedText(unit), Description=ua.LocalizedText(unit))
        await var.add_property(ns, "EngineeringUnits", info)
    return var


async def main(participant):
    port = get_participant(participant)["opcua_server_port"]
    endpoint = f"opc.tcp://127.0.0.1:{port}/{participant}/line-1/"
    namespace = f"urn:{participant}:line-1"
    server = Server()
    await server.init()
    server.set_endpoint(endpoint)
    server.set_server_name(f"{participant} line 1 PLC (simulated)")
    await server.set_application_uri(namespace)
    server.set_security_policy([ua.SecurityPolicyType.NoSecurity])  # local development only
    ns = await server.register_namespace(namespace)

    objects = server.nodes.objects
    press = await objects.add_object(ua.NodeId("PRESS-01", ns), ua.QualifiedName("PRESS-01", ns))
    conveyor = await objects.add_object(ua.NodeId("CONVEYOR-01", ns), ua.QualifiedName("CONVEYOR-01", ns))

    p_temp = await add_var(ns, press, "PRESS-01", "temperature", 60.0, ua.VariantType.Double, "CEL")
    p_pres = await add_var(ns, press, "PRESS-01", "pressure", 150.0, ua.VariantType.Double, "BAR")
    p_cycles = await add_var(ns, press, "PRESS-01", "cycleCount", 0, ua.VariantType.Int64, "C62")
    p_run = await add_var(ns, press, "PRESS-01", "running", True, ua.VariantType.Boolean)
    c_speed = await add_var(ns, conveyor, "CONVEYOR-01", "speed", 1.2, ua.VariantType.Double, "MTS")
    c_curr = await add_var(ns, conveyor, "CONVEYOR-01", "motorCurrent", 4.0, ua.VariantType.Double, "AMP")
    c_run = await add_var(ns, conveyor, "CONVEYOR-01", "running", True, ua.VariantType.Boolean)

    print(f"OPC-UA server listening on {endpoint} (namespace {ns} = {namespace})", flush=True)
    cycles = 0
    async with server:
        try:
            while True:
                await asyncio.sleep(1)
                running = random.random() > 0.05           # the press stops now and then
                if running:
                    cycles += 1
                await p_run.write_value(running)
                await p_cycles.write_value(ua.Variant(cycles, ua.VariantType.Int64))
                await p_temp.write_value(round(random.uniform(55, 80), 1))
                await p_pres.write_value(round(random.uniform(140, 170), 1) if running else 0.0)
                await c_speed.write_value(round(random.uniform(1.0, 1.5), 2))
                await c_curr.write_value(round(random.uniform(3.5, 5.0), 2))
                await c_run.write_value(True)
        except asyncio.CancelledError:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--participant", default="org-a", help="participant id in participants.json")
    args = parser.parse_args()
    try:
        asyncio.run(main(args.participant))
    except KeyboardInterrupt:
        print("OPC-UA server stopped")
