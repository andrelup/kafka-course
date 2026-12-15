"""Simulated OPC-UA server: the PLC of production line 1.

Address space (namespace "urn:nebula:line-1"):

    Objects/
      PRESS-01/      temperature (degC), pressure (bar), cycleCount, running
      CONVEYOR-01/   speed (m/s), motorCurrent (A), running

Values change every second. An OPC-UA client (simulators/opcua_agent.py)
subscribes to them and forwards every data change to NiFi.

Run:  python simulators/opcua_server.py      (Ctrl+C to stop)
"""
import asyncio
import random

from asyncua import Server, ua

ENDPOINT = "opc.tcp://127.0.0.1:4840/nebula/line-1/"
NAMESPACE = "urn:nebula:line-1"


async def add_var(ns, parent, machine, name, value, variant_type):
    # String node ids like "ns=1;s=PRESS-01.temperature" are easy to read in OPC-UA clients
    return await parent.add_variable(ua.NodeId(f"{machine}.{name}", ns), ua.QualifiedName(name, ns),
                                     ua.Variant(value, variant_type))


async def main():
    server = Server()
    await server.init()
    server.set_endpoint(ENDPOINT)
    server.set_server_name("Nebula line 1 PLC (simulated)")
    await server.set_application_uri(NAMESPACE)
    server.set_security_policy([ua.SecurityPolicyType.NoSecurity])  # local development only
    ns = await server.register_namespace(NAMESPACE)

    objects = server.nodes.objects
    press = await objects.add_object(ua.NodeId("PRESS-01", ns), ua.QualifiedName("PRESS-01", ns))
    conveyor = await objects.add_object(ua.NodeId("CONVEYOR-01", ns), ua.QualifiedName("CONVEYOR-01", ns))

    p_temp = await add_var(ns, press, "PRESS-01", "temperature", 60.0, ua.VariantType.Double)
    p_pres = await add_var(ns, press, "PRESS-01", "pressure", 150.0, ua.VariantType.Double)
    p_cycles = await add_var(ns, press, "PRESS-01", "cycleCount", 0, ua.VariantType.Int64)
    p_run = await add_var(ns, press, "PRESS-01", "running", True, ua.VariantType.Boolean)
    c_speed = await add_var(ns, conveyor, "CONVEYOR-01", "speed", 1.2, ua.VariantType.Double)
    c_curr = await add_var(ns, conveyor, "CONVEYOR-01", "motorCurrent", 4.0, ua.VariantType.Double)
    c_run = await add_var(ns, conveyor, "CONVEYOR-01", "running", True, ua.VariantType.Boolean)

    print(f"OPC-UA server listening on {ENDPOINT} (namespace {ns} = {NAMESPACE})", flush=True)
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
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("OPC-UA server stopped")
