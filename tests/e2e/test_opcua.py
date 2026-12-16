"""OPC-UA machines: the agent's JSON lands in <participant>.curated as DeviceMeasurement (numeric variables,
with their engineering unit) or ManufacturingMachine (the running variable); bad values go to quarantine.

Every test sends a reading with a unique timestamp, so the tests do not depend on each other nor on the
simulators. Needs the docker compose stack and the deployed flows: python nifi/setup_flows.py --participant org-a
"""
import json
import random
import unittest
from datetime import datetime, timezone

from sdm.check_curated import check_entity
from tests.e2e.support import CONF, PARTICIPANT, TopicWatcher, as_json, post, require_stack

CURATED = f"{PARTICIPANT}.curated"
QUARANTINE = f"{PARTICIPANT}.cuarentena"
MACHINE = f"urn:ngsi-ld:ManufacturingMachine:{PARTICIPANT}"
MEASUREMENT = f"urn:ngsi-ld:DeviceMeasurement:{PARTICIPANT}"


def unique_ts() -> str:
    now = datetime.now(timezone.utc).replace(microsecond=random.randrange(1, 1_000_000))
    return now.isoformat(timespec="microseconds")


def reading(variable: str, value, ts: str, unit: str | None = None) -> dict:
    """A payload in the format of simulators/opcua_agent.py."""
    payload = {"ApplicationUri": f"urn:{PARTICIPANT}:line-1", "NodeId": f"ns=2;s=PRESS-01.{variable}",
               "Object": "PRESS-01", "DisplayName": variable,
               "Value": {"Value": value, "StatusCode": "Good", "SourceTimestamp": ts}}
    if unit:
        payload["EngineeringUnits"] = unit
    return payload


class OpcUaTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        require_stack()

    def send(self, payload: dict) -> bytes:
        body = json.dumps(payload).encode("utf-8")
        self.assertEqual(post(CONF["opcua_agent_port"], "opcua", body), 200)
        return body

    def test_measurement_is_curated(self):
        ts = unique_ts()
        key = f"{MEASUREMENT}:PRESS-01.pressure"
        with TopicWatcher(CURATED) as watcher:
            self.send(reading("pressure", 153.9, ts, "BAR"))
            msg = watcher.wait_for(lambda m: m.key == key and as_json(m)["dateObserved"]["value"] == ts)
        entity = as_json(msg)
        self.assertEqual(entity["numValue"], {"type": "Property", "value": 153.9, "unitCode": "BAR", "observedAt": ts})
        self.assertEqual(entity["unit"]["value"], "BAR")
        self.assertEqual(entity["controlledProperty"]["value"], "pressure")
        self.assertEqual(entity["refDevice"], {"type": "Relationship", "object": f"{MACHINE}:PRESS-01"})
        self.assertEqual(entity["source"]["value"], f"urn:{PARTICIPANT}:line-1")
        self.assertEqual(entity["dataProvider"]["value"], PARTICIPANT)
        self.assertEqual(check_entity(entity, participant=PARTICIPANT), [])

    def test_running_false_updates_machine(self):
        ts = unique_ts()
        key = f"{MACHINE}:PRESS-01"
        with TopicWatcher(CURATED) as watcher:
            self.send(reading("running", False, ts))
            msg = watcher.wait_for(lambda m: m.key == key and as_json(m)["status"]["value"] == "stopped")
        entity = as_json(msg)
        self.assertEqual(entity["online"], {"type": "Property", "value": True})
        self.assertEqual(entity["source"]["value"], f"urn:{PARTICIPANT}:line-1")
        self.assertEqual(check_entity(entity, participant=PARTICIPANT), [])

    def test_running_true_sets_running(self):
        ts = unique_ts()
        key = f"{MACHINE}:PRESS-01"
        with TopicWatcher(CURATED) as watcher:
            self.send(reading("running", True, ts))
            msg = watcher.wait_for(lambda m: m.key == key and as_json(m)["status"]["value"] == "running")
        self.assertEqual(check_entity(as_json(msg), participant=PARTICIPANT), [])

    def assert_mapping_failed_once(self, payload: dict, model: str | None) -> None:
        """The payload is quarantined once as mapping-failed with its exact body, and no entity is curated."""
        body = json.dumps(payload).encode("utf-8")
        same_body = lambda m: m.value == body.decode("utf-8")
        ts = payload["Value"]["SourceTimestamp"]
        with TopicWatcher(QUARANTINE) as quarantine, TopicWatcher(CURATED) as curated:
            self.assertEqual(post(CONF["opcua_agent_port"], "opcua", body), 200)
            msg = quarantine.wait_for(same_body)
            self.assertEqual(msg.headers.get("quarantine.reason"), "mapping-failed")
            self.assertEqual(msg.headers.get("quarantine.source"), "opcua")
            self.assertEqual(msg.headers.get("quarantine.model"), model)
            with self.assertRaisesRegex(AssertionError, "no matching message"):   # no second copy
                quarantine.wait_for(same_body, timeout=2)
            with self.assertRaisesRegex(AssertionError, "no matching message"):   # no entity
                curated.wait_for(lambda m: ts in m.value, timeout=3)

    def test_missing_display_name_is_quarantined(self):
        payload = reading("pressure", 153.9, unique_ts(), "BAR")
        del payload["DisplayName"]
        self.assert_mapping_failed_once(payload, None)

    def test_missing_object_is_quarantined(self):
        payload = reading("pressure", 153.9, unique_ts(), "BAR")
        del payload["Object"]
        self.assert_mapping_failed_once(payload, None)

    def test_non_boolean_running_is_quarantined(self):
        self.assert_mapping_failed_once(reading("running", "N/A", unique_ts()), "ManufacturingMachine")

    def test_non_numeric_value_is_quarantined(self):
        body = json.dumps(reading("pressure", "N/A", unique_ts(), "BAR")).encode("utf-8")
        with TopicWatcher(QUARANTINE) as watcher:
            self.assertEqual(post(CONF["opcua_agent_port"], "opcua", body), 200)
            msg = watcher.wait_for(lambda m: m.value == body.decode("utf-8"))
        self.assertEqual(msg.headers.get("quarantine.reason"), "sdm-invalid")
        self.assertEqual(msg.headers.get("quarantine.source"), "opcua")
        self.assertEqual(msg.headers.get("quarantine.model"), "DeviceMeasurement")


if __name__ == "__main__":
    unittest.main()
