"""HTTP sensors: vendor A and B readings land in <participant>.curated as Smart Data Models
(NGSI-LD normalized); faulty ones land in <participant>.cuarentena with the original body.

Every test sends a reading nobody else sends (a unique timestamp or note), so the tests do not depend on
each other nor on the simulators. Curated messages are matched by key and dateObserved, quarantined
ones by their exact body.

Needs the docker compose stack and the deployed flows: python nifi/setup_flows.py --participant org-a
"""
import json
import random
import unittest
import uuid
from datetime import datetime, timezone

from sdm.check_curated import check_entity
from tests.e2e.support import CONF, PARTICIPANT, Message, TopicWatcher, as_json, post, require_stack

CURATED = f"{PARTICIPANT}.curated"
QUARANTINE = f"{PARTICIPANT}.cuarentena"
INDOOR = f"urn:ngsi-ld:IndoorEnvironmentObserved:{PARTICIPANT}"
AIR_QUALITY = f"urn:ngsi-ld:AirQualityObserved:{PARTICIPANT}"


def unique_ts() -> str:
    """Now (UTC) with a random microsecond part: the simulator sends whole seconds only."""
    now = datetime.now(timezone.utc).replace(microsecond=random.randrange(1, 1_000_000))
    return now.isoformat(timespec="microseconds")


def encode(reading: dict) -> bytes:
    return json.dumps(reading, ensure_ascii=False).encode("utf-8")


class IotHttpTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        require_stack()

    def send(self, body: bytes) -> None:
        self.assertEqual(post(CONF["iot_port"], "iot", body), 200)

    def curated(self, reading: dict, key: str) -> dict:
        """Send a reading and return the curated entity with this key and the reading's timestamp."""
        ts = reading.get("ts") or reading.get("timestamp")
        with TopicWatcher(CURATED) as watcher:
            self.send(encode(reading))
            msg = watcher.wait_for(lambda m: m.key == key and as_json(m)["dateObserved"]["value"] == ts)
        return as_json(msg)

    def quarantined(self, body: bytes, match=None) -> Message:
        """Send a body and return its quarantine message (by default the one whose body is the sent bytes)."""
        with TopicWatcher(QUARANTINE) as watcher:
            self.send(body)
            return watcher.wait_for(match or (lambda m: m.value == body.decode("utf-8")))

    def assert_quarantine(self, msg: Message, reason: str) -> None:
        self.assertEqual(msg.headers.get("quarantine.reason"), reason)
        self.assertEqual(msg.headers.get("quarantine.source"), "iot-http")

    # ----------------------------------------------------------------------- curated

    def test_vendor_a_reading_is_curated(self):
        ts = unique_ts()
        entity = self.curated({"id": "TEMP-001", "type": "temperature", "temp": 21.5, "hum": 48.0, "ts": ts},
                              key=f"{INDOOR}:TEMP-001")
        self.assertEqual(entity["temperature"], {"type": "Property", "value": 21.5, "unitCode": "CEL", "observedAt": ts})
        self.assertEqual(entity["relativeHumidity"], {"type": "Property", "value": 0.48, "observedAt": ts})
        self.assertEqual(entity["location"]["value"]["coordinates"], CONF["devices"]["TEMP-001"])
        self.assertEqual(entity["dataProvider"]["value"], PARTICIPANT)
        self.assertEqual(entity["source"]["value"], f"urn:{PARTICIPANT}:iot-http")
        self.assertEqual(check_entity(entity, participant=PARTICIPANT), [])

    def test_vendor_b_reading_is_curated(self):
        ts = unique_ts()
        entity = self.curated({"deviceId": "AQ-001", "kind": "air_quality", "readings": {"pm25": 23, "no2": 41},
                               "timestamp": ts}, key=f"{AIR_QUALITY}:AQ-001")
        self.assertEqual(entity["pm25"], {"type": "Property", "value": 23, "unitCode": "GQ", "observedAt": ts})
        self.assertEqual(entity["no2"], {"type": "Property", "value": 41, "unitCode": "GQ", "observedAt": ts})
        self.assertEqual(entity["location"]["value"]["coordinates"], CONF["devices"]["AQ-001"])
        self.assertEqual(entity["dataProvider"]["value"], PARTICIPANT)
        self.assertEqual(entity["source"]["value"], f"urn:{PARTICIPANT}:iot-http")
        self.assertEqual(check_entity(entity, participant=PARTICIPANT), [])

    def test_payload_participant_is_ignored(self):
        ts = unique_ts()
        entity = self.curated({"id": "TEMP-002", "type": "temperature", "temp": 19.0, "hum": 50.0, "ts": ts,
                               "participant": "org-x"}, key=f"{INDOOR}:TEMP-002")
        self.assertEqual(entity["id"], f"{INDOOR}:TEMP-002")
        self.assertNotIn("participant", entity)
        self.assertEqual(entity["dataProvider"]["value"], PARTICIPANT)
        self.assertEqual(check_entity(entity, participant=PARTICIPANT), [])

    # ----------------------------------------------------------------------- quarantine

    def test_truncated_json_is_quarantined(self):
        body = encode({"id": "TEMP-003", "type": "temperature", "temp": 21.5, "hum": 48.0, "ts": unique_ts()})[:-9]
        self.assert_quarantine(self.quarantined(body), "invalid-json")

    def test_temp_not_a_number_is_quarantined(self):
        body = encode({"id": "TEMP-003", "type": "temperature", "temp": "N/A", "hum": 48.0, "ts": unique_ts()})
        msg = self.quarantined(body)
        self.assert_quarantine(msg, "sdm-invalid")
        self.assertEqual(msg.headers.get("quarantine.model"), "IndoorEnvironmentObserved")
        self.assertEqual(msg.headers.get("quarantine.entity"), f"{INDOOR}:TEMP-003")
        self.assertNotEqual(msg.headers.get("quarantine.errors", ""), "")

    def test_missing_ts_is_quarantined(self):
        body = encode({"id": "TEMP-003", "type": "temperature", "temp": 21.5, "hum": 48.0,
                       "note": f"e2e {uuid.uuid4()}"})   # no ts: the note makes the body unique
        self.assert_quarantine(self.quarantined(body), "sdm-invalid")

    def test_negative_humidity_is_quarantined(self):
        body = encode({"id": "TEMP-003", "type": "temperature", "temp": 21.5, "hum": -5.0, "ts": unique_ts()})
        self.assert_quarantine(self.quarantined(body), "sdm-invalid")

    def test_unregistered_device_is_quarantined(self):
        body = encode({"id": "TEMP-999", "type": "temperature", "temp": 21.5, "hum": 48.0, "ts": unique_ts()})
        msg = self.quarantined(body)
        self.assert_quarantine(msg, "unknown-device")
        self.assertEqual(msg.headers.get("quarantine.model"), "IndoorEnvironmentObserved")

    def test_empty_body_is_quarantined(self):
        msg = self.quarantined(b"", match=lambda m: not m.value and m.headers.get("quarantine.source") == "iot-http")
        self.assert_quarantine(msg, "invalid-json")

    def test_non_utf8_body_is_quarantined(self):
        token = f"e2e {uuid.uuid4()}"
        body = b"\xff\xfe junk " + token.encode()   # the undecodable bytes may be replaced in quarantine
        self.assert_quarantine(self.quarantined(body, match=lambda m: token in (m.value or "")), "invalid-json")

    def test_large_body_is_quarantined_unchanged(self):
        body = b'{"id": "TEMP-003", "note": "' + f"e2e {uuid.uuid4()} ".encode() + b"x" * 200_000   # not closed
        self.assert_quarantine(self.quarantined(body), "invalid-json")

    def test_unknown_vendor_type_is_quarantined(self):
        body = encode({"id": "TEMP-001", "type": "humidity", "hum": 50, "ts": unique_ts()})
        self.assert_quarantine(self.quarantined(body), "mapping-failed")

    def test_ambiguous_vendor_is_quarantined_once(self):
        # both vendor formats in one body, with registered ids: it must not become two inputs
        ts = unique_ts()
        body = encode({"id": "TEMP-001", "type": "temperature", "temp": 21.5, "hum": 48.0, "ts": ts,
                       "deviceId": "AQ-001", "kind": "air_quality", "readings": {"pm25": 23, "no2": 41},
                       "timestamp": ts})
        same_body = lambda m: m.value == body.decode("utf-8")
        keys = {f"{INDOOR}:TEMP-001", f"{AIR_QUALITY}:AQ-001"}
        with TopicWatcher(QUARANTINE) as quarantine, TopicWatcher(CURATED) as curated:
            self.send(body)
            self.assert_quarantine(quarantine.wait_for(same_body), "mapping-failed")
            with self.assertRaisesRegex(AssertionError, "no matching message"):   # no entity of either type
                curated.wait_for(lambda m: m.key in keys and as_json(m)["dateObserved"]["value"] == ts, timeout=5)
            with self.assertRaisesRegex(AssertionError, "no matching message"):   # no second copy
                quarantine.wait_for(same_body, timeout=2)

    def test_special_characters_survive_quarantine(self):
        # ReplaceText and Expression Language must not touch $1, \ or ${x}
        body = encode({"id": "TEMP-999", "type": "temperature", "temp": 21.5, "hum": 48.0, "ts": unique_ts(),
                       "note": "Plaza de España $1 \\ ${x}"})
        self.assertIn("España".encode("utf-8"), body)
        self.assert_quarantine(self.quarantined(body), "unknown-device")


if __name__ == "__main__":
    unittest.main()
