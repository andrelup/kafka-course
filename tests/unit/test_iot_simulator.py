"""The faulty sensor of iot_simulator.py: each body comes with the outcome NiFi should give it."""
import json
import random
import unittest

from iot_simulator import faulty_reading


def readings_by_outcome(seed: int = 1, count: int = 500) -> dict[str, list[bytes]]:
    """{expected outcome: [body, ...]} for `count` readings of TEMP-003."""
    rng, seen = random.Random(seed), {}
    for _ in range(count):
        body, expected = faulty_reading(rng, "TEMP-003")
        seen.setdefault(expected, []).append(body)
    return seen


class FaultySensorTest(unittest.TestCase):
    def test_faulty_sensor_covers_every_case(self):
        self.assertEqual(set(readings_by_outcome()), {"curated", "invalid-json", "sdm-invalid", "unknown-device"})

    def test_invalid_json_bodies_do_not_parse(self):
        for body in readings_by_outcome()["invalid-json"]:
            with self.subTest(body=body), self.assertRaises(ValueError):
                json.loads(body)

    def test_sdm_invalid_bodies(self):
        for body in readings_by_outcome()["sdm-invalid"]:
            reading = json.loads(body)
            with self.subTest(body=body):
                # a registered vendor A reading, so that it reaches the official schema
                self.assertEqual((reading["id"], reading["type"]), ("TEMP-003", "temperature"))
                self.assertTrue(reading["temp"] == "N/A" or "ts" not in reading or reading["hum"] < 0)

    def test_unknown_device_uses_temp_999(self):
        for body in readings_by_outcome()["unknown-device"]:
            with self.subTest(body=body):
                self.assertEqual(json.loads(body)["id"], "TEMP-999")


if __name__ == "__main__":
    unittest.main()
