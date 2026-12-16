"""Two participants on the same NiFi: the same local id gives different entity ids and nothing leaks
from one participant's topics into the other's.

The participants are explicit (org-a and org-b), not E2E_PARTICIPANT.
Needs the docker compose stack and both participants deployed: python nifi/setup_flows.py
"""
import json
import random
import unittest
from datetime import datetime, timezone

from participants import get_participant
from tests.e2e.support import TopicWatcher, as_json, post, require_stack

A, B = "org-a", "org-b"
PORT = {A: get_participant(A)["iot_port"], B: get_participant(B)["iot_port"]}


def unique_ts() -> str:
    """Now (UTC) with a random microsecond part: only this test sends it."""
    now = datetime.now(timezone.utc).replace(microsecond=random.randrange(1, 1_000_000))
    return now.isoformat(timespec="microseconds")


def air_quality(ts: str) -> bytes:
    return json.dumps({"deviceId": "AQ-001", "kind": "air_quality", "readings": {"pm25": 23, "no2": 41},
                       "timestamp": ts}).encode("utf-8")


class ParticipantsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        require_stack()

    def test_same_local_id_gives_different_entities(self):
        ts = unique_ts()
        body = air_quality(ts)
        keys = {p: f"urn:ngsi-ld:AirQualityObserved:{p}:AQ-001" for p in (A, B)}
        with TopicWatcher(f"{A}.curated") as watcher_a, TopicWatcher(f"{B}.curated") as watcher_b:
            self.assertEqual(post(PORT[A], "iot", body), 200)
            self.assertEqual(post(PORT[B], "iot", body), 200)
            found = {}
            for p, watcher in ((A, watcher_a), (B, watcher_b)):
                found[p] = watcher.wait_for(
                    lambda m, p=p: m.key == keys[p] and as_json(m)["dateObserved"]["value"] == ts)
        for p in (A, B):
            self.assertEqual(found[p].key, keys[p])
            entity = as_json(found[p])
            self.assertEqual(entity["id"], keys[p])
            self.assertEqual(entity["dataProvider"]["value"], p)
            self.assertEqual(entity["location"]["value"]["coordinates"], get_participant(p)["devices"]["AQ-001"])
        self.assertNotEqual(keys[A], keys[B])

    def test_no_cross_participant_leak(self):
        ts = unique_ts()
        with TopicWatcher(f"{B}.curated") as curated_b, TopicWatcher(f"{A}.curated") as curated_a:
            self.assertEqual(post(PORT[A], "iot", air_quality(ts)), 200)
            # the reading arrives in org-a (so the flow did run) ...
            curated_a.wait_for(lambda m: ":org-a:" in (m.key or "") and ts in m.value)
            # ... and org-b.curated receives no org-a key
            with self.assertRaisesRegex(AssertionError, "no matching message"):
                curated_b.wait_for(lambda m: ":org-a:" in (m.key or "") or ts in (m.value or ""), timeout=15)


if __name__ == "__main__":
    unittest.main()
