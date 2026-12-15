"""Simulates IoT devices sending readings to NiFi over HTTP.

Each device type uses its own raw format, as real vendors do.
NiFi normalizes them all into the common project model before
publishing them to Kafka.

Run:  python iot_simulator.py            (sends forever, Ctrl+C to stop)
      python iot_simulator.py --count 5  (sends 5 rounds and exits)
"""
import argparse
import json
import random
import time
import urllib.request
from datetime import datetime, timezone

NIFI_URL = "http://127.0.0.1:8081/iot"  # not "localhost": on Windows it tries IPv6 first (+2 s per request)


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def temperature_sensor(device_id):
    # Vendor A format
    return {"id": device_id, "type": "temperature", "temp": round(random.uniform(15, 30), 1),
            "hum": round(random.uniform(30, 70), 1), "ts": now_iso()}


def air_quality_sensor(device_id):
    # Vendor B format
    return {"deviceId": device_id, "kind": "air_quality",
            "readings": {"pm25": random.randint(2, 60), "no2": random.randint(5, 80)},
            "timestamp": now_iso()}


DEVICES = [
    ("TEMP-001", temperature_sensor),
    ("TEMP-002", temperature_sensor),
    ("AQ-001", air_quality_sensor),
]


def send(payload):
    req = urllib.request.Request(NIFI_URL, data=json.dumps(payload).encode("utf-8"),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=0, help="rounds to send (0 = forever)")
    parser.add_argument("--interval", type=float, default=2.0, help="seconds between rounds")
    args = parser.parse_args()

    rounds = 0
    try:
        while args.count == 0 or rounds < args.count:
            for device_id, build in DEVICES:
                payload = build(device_id)
                try:
                    status = send(payload)
                    print(f"{device_id} -> NiFi ({status}): {payload}")
                except OSError as e:
                    print(f"{device_id} -> NiFi failed: {e}")
            rounds += 1
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("Simulator stopped")


if __name__ == "__main__":
    main()
