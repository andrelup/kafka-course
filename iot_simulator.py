"""Simulates IoT devices sending readings to NiFi over HTTP.

Each device type uses its own raw format, as real vendors do. NiFi maps them all to
Smart Data Models before publishing them to Kafka.

TEMP-003 is a faulty sensor: most of its readings are valid, but now and then it sends
one that NiFi must quarantine. Each faulty send is printed with its expected outcome.

Run:  python iot_simulator.py                     (sends forever, Ctrl+C to stop)
      python iot_simulator.py --count 5           (sends 5 rounds and exits)
      python iot_simulator.py --participant org-b (sends to that participant's NiFi port)
"""
import argparse
import json
import random
import time
import urllib.request
from datetime import datetime, timezone

from participants import get_participant, load_participants

FAULTY_DEVICE = "TEMP-003"
FAULT_RATE = 0.3   # share of the faulty sensor's readings that are faulty
# Every fault is one the flow or the official schemas catch (a humidity over 100 % would not be:
# IndoorEnvironmentObserved has no maximum for relativeHumidity).
FAULTS = ("truncated JSON", "temp is not a number", "no ts", "negative hum", "unregistered device")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def temperature_sensor(device_id, rng=random):
    # Vendor A format
    return {"id": device_id, "type": "temperature", "temp": round(rng.uniform(15, 30), 1),
            "hum": round(rng.uniform(30, 70), 1), "ts": now_iso()}


def air_quality_sensor(device_id, rng=random):
    # Vendor B format
    return {"deviceId": device_id, "kind": "air_quality",
            "readings": {"pm25": rng.randint(2, 60), "no2": rng.randint(5, 80)},
            "timestamp": now_iso()}


DEVICES = [
    ("TEMP-001", temperature_sensor),
    ("TEMP-002", temperature_sensor),
    ("AQ-001", air_quality_sensor),
]


def encode(reading):
    return json.dumps(reading).encode("utf-8")


def faulty_reading(rng: random.Random, device_id: str) -> tuple[bytes, str]:
    """One vendor A reading of the faulty sensor and the outcome NiFi should give it:
    "curated", "invalid-json", "sdm-invalid" or "unknown-device"."""
    reading = temperature_sensor(device_id, rng)
    if rng.random() >= FAULT_RATE:
        return encode(reading), "curated"
    fault = rng.choice(FAULTS)
    if fault == "truncated JSON":
        body = encode(reading)
        return body[:rng.randrange(1, len(body))], "invalid-json"
    if fault == "unregistered device":
        reading["id"] = "TEMP-999"
        return encode(reading), "unknown-device"
    if fault == "temp is not a number":
        reading["temp"] = "N/A"
    elif fault == "no ts":
        del reading["ts"]
    else:   # negative hum
        reading["hum"] = -round(rng.uniform(1, 10), 1)
    return encode(reading), "sdm-invalid"


def send(url, body):
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--participant", default="org-a", choices=sorted(load_participants()),
                        help="participant whose NiFi receives the readings (default org-a)")
    parser.add_argument("--count", type=int, default=0, help="rounds to send (0 = forever)")
    parser.add_argument("--interval", type=float, default=2.0, help="seconds between rounds")
    args = parser.parse_args()
    # not "localhost": on Windows it tries IPv6 first (+2 s per request)
    url = f"http://127.0.0.1:{get_participant(args.participant)['iot_port']}/iot"
    rng = random.Random()

    rounds = 0
    try:
        while args.count == 0 or rounds < args.count:
            sends = [(device_id, encode(build(device_id)), "curated") for device_id, build in DEVICES]
            sends.append((FAULTY_DEVICE, *faulty_reading(rng, FAULTY_DEVICE)))
            for device_id, body, expected in sends:
                label = device_id if expected == "curated" else f"{device_id} (FAULTY, expected {expected})"
                try:
                    status = send(url, body)
                    print(f"{label} -> NiFi ({status}): {body.decode('utf-8', errors='replace')}")
                except OSError as e:
                    print(f"{label} -> NiFi failed: {e}")
            rounds += 1
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("Simulator stopped")


if __name__ == "__main__":
    main()
