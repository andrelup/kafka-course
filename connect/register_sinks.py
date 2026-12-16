"""Registers one Kafka Connect file sink per topic (<participant>.curated and <participant>.cuarentena)
and removes the three Phase-1 connectors. Run from the repo root: python connect/register_sinks.py"""
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from participants import load_participants  # noqa: E402

CONNECT_URL = "http://127.0.0.1:8083/connectors"
OLD_CONNECTORS = ["iot-file-sink", "erp-file-sink", "inventory-file-sink"]


def sink_configs(participants: dict[str, dict]) -> dict[str, dict]:
    """Return {connector name: config}, two sinks per participant (curated and cuarentena)."""
    configs = {}
    for pid in participants:
        for kind in ("curated", "cuarentena"):
            topic = f"{pid}.{kind}"
            # quarantine bodies can be non-JSON, truncated or multi-line, so that file is a plain log
            extension = "jsonl" if kind == "curated" else "log"
            configs[f"{topic}-file-sink"] = {
                "connector.class": "org.apache.kafka.connect.file.FileStreamSinkConnector",
                "tasks.max": "1",
                "topics": topic,
                "file": f"/data/output/{topic}.{extension}",
            }
    return configs


def _request(method: str, url: str, body: dict | None = None) -> int:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main() -> None:
    for name in OLD_CONNECTORS:
        status = _request("DELETE", f"{CONNECT_URL}/{name}")
        print(f"DELETE {name}: {status}" + (" (not there, fine)" if status == 404 else ""))
        if status not in (204, 404):
            sys.exit(f"could not delete {name}")
    for name, config in sink_configs(load_participants()).items():
        status = _request("PUT", f"{CONNECT_URL}/{name}/config", config)
        print(f"PUT {name}: {status}")
        if status not in (200, 201):
            sys.exit(f"could not register {name}")


if __name__ == "__main__":
    main()
