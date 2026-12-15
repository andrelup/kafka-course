"""Shared helpers for the end-to-end tests (they need the docker compose stack running)."""
import atexit
import json
import os
import ssl
import time
import unittest
import urllib.error
import urllib.request
from collections import namedtuple
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from pymongo import MongoClient

from participants import get_participant

KAFKA = "localhost:9092"
# IPv4 only: on Windows a first attempt over IPv6 (::1) makes requests such as get_watermark_offsets
# fail with "Broker transport failure" instead of waiting for the IPv4 connection
KAFKA_CONFIG = {"bootstrap.servers": KAFKA, "broker.address.family": "v4"}
# 127.0.0.1 avoids the IPv6 attempt of localhost on Windows (+2 s); the Host header avoids 400 Invalid SNI
NIFI_CONFIG_URL = "https://127.0.0.1:8443/nifi-api/access/config"
NIFI_HOST_HEADER = "localhost:8443"


def load_dotenv(path=Path(__file__).resolve().parent.parent.parent / ".env"):
    """Read KEY=VALUE lines from the project's .env without overriding real env vars."""
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())


load_dotenv()

PARTICIPANT = os.getenv("E2E_PARTICIPANT", "org-a")
CONF = get_participant(PARTICIPANT)

Message = namedtuple("Message", "key value headers")


def require_stack() -> None:
    """Skip the test when Kafka or NiFi is not reachable."""
    try:
        AdminClient(KAFKA_CONFIG).list_topics(timeout=10)
    except Exception as e:
        raise unittest.SkipTest(f"Kafka is not reachable on {KAFKA}: {e}")
    insecure = ssl.create_default_context()  # NiFi uses a self-signed certificate (local call only)
    insecure.check_hostname = False
    insecure.verify_mode = ssl.CERT_NONE
    try:
        request = urllib.request.Request(NIFI_CONFIG_URL, headers={"Host": NIFI_HOST_HEADER})
        urllib.request.urlopen(request, timeout=10, context=insecure).close()
    except urllib.error.HTTPError:
        pass  # NiFi answered (it may require a login): it is up
    except Exception as e:
        raise unittest.SkipTest(f"NiFi is not reachable on {NIFI_CONFIG_URL}: {e}")


def pg_connect(database: str):
    """Open an autocommit connection to one database of the PostgreSQL server."""
    return psycopg.connect(
        host="localhost", port=5432, dbname=database,
        user=os.getenv("POSTGRES_USER", "nebula"), password=os.environ["POSTGRES_PASSWORD"],
        autocommit=True)


_mongo_client = None


def mongo_db(name: str):
    """Return one database of the MongoDB server (the client is shared and lives until exit)."""
    global _mongo_client
    if _mongo_client is None:
        user, password = os.getenv("MONGO_USER", "nebula"), os.environ["MONGO_PASSWORD"]
        _mongo_client = MongoClient(f"mongodb://{user}:{password}@localhost:27017/?authSource=admin")
        atexit.register(_mongo_client.close)
    return _mongo_client[name]


def post(port: int, path: str, body: bytes) -> int:
    """POST a body to a NiFi listener on 127.0.0.1 and return the HTTP status."""
    req = urllib.request.Request(f"http://127.0.0.1:{port}/{path.lstrip('/')}", data=body,
                                 method="POST", headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def _text(data):
    return None if data is None else data.decode("utf-8")


class TopicWatcher:
    """Reads only the messages that arrive after entering the context."""

    def __init__(self, topic: str):
        self.topic = topic
        self.consumer = None

    def __enter__(self):
        admin = AdminClient(KAFKA_CONFIG)
        self.consumer = Consumer({**KAFKA_CONFIG, "group.id": f"e2e-{time.time_ns()}",
                                  "enable.auto.commit": False})
        topic_meta = admin.list_topics(self.topic, timeout=10).topics.get(self.topic)
        if topic_meta is None or topic_meta.error is not None:
            for future in admin.create_topics([NewTopic(self.topic, 1, 1)]).values():
                try:
                    future.result()
                except Exception:
                    pass  # already created by someone else in the meantime
            self.consumer.assign([TopicPartition(self.topic, 0, 0)])
        else:
            partitions = []
            for p in topic_meta.partitions:
                _, high = self.consumer.get_watermark_offsets(TopicPartition(self.topic, p), timeout=10)
                partitions.append(TopicPartition(self.topic, p, high))
            self.consumer.assign(partitions)
        return self

    def __exit__(self, *exc):
        self.consumer.close()

    def wait_for(self, predicate, timeout: float = 30) -> Message:
        """Return the first new message matching predicate, or fail after timeout seconds."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            msg = self.consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            headers = {k: _text(v) for k, v in (msg.headers() or [])}
            message = Message(_text(msg.key()), _text(msg.value()), headers)
            if predicate(message):
                return message
        raise AssertionError(f"no matching message on topic {self.topic!r} within {timeout} s")


def as_json(msg: Message) -> dict:
    """Parse the value of a message as a JSON object."""
    return json.loads(msg.value)
