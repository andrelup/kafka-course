"""Check that the NGSI-LD entities in "<participant>.curated" conform to the official Smart Data Models.

Official schemas exist only for the key-values form, so a normalized entity is checked in two ways:
  1. each attribute's NGSI-LD kind (Property / Relationship / GeoProperty) must match the leading word
     of its description in the official schema;
  2. the entity is turned back into key-values and validated with the official (bundled) schema.

Usage: python sdm/check_curated.py --participant org-a [--limit N] [--bootstrap localhost:9092]
"""
import argparse
import json
import re
import sys
import time
import uuid
from functools import lru_cache
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from jsonschema import Draft202012Validator

from sdm.bundle import bundle_schema, context_url, model_types

CORE_CONTEXT = "https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.8.jsonld"
KINDS = ("Property", "Relationship", "GeoProperty")
NOT_ATTRIBUTES = ("id", "type", "@context")
NO_PROGRESS_SECONDS = 30


def to_key_values(entity):
    """Normalized -> key-values: drop @context, keep `value` (or `object`) of each attribute."""
    result = {}
    for name, attr in entity.items():
        if name == "@context":
            continue
        if name not in NOT_ATTRIBUTES and isinstance(attr, dict) and "type" in attr:
            result[name] = attr.get("object") if attr["type"] == "Relationship" else attr.get("value")
        else:
            result[name] = attr
    return result


def _resolve(schema, ref):
    """Follow a local "#/a/b" reference inside the bundle."""
    node = schema
    for part in ref[2:].split("/"):
        node = node[part.replace("~1", "/").replace("~0", "~")]
    return node


def _collect(node, schema, found, seen_refs):
    if not isinstance(node, dict):
        return
    ref = node.get("$ref")
    if ref and ref not in seen_refs:
        seen_refs.add(ref)
        _collect(_resolve(schema, ref), schema, found, seen_refs)
    for name, definition in node.get("properties", {}).items():
        found.setdefault(name, definition)
    for key in ("allOf", "anyOf", "oneOf"):
        for branch in node.get(key, []):
            _collect(branch, schema, found, seen_refs)


def _description(definition, schema, seen_refs):
    """Description of an attribute definition: its own, else the first one found through $ref / branches."""
    if not isinstance(definition, dict):
        return ""
    if definition.get("description"):
        return definition["description"]
    ref = definition.get("$ref")
    branches = [_resolve(schema, ref)] if ref and ref not in seen_refs else []
    seen_refs.add(ref)
    for key in ("oneOf", "anyOf", "allOf"):
        branches += definition.get(key, [])
    for branch in branches:
        text = _description(branch, schema, seen_refs)
        if text:
            return text
    return ""


def _kind_of(definition, schema):
    description = _description(definition, schema, set())
    for kind in KINDS:
        if description.startswith(kind + "."):
            return kind
    return "Property"


@lru_cache(maxsize=None)
def _kinds(model_type):
    schema = bundle_schema(model_type)
    found = {}
    _collect(schema, schema, found, set())
    return {name: _kind_of(d, schema) for name, d in found.items() if name not in NOT_ATTRIBUTES}


def attribute_kinds(model_type):
    """Attribute -> NGSI-LD kind, read from the description of each attribute in the official schema."""
    return dict(_kinds(model_type))


@lru_cache(maxsize=None)
def _validator(model_type):
    return Draft202012Validator(bundle_schema(model_type))


def check_entity(entity, participant=None):
    """Return the list of problems of a normalized entity (empty list = conforming)."""
    model_type = entity.get("type")
    if model_type not in model_types():
        return [f"unknown type {model_type!r}"]
    problems = []
    if entity.get("@context") != [context_url(model_type), CORE_CONTEXT]:
        problems.append(f"@context is {entity.get('@context')!r}, expected [{context_url(model_type)}, {CORE_CONTEXT}]")
    if participant is not None and not re.match(
            rf"^urn:ngsi-ld:{re.escape(model_type)}:{re.escape(participant)}:.+$", str(entity.get("id"))):
        problems.append(f"id {entity.get('id')!r} does not match urn:ngsi-ld:{model_type}:{participant}:<local id>")
    kinds = attribute_kinds(model_type)
    for name, attr in entity.items():
        if name in NOT_ATTRIBUTES:
            continue
        if name not in kinds:
            problems.append(f"attribute {name!r} is not defined by {model_type}")
        elif not isinstance(attr, dict) or attr.get("type") != kinds[name]:
            got = attr.get("type") if isinstance(attr, dict) else repr(attr)
            problems.append(f"attribute {name!r} should be a {kinds[name]}, found {got}")
        elif kinds[name] != "Property":
            for extra in ("unitCode", "observedAt"):
                if extra in attr:
                    problems.append(f"attribute {name!r} is a {kinds[name]} and cannot have {extra}")
    for error in _validator(model_type).iter_errors(to_key_values(entity)):
        where = "/".join(str(p) for p in error.absolute_path) or "(entity)"
        problems.append(f"schema: {where}: {error.message}")
    return problems


def check_message(key, value, participant=None):
    """Problems of one Kafka record (raw key/value bytes, either may be None) as (label, problems)."""
    label = key.decode("utf-8", errors="replace") if key else "(no key)"
    if value is None:
        return label, ["empty value (tombstone)"]
    try:
        entity = json.loads(value)
    except ValueError as exc:
        return label, [f"not valid JSON: {exc}"]
    if not isinstance(entity, dict):
        return label, [f"JSON is a {type(entity).__name__}, expected an object"]
    return entity.get("id") or label, check_entity(entity, participant=participant)


def printable(text):
    """Escape control characters so text taken from a topic cannot drive the terminal."""
    return "".join(c if c.isprintable() else c.encode("unicode_escape").decode("ascii") for c in str(text))


def pending_partitions(end_offsets, next_offsets):
    """Partitions that still have messages to read: next offset to read is below the end offset."""
    return [tp for tp, (low, high) in end_offsets.items() if next_offsets.get(tp, low) < high]


def should_stop(total, limit, pending, idle_seconds):
    """Stop at --limit, when every partition reached its end offset, or after too long without progress."""
    if limit is not None and total >= limit:
        return True
    if pending is not None and not pending:
        return True
    return idle_seconds >= NO_PROGRESS_SECONDS


def main():
    from confluent_kafka import Consumer, KafkaError

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--participant", required=True)
    parser.add_argument("--limit", type=int, help="stop after N messages")
    parser.add_argument("--bootstrap", default="localhost:9092")
    args = parser.parse_args()

    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": f"check-curated-{uuid.uuid4()}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False,
                         "broker.address.family": "v4"})  # v4: on Windows "localhost" tries ::1 first
    topic = f"{args.participant}.curated"
    consumer.subscribe([topic])
    total = bad = 0
    end_offsets = None  # (topic, partition) -> (low, high), taken once the partitions are assigned
    next_offsets = {}
    last_progress = time.monotonic()
    try:
        while True:
            if end_offsets is None and consumer.assignment():
                end_offsets = {(tp.topic, tp.partition): consumer.get_watermark_offsets(tp, timeout=10)
                               for tp in consumer.assignment()}
            pending = None if end_offsets is None else pending_partitions(end_offsets, next_offsets)
            if should_stop(total, args.limit, pending, time.monotonic() - last_progress):
                break
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"kafka error: {printable(msg.error())}", file=sys.stderr)
                continue
            last_progress = time.monotonic()
            next_offsets[(msg.topic(), msg.partition())] = msg.offset() + 1
            total += 1
            label, problems = check_message(msg.key(), msg.value(), participant=args.participant)
            if problems:
                bad += 1
                print(f"{printable(label)}: " + "; ".join(printable(p) for p in problems))
    finally:
        consumer.close()
    print(f"checked {total} entities, {bad} non-conforming")
    if total == 0:
        print(f"error: no messages read from {topic} (empty topic, missing topic or broker down)", file=sys.stderr)
        return 1
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
