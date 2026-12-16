"""Build one self-contained JSON schema per Smart Data Model from the vendored official files.

The official schemas reference shared documents (common-schema.json, Environment-schema.json) by URL.
NiFi must validate offline, so each referenced document is embedded under "$defs" and every "$ref"
is rewritten to a local pointer. The vendored files are never modified: only the in-memory copy changes.
"""
import copy
import json
from functools import lru_cache

from sdm.fetch_sdm import SDM_DIR


@lru_cache(maxsize=None)
def _manifest():
    return json.loads((SDM_DIR / "manifest.json").read_text(encoding="utf-8"))


def load_manifest():
    return copy.deepcopy(_manifest())


def model_types():
    return sorted(_manifest()["models"])


def official_schema_path(model_type):
    return SDM_DIR / _manifest()["models"][model_type]["schema"]


def context_url(model_type):
    return _manifest()["models"][model_type]["context"]


def _load(local):
    return json.loads((SDM_DIR / local).read_text(encoding="utf-8"))


def _def_key(local):
    return local.replace("/", "_")


def _url_to_local():
    return {url: f["local"] for f in _manifest()["files"] for url in f["ref_urls"]}


def _rewrite_refs(node, urls, internal_prefix, found):
    """Rewrite every "$ref" in place. External URLs become "#/$defs/<key><fragment>" (and are added to
    `found`); with `internal_prefix`, "#/..." pointers are moved inside the embedded document."""
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str):
                node[key] = _rewrite_ref(value, urls, internal_prefix, found)
            else:
                _rewrite_refs(value, urls, internal_prefix, found)
    elif isinstance(node, list):
        for item in node:
            _rewrite_refs(item, urls, internal_prefix, found)


def _rewrite_ref(ref, urls, internal_prefix, found):
    if ref.startswith("#"):
        return internal_prefix + ref[1:] if internal_prefix else ref
    url, _, fragment = ref.partition("#")
    if url not in urls:
        raise ValueError(f"$ref to a document that is not vendored: {url}")
    found.append(urls[url])
    return f"#/$defs/{_def_key(urls[url])}{fragment}"


def bundle_schema(model_type):
    """Return a new dict: the official schema plus every document it references, with no external $ref."""
    urls = _url_to_local()
    schema = _load(_manifest()["models"][model_type]["schema"])
    pending = []
    _rewrite_refs(schema, urls, None, pending)

    embedded = {}
    while pending:
        local = pending.pop()
        if local in embedded:
            continue
        document = _load(local)
        document.pop("$id", None)
        document.pop("$schema", None)
        _rewrite_refs(document, urls, f"#/$defs/{_def_key(local)}", pending)
        embedded[local] = document

    defs = schema.setdefault("$defs", {})
    for local, document in embedded.items():
        defs[_def_key(local)] = document
    return schema
