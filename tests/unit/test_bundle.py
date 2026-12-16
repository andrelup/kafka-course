import json
import unittest
from pathlib import Path

from jsonschema import Draft202012Validator
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

from sdm.bundle import bundle_schema, context_url, load_manifest, model_types, official_schema_path
from sdm.fetch_sdm import SDM_DIR
from tests.unit.sdm_samples import INVALID, VALID


def load_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def all_refs(node):
    """Every "$ref" value found anywhere in a JSON document."""
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str):
                yield value
            else:
                yield from all_refs(value)
    elif isinstance(node, list):
        for item in node:
            yield from all_refs(item)


def official_validator(model_type):
    """Validator for the vendored official schema; $refs resolve to vendored files, anything else raises."""
    urls = {url: entry["local"] for entry in load_manifest()["files"] for url in entry["ref_urls"]}

    def retrieve(uri):
        if uri not in urls:
            raise LookupError(f"unexpected external reference: {uri}")
        return Resource.from_contents(load_json(SDM_DIR / urls[uri]), default_specification=DRAFT202012)

    schema = load_json(official_schema_path(model_type))
    return Draft202012Validator(schema, registry=Registry(retrieve=retrieve))


class BundleTest(unittest.TestCase):
    def test_seven_models(self):
        self.assertEqual(len(model_types()), 7)
        self.assertEqual(model_types(), sorted(model_types()))

    def test_bundles_have_no_external_refs(self):
        for t in model_types():
            refs = list(all_refs(bundle_schema(t)))
            self.assertTrue(refs, t)
            self.assertTrue(all(r.startswith("#") for r in refs), t)

    def test_bundle_is_a_fresh_copy_and_keeps_root_id(self):
        first = bundle_schema("AirQualityObserved")
        first["mutated"] = True
        second = bundle_schema("AirQualityObserved")
        self.assertNotIn("mutated", second)
        self.assertEqual(second["$id"], load_json(official_schema_path("AirQualityObserved"))["$id"])
        for document in second["$defs"].values():
            self.assertNotIn("$id", document)
            self.assertNotIn("$schema", document)

    def test_same_verdict_as_official_files(self):
        for t in model_types():
            official = official_validator(t)
            bundled = Draft202012Validator(bundle_schema(t))
            example = load_json(SDM_DIR / load_manifest()["models"][t]["example"])
            for doc in [example, VALID[t], *INVALID[t]]:
                self.assertEqual(sorted(e.message for e in official.iter_errors(doc)),
                                 sorted(e.message for e in bundled.iter_errors(doc)), t)
            self.assertTrue(official.is_valid(example), f"official example of {t} is invalid")

    def test_valid_samples_are_valid_and_invalid_samples_are_invalid(self):
        for t in model_types():
            validator = Draft202012Validator(bundle_schema(t))
            self.assertEqual(list(validator.iter_errors(VALID[t])), [], t)
            self.assertTrue(INVALID[t], t)
            for doc in INVALID[t]:
                self.assertFalse(validator.is_valid(doc), t)

    def test_context_url_is_pinned(self):
        self.assertRegex(context_url("AirQualityObserved"),
                         r"^https://raw\.githubusercontent\.com/smart-data-models/dataModel\.Environment/[0-9a-f]{40}/context\.jsonld$")


if __name__ == "__main__":
    unittest.main()
