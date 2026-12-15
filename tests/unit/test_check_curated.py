import copy
import json
import unittest

from sdm.bundle import context_url, model_types
from sdm.check_curated import attribute_kinds, check_entity, check_message, to_key_values
from tests.unit.sdm_samples import VALID

CORE_CONTEXT = "https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.8.jsonld"
OBSERVED = "2026-12-15T10:52:18+00:00"

# Spec section 8, normalized form.
SPEC_EXAMPLE = {
    "id": "urn:ngsi-ld:AirQualityObserved:org-a:AQ-001", "type": "AirQualityObserved",
    "dateObserved": {"type": "Property", "value": OBSERVED},
    "pm25": {"type": "Property", "value": 23, "unitCode": "GQ", "observedAt": OBSERVED},
    "no2": {"type": "Property", "value": 41, "unitCode": "GQ", "observedAt": OBSERVED},
    "location": {"type": "GeoProperty", "value": {"type": "Point", "coordinates": [-3.73, 40.31]}},
    "dataProvider": {"type": "Property", "value": "org-a"},
    "source": {"type": "Property", "value": "urn:org-a:iot-http"},
    "@context": [context_url("AirQualityObserved"), CORE_CONTEXT],
}

# Independent of attribute_kinds on purpose (spec 7.5).
RELATIONSHIPS = {"refDevice", "machine"}
UNIT_CODES = {"temperature": "CEL", "pm25": "GQ", "no2": "GQ"}
MEASURED = {"temperature", "pm25", "no2", "relativeHumidity", "numValue"}


def normalize(sample):
    entity = {"id": sample["id"], "type": sample["type"]}
    for name, value in sample.items():
        if name in ("id", "type"):
            continue
        if name == "location":
            entity[name] = {"type": "GeoProperty", "value": value}
        elif name in RELATIONSHIPS:
            entity[name] = {"type": "Relationship", "object": value}
        else:
            attr = {"type": "Property", "value": value}
            if name in MEASURED:
                attr["observedAt"] = sample["dateObserved"]
                unit = sample["unit"] if name == "numValue" else UNIT_CODES.get(name)
                if unit:
                    attr["unitCode"] = unit
            entity[name] = attr
    entity["@context"] = [context_url(sample["type"]), CORE_CONTEXT]
    return entity


class CheckCuratedTest(unittest.TestCase):
    def test_spec_example_conforms(self):
        self.assertEqual(check_entity(SPEC_EXAMPLE, participant="org-a"), [])

    def test_to_key_values_gives_back_the_sample(self):
        self.assertEqual(to_key_values(SPEC_EXAMPLE), VALID["AirQualityObserved"])

    def test_relationship_written_as_property_is_reported(self):
        entity = normalize(VALID["DeviceMeasurement"])
        entity["refDevice"] = {"type": "Property", "value": VALID["DeviceMeasurement"]["refDevice"]}
        problems = check_entity(entity, participant="org-a")
        self.assertTrue(any("refDevice" in p and "Relationship" in p for p in problems), problems)

    def test_attribute_outside_model_is_reported(self):
        entity = normalize(VALID["Organization"])
        entity["email"] = {"type": "Property", "value": "a@example.org"}
        problems = check_entity(entity, participant="org-a")
        self.assertTrue(any("email" in p for p in problems), problems)

    def test_schema_violation_is_reported(self):
        entity = copy.deepcopy(SPEC_EXAMPLE)
        entity["pm25"]["value"] = -1
        self.assertNotEqual(check_entity(entity, participant="org-a"), [])

    def test_wrong_participant_in_id_is_reported(self):
        problems = check_entity(SPEC_EXAMPLE, participant="org-b")
        self.assertTrue(any("id" in p for p in problems), problems)

    def test_wrong_context_is_reported(self):
        entity = copy.deepcopy(SPEC_EXAMPLE)
        entity["@context"] = [CORE_CONTEXT]
        problems = check_entity(entity, participant="org-a")
        self.assertTrue(any("@context" in p for p in problems), problems)

    def test_unknown_type_is_reported(self):
        entity = copy.deepcopy(SPEC_EXAMPLE)
        entity["type"] = "Nope"
        problems = check_entity(entity)
        self.assertTrue(any("Nope" in p for p in problems), problems)

    def test_unit_code_on_non_property_is_reported(self):
        entity = copy.deepcopy(SPEC_EXAMPLE)
        entity["location"]["unitCode"] = "GQ"
        problems = check_entity(entity, participant="org-a")
        self.assertTrue(any("location" in p and "unitCode" in p for p in problems), problems)

    def test_attribute_that_is_not_an_object_is_reported(self):
        entity = copy.deepcopy(SPEC_EXAMPLE)
        entity["pm25"] = 23
        problems = check_entity(entity, participant="org-a")
        self.assertTrue(any("pm25" in p for p in problems), problems)

    def test_kinds_come_from_schema(self):
        self.assertEqual(attribute_kinds("ManufacturingMachineOperation")["machine"], "Relationship")
        self.assertEqual(attribute_kinds("AirQualityObserved")["location"], "GeoProperty")
        self.assertEqual(attribute_kinds("AirQualityObserved")["pm25"], "Property")

    def test_round_trip_of_valid_samples(self):
        for model_type in model_types():
            with self.subTest(model_type):
                entity = normalize(VALID[model_type])
                self.assertEqual(check_entity(entity, participant="org-a"), [])


class CheckMessageTest(unittest.TestCase):
    def test_valid_message_has_no_problems(self):
        label, problems = check_message(b"k", json.dumps(SPEC_EXAMPLE).encode(), participant="org-a")
        self.assertEqual((label, problems), (SPEC_EXAMPLE["id"], []))

    def test_null_value_is_reported_with_the_key(self):
        label, problems = check_message(b"urn:x", None)
        self.assertEqual(label, "urn:x")
        self.assertEqual(len(problems), 1)

    def test_null_key_and_value(self):
        label, problems = check_message(None, None)
        self.assertEqual(label, "(no key)")
        self.assertEqual(len(problems), 1)

    def test_invalid_json_is_reported(self):
        _, problems = check_message(b"k", b"{truncated")
        self.assertTrue(any("JSON" in p for p in problems), problems)

    def test_json_array_is_reported(self):
        _, problems = check_message(b"k", b"[1, 2]")
        self.assertTrue(any("list" in p for p in problems), problems)

    def test_missing_type_is_reported(self):
        _, problems = check_message(b"k", b'{"id": "urn:x"}')
        self.assertNotEqual(problems, [])


if __name__ == "__main__":
    unittest.main()
