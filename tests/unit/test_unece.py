import unittest

from simulators.unece import code_to_unit_id, unit_id_to_code


class UneceTest(unittest.TestCase):
    def test_known_codes(self):
        self.assertEqual({c: code_to_unit_id(c) for c in ("CEL", "BAR", "MTS", "AMP", "C62")},
                         {"CEL": 4408652, "BAR": 4342098, "MTS": 5067859, "AMP": 4279632, "C62": 4404786})

    def test_round_trip(self):
        for code in ("CEL", "BAR", "MTS", "AMP", "C62", "KG"):
            self.assertEqual(unit_id_to_code(code_to_unit_id(code)), code)


if __name__ == "__main__":
    unittest.main()
