import unittest

from participants import get_participant, load_participants


class ParticipantsTest(unittest.TestCase):
    def test_both_participants_are_defined(self):
        self.assertEqual(sorted(load_participants()), ["org-a", "org-b"])

    def test_org_a_values(self):
        p = get_participant("org-a")
        self.assertEqual((p["iot_port"], p["opcua_agent_port"], p["opcua_server_port"]), (8081, 8082, 4840))
        self.assertEqual((p["erp_database"], p["inventory_database"]), ("erp_org_a", "inventory_org_a"))

    def test_org_b_values(self):
        p = get_participant("org-b")
        self.assertEqual((p["iot_port"], p["opcua_agent_port"], p["opcua_server_port"]), (8091, 8092, 4841))
        self.assertEqual((p["erp_database"], p["inventory_database"]), ("erp_org_b", "inventory_org_b"))

    def test_same_registered_devices_and_no_temp_999(self):
        for pid in ("org-a", "org-b"):
            devices = get_participant(pid)["devices"]
            self.assertEqual(sorted(devices), ["AQ-001", "TEMP-001", "TEMP-002", "TEMP-003"])
            self.assertTrue(all(len(c) == 2 for c in devices.values()))

    def test_unknown_participant_raises(self):
        with self.assertRaises(KeyError):
            get_participant("org-z")


if __name__ == "__main__":
    unittest.main()
