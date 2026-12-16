"""ERP (PostgreSQL): customers and work orders of the participant's database land in <participant>.curated as
Organization and ManufacturingMachineOperation. NiFi polls each table every 10 s by updated_at.

Every test inserts rows with random ids and deletes them afterwards. Needs the docker compose stack and the
deployed flows: python nifi/setup_flows.py --participant org-a
"""
import random
import unittest

from sdm.check_curated import check_entity
from tests.e2e.support import CONF, PARTICIPANT, TopicWatcher, as_json, pg_connect, require_stack

CURATED = f"{PARTICIPANT}.curated"
ORGANIZATION = f"urn:ngsi-ld:Organization:{PARTICIPANT}"
OPERATION = f"urn:ngsi-ld:ManufacturingMachineOperation:{PARTICIPANT}"
TIMEOUT = 40   # the tables are polled every 10 s


class ErpTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        require_stack()

    def setUp(self):
        self.pg = pg_connect(CONF["erp_database"])
        self.addCleanup(self.pg.close)
        self.customers, self.work_orders = [], []
        self.addCleanup(self.delete_rows)

    def delete_rows(self):
        self.pg.execute("DELETE FROM customers WHERE customer_id = ANY(%s)", (self.customers,))
        self.pg.execute("DELETE FROM work_orders WHERE work_order_id = ANY(%s)", (self.work_orders,))

    def insert_customer(self) -> tuple[str, str]:
        n = random.randrange(100000, 999999)
        customer_id = f"T-{n}"
        self.customers.append(customer_id)
        name = f"Test Customer {n} S.L."
        self.pg.execute(
            "INSERT INTO customers (customer_id, name, tax_id, email, phone, street, city, postal_code, segment) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'SMB')",
            (customer_id, name, f"X{n}", f"t{n}@test.example", "+34 900 111 222", "Calle Prueba 1", "Sevilla", "41001"))
        return customer_id, name

    def insert_work_order(self) -> str:
        work_order_id = f"WO-9{random.randrange(10000, 99999)}"
        self.work_orders.append(work_order_id)
        self.pg.execute(
            "INSERT INTO work_orders (work_order_id, machine_id, description, planned_start_at, planned_end_at, "
            "units_planned) VALUES (%s, 'PRESS-01', 'E2E test order', now() + interval '1 hour', "
            "now() + interval '3 hours', 300)", (work_order_id,))
        return work_order_id

    def test_new_customer_is_curated(self):
        with TopicWatcher(CURATED) as watcher:
            customer_id, name = self.insert_customer()
            key = f"{ORGANIZATION}:{customer_id}"
            msg = watcher.wait_for(lambda m: m.key == key, TIMEOUT)
        entity = as_json(msg)
        self.assertEqual(entity["legalName"], {"type": "Property", "value": name})
        self.assertEqual(entity["name"]["value"], name)
        self.assertEqual(entity["taxID"]["value"], f"X{customer_id[2:]}")
        self.assertEqual(entity["address"]["value"], {
            "streetAddress": "Calle Prueba 1", "addressLocality": "Sevilla",
            "postalCode": "41001", "addressCountry": "ES"})
        self.assertEqual(entity["source"]["value"], f"urn:{PARTICIPANT}:erp")
        self.assertEqual(entity["dataProvider"]["value"], PARTICIPANT)
        for dropped in ("email", "phone", "segment"):
            self.assertNotIn(dropped, entity)
        # the whole row is read (quarantine keeps it), but the curated message carries model attributes only
        for private in ("email", "phone", "@test.example", "+34 900 111 222"):
            self.assertNotIn(private, msg.value)
        self.assertEqual(check_entity(entity, participant=PARTICIPANT), [])

    def test_planned_work_order_is_curated(self):
        with TopicWatcher(CURATED) as watcher:
            work_order_id = self.insert_work_order()
            key = f"{OPERATION}:{work_order_id}"
            msg = watcher.wait_for(lambda m: m.key == key, TIMEOUT)
        entity = as_json(msg)
        self.assertEqual(entity["status"]["value"], "planned")
        self.assertEqual(entity["operationType"]["value"], ["process"])
        self.assertEqual(entity["machine"], {
            "type": "Relationship", "object": f"urn:ngsi-ld:ManufacturingMachine:{PARTICIPANT}:PRESS-01"})
        self.assertEqual(entity["operationOutput"]["value"], {"unitsPlanned": 300, "unitsProduced": 0})
        self.assertEqual(entity["source"]["value"], f"urn:{PARTICIPANT}:erp")
        for absent in ("startedAt", "endedAt", "result"):
            self.assertNotIn(absent, entity)   # null columns become absent attributes, never null
        self.assertEqual(check_entity(entity, participant=PARTICIPANT), [])

    def test_work_order_update_is_published_again(self):
        with TopicWatcher(CURATED) as watcher:
            work_order_id = self.insert_work_order()
            key = f"{OPERATION}:{work_order_id}"
            watcher.wait_for(lambda m: m.key == key, TIMEOUT)
            self.pg.execute("UPDATE work_orders SET status = 'ongoing', started_at = now() WHERE work_order_id = %s",
                            (work_order_id,))
            msg = watcher.wait_for(lambda m: m.key == key and as_json(m)["status"]["value"] == "ongoing", TIMEOUT)
        entity = as_json(msg)
        self.assertIn("startedAt", entity)
        self.assertEqual(check_entity(entity, participant=PARTICIPANT), [])


if __name__ == "__main__":
    unittest.main()
