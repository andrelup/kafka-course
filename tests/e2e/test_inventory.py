"""Inventory (MongoDB): every stock entry of a product becomes its own InventoryItem in <participant>.curated.
An invalid item is quarantined alone, with the whole product document as body; the other items are curated.

Every test inserts a product with a random SKU and deletes it afterwards. NiFi takes a snapshot every 60 s.
Needs the docker compose stack and the deployed flows: python nifi/setup_flows.py --participant org-a
"""
import random
import unittest
from datetime import datetime, timezone

from sdm.check_curated import check_entity
from tests.e2e.support import CONF, PARTICIPANT, TopicWatcher, as_json, mongo_db, require_stack

CURATED = f"{PARTICIPANT}.curated"
QUARANTINE = f"{PARTICIPANT}.cuarentena"
ITEM = f"urn:ngsi-ld:InventoryItem:{PARTICIPANT}"
TIMEOUT = 90   # the snapshot runs every 60 s


class InventoryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        require_stack()

    def setUp(self):
        self.products = mongo_db(CONF["inventory_database"]).products
        self.skus = []
        self.addCleanup(lambda: self.products.delete_many({"sku": {"$in": self.skus}}))

    def insert_product(self, stock=None, **extra) -> str:
        sku = f"T-{random.randrange(100000, 999999)}"
        self.skus.append(sku)
        product = {"sku": sku, "name": f"Test product {sku}", "category": "test", "unitPrice": 1.5,
                   "currency": "EUR", "updatedAt": datetime.now(timezone.utc).replace(microsecond=0), **extra}
        if stock is not None:
            product["stock"] = stock
        self.products.insert_one(product)
        return sku

    def test_product_becomes_one_item_per_warehouse(self):
        with TopicWatcher(CURATED) as watcher:
            sku = self.insert_product([{"warehouse": "MAD-01", "quantity": 5, "reorderPoint": 20},
                                       {"warehouse": "BCN-01", "quantity": 7, "reorderPoint": 20}])
            madrid = watcher.wait_for(lambda m: m.key == f"{ITEM}:{sku}.MAD-01", TIMEOUT)
            barcelona = watcher.wait_for(lambda m: m.key == f"{ITEM}:{sku}.BCN-01", TIMEOUT)
        for msg, warehouse, quantity in ((madrid, "MAD-01", 5), (barcelona, "BCN-01", 7)):
            entity = as_json(msg)
            self.assertEqual(entity["physicalStock"], {"type": "Property", "value": quantity})
            self.assertEqual(entity["warehouseID"]["value"], warehouse)
            self.assertEqual(entity["itemNumber"]["value"], sku)
            self.assertEqual(entity["source"]["value"], f"urn:{PARTICIPANT}:inventory")
            self.assertEqual(entity["dataProvider"]["value"], PARTICIPANT)
            for dropped in ("category", "unitPrice", "currency", "reorderPoint"):
                self.assertNotIn(dropped, entity)
            self.assertEqual(check_entity(entity, participant=PARTICIPANT), [])

    def test_invalid_item_is_quarantined_alone(self):
        with TopicWatcher(CURATED) as curated, TopicWatcher(QUARANTINE) as quarantine:
            sku = self.insert_product([{"warehouse": "MAD-01", "quantity": "lots"},
                                       {"warehouse": "BCN-01", "quantity": 3}])
            good = curated.wait_for(lambda m: m.key == f"{ITEM}:{sku}.BCN-01", TIMEOUT)
            bad = quarantine.wait_for(lambda m: m.headers.get("quarantine.entity") == f"{ITEM}:{sku}.MAD-01",
                                      TIMEOUT)
        self.assertEqual(as_json(good)["physicalStock"]["value"], 3)
        self.assertEqual(bad.headers["quarantine.reason"], "sdm-invalid")
        self.assertEqual(bad.headers["quarantine.source"], "inventory")
        self.assertEqual(bad.headers["quarantine.model"], "InventoryItem")
        body = as_json(bad)   # the whole product document, not only the failing item
        self.assertEqual(body["sku"], sku)
        self.assertEqual([s["warehouse"] for s in body["stock"]], ["MAD-01", "BCN-01"])
        # fields the mapping does not read are kept too: it is the whole document as stored in MongoDB, _id included
        self.assertEqual(body["category"], "test")
        self.assertEqual(body["unitPrice"], 1.5)
        self.assertIn("_id", body)   # the identifier MongoDB gave the document arrives too

    def test_product_without_stock_is_quarantined(self):
        with TopicWatcher(QUARANTINE) as watcher:
            sku = self.insert_product()
            msg = watcher.wait_for(lambda m: sku in m.value, TIMEOUT)
        self.assertEqual(msg.headers["quarantine.reason"], "mapping-failed")
        self.assertEqual(msg.headers["quarantine.source"], "inventory")
        self.assertEqual(msg.headers["quarantine.model"], "InventoryItem")
        self.assertEqual(as_json(msg)["sku"], sku)

    def test_product_with_empty_stock_is_quarantined(self):
        # the snapshot repeats every 60 s, so the quarantine may repeat: at least one, and never an entity
        with TopicWatcher(QUARANTINE) as quarantine, TopicWatcher(CURATED) as curated:
            sku = self.insert_product([])
            msg = quarantine.wait_for(lambda m: sku in m.value, TIMEOUT)
            with self.assertRaisesRegex(AssertionError, "no matching message"):
                curated.wait_for(lambda m: sku in (m.key or ""), timeout=3)
        self.assertEqual(msg.headers["quarantine.reason"], "mapping-failed")
        self.assertEqual(msg.headers["quarantine.source"], "inventory")
        self.assertEqual(msg.headers["quarantine.model"], "InventoryItem")
        body = as_json(msg)   # the whole product document
        self.assertEqual(body["sku"], sku)
        self.assertEqual(body["stock"], [])
        self.assertEqual(body["category"], "test")


if __name__ == "__main__":
    unittest.main()
