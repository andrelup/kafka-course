"""Each participant has its own ERP (PostgreSQL) and inventory (MongoDB) database."""
import unittest

import psycopg

from participants import get_participant, load_participants
from tests.e2e.support import mongo_db, pg_connect


class DatabasesTest(unittest.TestCase):
    def test_erp_tables(self):
        for pid in load_participants():
            with self.subTest(participant=pid), pg_connect(get_participant(pid)["erp_database"]) as conn:
                cur = conn.execute("SELECT table_name FROM information_schema.tables "
                                   "WHERE table_schema = 'public'")
                self.assertEqual({r[0] for r in cur.fetchall()}, {"customers", "work_orders"})
                self.assertEqual(conn.execute("SELECT count(*) FROM customers").fetchone()[0], 6)

    def test_work_order_status_must_be_official(self):
        for pid in load_participants():
            with self.subTest(participant=pid), pg_connect(get_participant(pid)["erp_database"]) as conn:
                with self.assertRaises(psycopg.errors.CheckViolation):
                    conn.execute("INSERT INTO work_orders (work_order_id, machine_id, description, status, "
                                 "planned_start_at, planned_end_at, units_planned) "
                                 "VALUES ('WO-T', 'PRESS-01', 't', 'done', now(), now(), 1)")

    def test_inventory_has_six_products(self):
        for pid in load_participants():
            with self.subTest(participant=pid):
                db = mongo_db(get_participant(pid)["inventory_database"])
                self.assertEqual(db["products"].count_documents({}), 6)


if __name__ == "__main__":
    unittest.main()
