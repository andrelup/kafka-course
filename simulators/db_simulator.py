"""Simulates the business applications that write to the corporate databases of one participant.

Each round, in the ERP (PostgreSQL) and the warehouse system (MongoDB):
  - a work order is created, started, finished or cancelled (one step of its life cycle);
  - sometimes: units are dispatched from a warehouse, a customer changes its data, a new customer
    signs up, or a product below its reorder point is restocked.

NiFi picks the changes up: PostgreSQL incrementally (updated_at), MongoDB as a periodic stock snapshot.

Run:  python simulators/db_simulator.py                     (forever, Ctrl+C to stop)
      python simulators/db_simulator.py --count 5           (5 rounds and exits)
      python simulators/db_simulator.py --participant org-b (that participant's databases)
"""
import argparse
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from pymongo import MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))   # repo root: participants

from participants import get_participant, load_participants


def load_dotenv(path=Path(__file__).resolve().parent.parent / ".env"):
    """Read KEY=VALUE lines from the project's .env without overriding real env vars."""
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())


load_dotenv()
POSTGRES_USER = os.getenv("POSTGRES_USER", "nebula")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD") or sys.exit("Set POSTGRES_PASSWORD in .env")
MONGO_URI = (f"mongodb://{os.getenv('MONGO_USER', 'nebula')}:"
             f"{os.getenv('MONGO_PASSWORD') or sys.exit('Set MONGO_PASSWORD in .env')}"
             "@localhost:27017/?authSource=admin")
CITIES = [("Sevilla", "41001"), ("Málaga", "29001"), ("Valladolid", "47001"), ("Murcia", "30001")]
MACHINES = ["PRESS-01", "CONVEYOR-01"]
PRODUCTS = ["Stamp bracket batch", "Move pallets to packing", "Press seal plates", "Sort crates for dispatch"]


def now():
    return datetime.now(timezone.utc)


def create_work_order(pg):
    n = pg.execute("SELECT count(*) + 1 FROM work_orders").fetchone()[0]
    while pg.execute("SELECT 1 FROM work_orders WHERE work_order_id = %s", (f"WO-{n:06d}",)).fetchone():
        n += 1
    work_order_id, machine = f"WO-{n:06d}", random.choice(MACHINES)
    pg.execute("INSERT INTO work_orders (work_order_id, machine_id, description, planned_start_at, planned_end_at, "
               "units_planned) VALUES (%s, %s, %s, now() + interval '1 hour', now() + interval '5 hours', %s)",
               (work_order_id, machine, f"{random.choice(PRODUCTS)} {n}", random.randint(100, 500)))
    print(f"work order {work_order_id} planned on {machine}")


def start_work_order(pg):
    row = pg.execute("UPDATE work_orders SET status = 'ongoing', started_at = now() WHERE work_order_id = "
                     "(SELECT work_order_id FROM work_orders WHERE status IN ('planned', 'scheduled') "
                     "ORDER BY random() LIMIT 1) RETURNING work_order_id").fetchone()
    if row:
        print(f"work order {row[0]} started")


def finish_work_order(pg):
    """Finished with result ok (all units) or failed (only some of them)."""
    result = random.choice(["ok", "ok", "failed"])
    row = pg.execute("UPDATE work_orders SET status = 'finished', result = %s, ended_at = now(), "
                     "units_produced = CASE WHEN %s = 'ok' THEN units_planned ELSE units_planned * 6 / 10 END "
                     "WHERE work_order_id = (SELECT work_order_id FROM work_orders WHERE status = 'ongoing' "
                     "ORDER BY random() LIMIT 1) RETURNING work_order_id, units_produced",
                     (result, result)).fetchone()
    if row:
        print(f"work order {row[0]} finished ({result}, {row[1]} units)")


def cancel_work_order(pg):
    row = pg.execute("UPDATE work_orders SET status = 'cancelled' WHERE work_order_id = "
                     "(SELECT work_order_id FROM work_orders WHERE status IN ('planned', 'scheduled') "
                     "ORDER BY random() LIMIT 1) RETURNING work_order_id").fetchone()
    if row:
        print(f"work order {row[0]} cancelled")


def dispatch(products):
    """Units leave the fullest warehouse of a product."""
    in_stock = list(products.find({"stock.quantity": {"$gt": 0}}))
    if not in_stock:
        return
    p = random.choice(in_stock)
    wh = max(p["stock"], key=lambda s: s["quantity"])
    qty = min(wh["quantity"], random.randint(1, 12))
    products.update_one({"sku": p["sku"], "stock.warehouse": wh["warehouse"]},
                        {"$inc": {"stock.$.quantity": -qty}, "$set": {"updatedAt": now()}})
    print(f"dispatch  {qty} x {p['sku']} from {wh['warehouse']}")


def update_customer(pg):
    """The customer moves: the street changes (an attribute the Organization model keeps)."""
    row = pg.execute("UPDATE customers SET street = %s WHERE customer_id = "
                     "(SELECT customer_id FROM customers ORDER BY random() LIMIT 1) RETURNING customer_id",
                     (f"Calle Nueva {random.randint(1, 200)}",)).fetchone()
    print(f"customer  {row[0]} moved to a new street")


def new_customer(pg):
    # the highest numeric suffix + 1 never collides (a count would, once rows have been deleted);
    # the tax id is derived from the same number, so it stays unique too
    n = pg.execute("SELECT coalesce(max(substring(customer_id from '[0-9]+$')::int), 0) + 1 FROM customers").fetchone()[0]
    city, postal_code = random.choice(CITIES)
    customer_id = f"C-{n:04d}"
    pg.execute("INSERT INTO customers (customer_id, name, tax_id, email, phone, street, city, postal_code, segment) "
               "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
               (customer_id, f"Cliente Demo {n} S.L.", f"B{20000000 + n}", f"admin@cliente{n}.example",
                f"+34 900 000 {n:03d}", f"Calle Ficticia {n}", city, postal_code, random.choice(["SMB", "ENTERPRISE"])))
    print(f"customer  {customer_id} signed up ({city})")


def restock(products):
    p = products.find_one({"$expr": {"$anyElementTrue": {"$map": {
        "input": "$stock", "in": {"$lt": ["$$this.quantity", "$$this.reorderPoint"]}}}}})
    if p:
        wh = min(p["stock"], key=lambda s: s["quantity"])
        products.update_one({"sku": p["sku"], "stock.warehouse": wh["warehouse"]},
                            {"$inc": {"stock.$.quantity": 100}, "$set": {"updatedAt": now()}})
        print(f"restock   100 x {p['sku']} into {wh['warehouse']}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--participant", default="org-a", choices=sorted(load_participants()),
                        help="participant whose databases are written (default org-a)")
    parser.add_argument("--count", type=int, default=0, help="rounds to run (0 = forever)")
    parser.add_argument("--interval", type=float, default=5.0, help="seconds between rounds")
    args = parser.parse_args()

    conf = get_participant(args.participant)
    dsn = (f"host=localhost port=5432 dbname={conf['erp_database']} "
           f"user={POSTGRES_USER} password={POSTGRES_PASSWORD}")
    with psycopg.connect(dsn, autocommit=True) as pg, MongoClient(MONGO_URI) as mongo:
        products = mongo[conf["inventory_database"]]["products"]
        rounds = 0
        try:
            while args.count == 0 or rounds < args.count:
                random.choice([create_work_order, start_work_order, finish_work_order, cancel_work_order])(pg)
                if random.random() < 0.6:
                    dispatch(products)
                if random.random() < 0.15:
                    update_customer(pg)
                if random.random() < 0.05:
                    new_customer(pg)
                if random.random() < 0.3:
                    restock(products)
                rounds += 1
                time.sleep(args.interval)
        except KeyboardInterrupt:
            print("DB simulator stopped")


if __name__ == "__main__":
    main()
