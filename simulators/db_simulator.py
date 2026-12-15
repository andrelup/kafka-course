"""Simulates the business applications that write to the corporate databases.

Each round:
  - a sale: new invoice + lines in the ERP (PostgreSQL) and stock taken out of the
    inventory (MongoDB), as an ERP and a warehouse system would do;
  - sometimes: an invoice gets paid, a customer changes its data, a new customer
    signs up, or a product below its reorder point is restocked.

NiFi picks the changes up: PostgreSQL incrementally (updated_at / line_id),
MongoDB as a periodic stock snapshot.

Run:  python simulators/db_simulator.py            (forever, Ctrl+C to stop)
      python simulators/db_simulator.py --count 5  (5 rounds and exits)
"""
import argparse
import os
import random
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import psycopg
from pymongo import MongoClient


def load_dotenv(path=Path(__file__).resolve().parent.parent / ".env"):
    """Read KEY=VALUE lines from the project's .env without overriding real env vars."""
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())


load_dotenv()
PG_DSN = (f"host=localhost port=5432 dbname={os.getenv('POSTGRES_DB', 'nebula')} "
          f"user={os.getenv('POSTGRES_USER', 'nebula')} "
          f"password={os.getenv('POSTGRES_PASSWORD') or sys.exit('Set POSTGRES_PASSWORD in .env')}")
MONGO_URI = (f"mongodb://{os.getenv('MONGO_USER', 'nebula')}:"
             f"{os.getenv('MONGO_PASSWORD') or sys.exit('Set MONGO_PASSWORD in .env')}"
             "@localhost:27017/?authSource=admin")
VAT = Decimal("0.21")
CITIES = [("Sevilla", "41001"), ("Málaga", "29001"), ("Valladolid", "47001"), ("Murcia", "30001")]


def now():
    return datetime.now(timezone.utc)


def sale(pg, products):
    """New invoice in the ERP and the sold units taken out of a warehouse."""
    customer_id = pg.execute("SELECT customer_id FROM customers ORDER BY random() LIMIT 1").fetchone()[0]
    in_stock = list(products.find({"stock.quantity": {"$gt": 0}}))
    lines = []
    for p in random.sample(in_stock, k=min(len(in_stock), random.randint(1, 3))):
        wh = max(p["stock"], key=lambda s: s["quantity"])            # ship from the fullest warehouse
        qty = min(wh["quantity"], random.randint(1, 12))
        lines.append((p, wh["warehouse"], qty))
    if not lines:
        return
    net = sum(Decimal(str(p["unitPrice"])) * qty for p, _, qty in lines)
    tax = (net * VAT).quantize(Decimal("0.01"))
    with pg.transaction():
        invoice_id = pg.execute("SELECT nextval('invoices_invoice_id_seq')").fetchone()[0]
        pg.execute("INSERT INTO invoices (invoice_id, invoice_number, customer_id, net_amount, tax_amount, total_amount) "
                   "VALUES (%s, %s, %s, %s, %s, %s)",
                   (invoice_id, f"F{now():%Y}-{invoice_id:06d}", customer_id, net, tax, net + tax))
        for n, (p, _, qty) in enumerate(lines, start=1):
            pg.execute("INSERT INTO invoice_lines (invoice_id, line_no, sku, description, quantity, unit_price) "
                       "VALUES (%s, %s, %s, %s, %s, %s)", (invoice_id, n, p["sku"], p["name"], qty, p["unitPrice"]))
    for p, warehouse, qty in lines:
        products.update_one({"sku": p["sku"], "stock.warehouse": warehouse},
                            {"$inc": {"stock.$.quantity": -qty}, "$set": {"updatedAt": now()}})
    print(f"sale      invoice {invoice_id} for {customer_id}: {net + tax} EUR, "
          f"{', '.join(f'{qty} x {p['sku']} from {wh}' for p, wh, qty in lines)}")


def pay_invoice(pg):
    row = pg.execute("UPDATE invoices SET status = 'PAID' WHERE invoice_id = "
                     "(SELECT invoice_id FROM invoices WHERE status IN ('ISSUED', 'OVERDUE') "
                     "ORDER BY random() LIMIT 1) RETURNING invoice_number").fetchone()
    if row:
        print(f"payment   {row[0]} -> PAID")


def update_customer(pg):
    row = pg.execute("UPDATE customers SET phone = %s WHERE customer_id = "
                     "(SELECT customer_id FROM customers ORDER BY random() LIMIT 1) RETURNING customer_id",
                     (f"+34 900 {random.randint(100, 999)} {random.randint(100, 999)}",)).fetchone()
    print(f"customer  {row[0]} changed its phone")


def new_customer(pg):
    n = pg.execute("SELECT count(*) + 1 FROM customers").fetchone()[0]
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
    parser.add_argument("--count", type=int, default=0, help="rounds to run (0 = forever)")
    parser.add_argument("--interval", type=float, default=5.0, help="seconds between rounds")
    args = parser.parse_args()

    with psycopg.connect(PG_DSN, autocommit=True) as pg, MongoClient(MONGO_URI) as mongo:
        products = mongo["inventory"]["products"]
        rounds = 0
        try:
            while args.count == 0 or rounds < args.count:
                sale(pg, products)
                if random.random() < 0.4:
                    pay_invoice(pg)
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
