// Simulated inventory databases, one per participant: product catalog with stock per
// warehouse (fictional data). Runs only on the first start of the mongo container (empty volume).
const now = new Date();
const product = (sku, name, category, unitPrice, mad, bcn) => ({
  sku, name, category, unitPrice, currency: "EUR",
  stock: [
    { warehouse: "MAD-01", quantity: mad, reorderPoint: 20 },
    { warehouse: "BCN-01", quantity: bcn, reorderPoint: 20 }
  ],
  updatedAt: now
});

function seedInventory(name) {
  const inventory = db.getSiblingDB(name);
  inventory.products.createIndex({ sku: 1 }, { unique: true });
  inventory.products.insertMany([
    product("SKU-1001", "Taladro percutor 800 W",          "power-tools", 89.90, 40, 25),
    product("SKU-1002", "Juego de llaves Allen",           "hand-tools",  12.75, 120, 80),
    product("SKU-1003", "Casco de seguridad",              "safety",      14.20, 60, 35),
    product("SKU-1004", "Guantes de nitrilo (caja 100)",   "safety",       9.50, 200, 150),
    product("SKU-1005", "Cinta métrica 5 m",               "hand-tools",   6.40, 90, 70),
    product("SKU-1006", "Escalera de aluminio 3 peldaños", "equipment",   59.00, 15, 22)
  ]);
}

seedInventory("inventory_org_a");
seedInventory("inventory_org_b");
