-- Simulated ERP database: customers and invoices (fictional companies and data).
-- Runs only on the first start of the postgres container (empty volume).

-- Keeps updated_at current, so NiFi can read inserts AND updates incrementally.
CREATE FUNCTION touch_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE customers (
    customer_id  VARCHAR(10)  PRIMARY KEY,
    name         VARCHAR(120) NOT NULL,
    tax_id       VARCHAR(20)  NOT NULL UNIQUE,
    email        VARCHAR(120) NOT NULL,
    phone        VARCHAR(20),
    street       VARCHAR(120),
    city         VARCHAR(60),
    postal_code  VARCHAR(10),
    country      CHAR(2)      NOT NULL DEFAULT 'ES',
    segment      VARCHAR(12)  NOT NULL CHECK (segment IN ('SMB', 'ENTERPRISE', 'PUBLIC')),
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE invoices (
    invoice_id      BIGSERIAL     PRIMARY KEY,
    invoice_number  VARCHAR(20)   NOT NULL UNIQUE,
    customer_id     VARCHAR(10)   NOT NULL REFERENCES customers,
    issue_date      DATE          NOT NULL DEFAULT current_date,
    due_date        DATE          NOT NULL DEFAULT current_date + 30,
    currency        CHAR(3)       NOT NULL DEFAULT 'EUR',
    net_amount      NUMERIC(12, 2) NOT NULL DEFAULT 0,
    tax_amount      NUMERIC(12, 2) NOT NULL DEFAULT 0,
    total_amount    NUMERIC(12, 2) NOT NULL DEFAULT 0,
    status          VARCHAR(10)   NOT NULL DEFAULT 'ISSUED'
                    CHECK (status IN ('ISSUED', 'PAID', 'OVERDUE', 'CANCELLED')),
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- Insert-only table: NiFi reads it incrementally by line_id
CREATE TABLE invoice_lines (
    line_id     BIGSERIAL     PRIMARY KEY,
    invoice_id  BIGINT        NOT NULL REFERENCES invoices,
    line_no     INT           NOT NULL,
    sku         VARCHAR(20)   NOT NULL,        -- product in the MongoDB inventory
    description VARCHAR(120)  NOT NULL,
    quantity    INT           NOT NULL CHECK (quantity > 0),
    unit_price  NUMERIC(10, 2) NOT NULL,
    line_total  NUMERIC(12, 2) GENERATED ALWAYS AS (quantity * unit_price) STORED,
    UNIQUE (invoice_id, line_no)
);

CREATE TRIGGER customers_touch BEFORE UPDATE ON customers
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER invoices_touch BEFORE UPDATE ON invoices
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

INSERT INTO customers (customer_id, name, tax_id, email, phone, street, city, postal_code, segment) VALUES
    ('C-0001', 'Ferretería Montes S.L.',          'B10000001', 'compras@montes.example',     '+34 900 000 001', 'Calle Mayor 12',          'Madrid',    '28013', 'SMB'),
    ('C-0002', 'Distribuciones Albor S.A.',       'A10000002', 'pedidos@albor.example',      '+34 900 000 002', 'Av. de la Industria 45',  'Getafe',    '28906', 'ENTERPRISE'),
    ('C-0003', 'Talleres Ribera S.L.',            'B10000003', 'admin@ribera.example',       '+34 900 000 003', 'Polígono Sur, nave 7',    'Zaragoza',  '50012', 'SMB'),
    ('C-0004', 'Construcciones Vega Alta S.A.',   'A10000004', 'compras@vegaalta.example',   '+34 900 000 004', 'Paseo del Río 3',         'Valencia',  '46010', 'ENTERPRISE'),
    ('C-0005', 'Consorcio de Aguas del Norte',    'Q10000005', 'contratacion@aguas.example', '+34 900 000 005', 'Plaza Nueva 1',           'Bilbao',    '48005', 'PUBLIC'),
    ('C-0006', 'Logística Brisa S.L.',            'B10000006', 'facturas@brisa.example',     '+34 900 000 006', 'Calle del Puerto 88',     'Barcelona', '08039', 'SMB');

INSERT INTO invoices (invoice_number, customer_id, issue_date, due_date, status) VALUES
    ('F2026-000001', 'C-0001', current_date - 40, current_date - 10, 'PAID'),
    ('F2026-000002', 'C-0002', current_date - 35, current_date - 5,  'OVERDUE'),
    ('F2026-000003', 'C-0004', current_date - 12, current_date + 18, 'ISSUED'),
    ('F2026-000004', 'C-0005', current_date - 3,  current_date + 27, 'ISSUED');

INSERT INTO invoice_lines (invoice_id, line_no, sku, description, quantity, unit_price) VALUES
    (1, 1, 'SKU-1001', 'Taladro percutor 800 W',          2,  89.90),
    (1, 2, 'SKU-1004', 'Guantes de nitrilo (caja 100)',  10,   9.50),
    (2, 1, 'SKU-1003', 'Casco de seguridad',             25,  14.20),
    (3, 1, 'SKU-1006', 'Escalera de aluminio 3 peldaños', 4,  59.00),
    (3, 2, 'SKU-1002', 'Juego de llaves Allen',           6,  12.75),
    (4, 1, 'SKU-1005', 'Cinta métrica 5 m',              30,   6.40);

-- Header totals from the lines (21 % VAT)
UPDATE invoices i
   SET net_amount = l.net, tax_amount = round(l.net * 0.21, 2), total_amount = l.net + round(l.net * 0.21, 2)
  FROM (SELECT invoice_id, sum(line_total) AS net FROM invoice_lines GROUP BY invoice_id) l
 WHERE l.invoice_id = i.invoice_id;
