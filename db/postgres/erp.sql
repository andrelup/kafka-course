-- Simulated ERP database of one participant: customers and production work orders
-- (fictional companies and data). Included by init.sql once per participant database.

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

-- Production work orders; status and result use the official ManufacturingMachineOperation values.
CREATE TABLE work_orders (
    work_order_id    VARCHAR(12)  PRIMARY KEY,            -- WO-000001
    machine_id       VARCHAR(20)  NOT NULL,               -- OPC-UA object name: PRESS-01, CONVEYOR-01
    operation_type   VARCHAR(20)  NOT NULL DEFAULT 'process',
    description      VARCHAR(200) NOT NULL,
    status           VARCHAR(10)  NOT NULL DEFAULT 'planned'
                     CHECK (status IN ('planned', 'scheduled', 'ongoing', 'finished', 'cancelled')),
    result           VARCHAR(10)  CHECK (result IN ('ok', 'success', 'suspended', 'aborted', 'failed')),
    planned_start_at TIMESTAMPTZ  NOT NULL,
    planned_end_at   TIMESTAMPTZ  NOT NULL,
    started_at       TIMESTAMPTZ,
    ended_at         TIMESTAMPTZ,
    units_planned    INT          NOT NULL CHECK (units_planned > 0),
    units_produced   INT          NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TRIGGER customers_touch BEFORE UPDATE ON customers
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER work_orders_touch BEFORE UPDATE ON work_orders
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

INSERT INTO customers (customer_id, name, tax_id, email, phone, street, city, postal_code, segment) VALUES
    ('C-0001', 'Ferretería Montes S.L.',          'B10000001', 'compras@montes.example',     '+34 900 000 001', 'Calle Mayor 12',          'Madrid',    '28013', 'SMB'),
    ('C-0002', 'Distribuciones Albor S.A.',       'A10000002', 'pedidos@albor.example',      '+34 900 000 002', 'Av. de la Industria 45',  'Getafe',    '28906', 'ENTERPRISE'),
    ('C-0003', 'Talleres Ribera S.L.',            'B10000003', 'admin@ribera.example',       '+34 900 000 003', 'Polígono Sur, nave 7',    'Zaragoza',  '50012', 'SMB'),
    ('C-0004', 'Construcciones Vega Alta S.A.',   'A10000004', 'compras@vegaalta.example',   '+34 900 000 004', 'Paseo del Río 3',         'Valencia',  '46010', 'ENTERPRISE'),
    ('C-0005', 'Consorcio de Aguas del Norte',    'Q10000005', 'contratacion@aguas.example', '+34 900 000 005', 'Plaza Nueva 1',           'Bilbao',    '48005', 'PUBLIC'),
    ('C-0006', 'Logística Brisa S.L.',            'B10000006', 'facturas@brisa.example',     '+34 900 000 006', 'Calle del Puerto 88',     'Barcelona', '08039', 'SMB');

INSERT INTO work_orders (work_order_id, machine_id, description, status, result,
                         planned_start_at, planned_end_at, started_at, ended_at,
                         units_planned, units_produced) VALUES
    ('WO-000001', 'PRESS-01',    'Stamp bracket batch A',     'planned',  NULL,
     now() + interval '2 hours', now() + interval '6 hours', NULL, NULL, 500, 0),
    ('WO-000002', 'CONVEYOR-01', 'Move pallets to packing',   'ongoing',  NULL,
     now() - interval '1 hour',  now() + interval '3 hours', now() - interval '1 hour', NULL, 300, 120),
    ('WO-000003', 'PRESS-01',    'Stamp bracket batch Z',     'finished', 'ok',
     now() - interval '10 hours', now() - interval '6 hours', now() - interval '10 hours', now() - interval '6 hours', 400, 400);
