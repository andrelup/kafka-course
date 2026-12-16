-- Runs only on the first start of the postgres container (empty volume).
-- Creates one simulated ERP database per participant and loads the same schema and seed
-- (erp.sql, mounted at /erp/erp.sql) into each. psql runs this file, so \connect and \i work.
CREATE DATABASE erp_org_a;
CREATE DATABASE erp_org_b;

\connect erp_org_a
\i /erp/erp.sql

\connect erp_org_b
\i /erp/erp.sql
