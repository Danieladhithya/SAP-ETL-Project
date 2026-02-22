-- =============================================================
-- SAP Data Migration & ETL Pipeline
-- SQL Schema – PostgreSQL
-- Simulates SAP SD/MM structured tables
-- =============================================================

-- Drop tables if re-running
DROP TABLE IF EXISTS etl_job_log CASCADE;
DROP TABLE IF EXISTS order_items CASCADE;
DROP TABLE IF EXISTS orders CASCADE;
DROP TABLE IF EXISTS customers CASCADE;
DROP TABLE IF EXISTS products CASCADE;
DROP TABLE IF EXISTS etl_failed_records CASCADE;

-- =============================================================
-- CUSTOMERS (SAP: KNA1 – General Data in Customer Master)
-- =============================================================
CREATE TABLE customers (
    customer_id         VARCHAR(20)     PRIMARY KEY,
    first_name          VARCHAR(100)    NOT NULL,
    last_name           VARCHAR(100)    NOT NULL,
    email               VARCHAR(255)    UNIQUE NOT NULL,
    company_name        VARCHAR(255),
    country_code        CHAR(2)         NOT NULL,
    phone               VARCHAR(30),
    credit_limit        NUMERIC(15, 2)  DEFAULT 0.00,
    currency            CHAR(3)         NOT NULL DEFAULT 'USD',
    registration_date   DATE,
    is_active           BOOLEAN         NOT NULL DEFAULT TRUE,
    customer_segment    VARCHAR(50),
    account_manager     VARCHAR(150),
    created_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT chk_credit_limit CHECK (credit_limit >= 0),
    CONSTRAINT chk_currency CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT chk_country_code CHECK (country_code ~ '^[A-Z]{2}$')
);

CREATE INDEX idx_customers_email ON customers(email);
CREATE INDEX idx_customers_country ON customers(country_code);
CREATE INDEX idx_customers_segment ON customers(customer_segment);

-- =============================================================
-- PRODUCTS (SAP: MARA – General Material Data)
-- =============================================================
CREATE TABLE products (
    product_code        VARCHAR(20)     PRIMARY KEY,
    product_name        VARCHAR(255)    NOT NULL,
    product_category    VARCHAR(100),
    unit_of_measure     VARCHAR(10)     NOT NULL DEFAULT 'EA',
    base_price          NUMERIC(15, 2)  NOT NULL,
    currency            CHAR(3)         NOT NULL DEFAULT 'USD',
    plant_code          VARCHAR(20),
    is_active           BOOLEAN         NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT chk_base_price CHECK (base_price >= 0)
);

INSERT INTO products (product_code, product_name, product_category, unit_of_measure, base_price, currency) VALUES
    ('MAT-1001', 'Raw Material Alpha',      'MATERIAL',  'KG',  250.00, 'USD'),
    ('SVC-2002', 'Consulting Service Pro',  'SERVICE',   'HR',  175.00, 'USD'),
    ('HW-3003',  'Industrial Hardware Set', 'HARDWARE',  'EA',  4200.00,'USD'),
    ('SW-4004',  'Enterprise Software Lic', 'SOFTWARE',  'EA',  8900.00,'USD'),
    ('CNS-5005', 'Managed Support Bundle',  'CONSULTING','MO',  1500.00,'USD');

-- =============================================================
-- ORDERS (SAP: VBAK – Sales Document Header)
-- =============================================================
CREATE TABLE orders (
    order_id            VARCHAR(20)     PRIMARY KEY,
    customer_id         VARCHAR(20)     NOT NULL REFERENCES customers(customer_id) ON DELETE RESTRICT,
    product_code        VARCHAR(20)     NOT NULL REFERENCES products(product_code) ON DELETE RESTRICT,
    quantity            INTEGER         NOT NULL,
    unit_price          NUMERIC(15, 2)  NOT NULL,
    total_amount        NUMERIC(18, 2)  NOT NULL,
    currency            CHAR(3)         NOT NULL DEFAULT 'USD',
    order_date          DATE            NOT NULL,
    delivery_date       DATE,
    status              VARCHAR(20)     NOT NULL DEFAULT 'OPEN',
    plant_code          VARCHAR(20),
    sales_org           VARCHAR(10),
    po_number           VARCHAR(50),
    payment_terms       VARCHAR(20),
    priority            VARCHAR(10)     NOT NULL DEFAULT 'MEDIUM',
    created_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT chk_quantity CHECK (quantity > 0),
    CONSTRAINT chk_unit_price CHECK (unit_price >= 0),
    CONSTRAINT chk_total_amount CHECK (total_amount >= 0),
    CONSTRAINT chk_order_status CHECK (status IN ('OPEN','CLOSED','PENDING','CANCELLED','PROCESSING')),
    CONSTRAINT chk_priority CHECK (priority IN ('HIGH','MEDIUM','LOW')),
    CONSTRAINT chk_delivery_after_order CHECK (delivery_date IS NULL OR delivery_date >= order_date)
);

CREATE INDEX idx_orders_customer ON orders(customer_id);
CREATE INDEX idx_orders_status ON orders(status);
CREATE INDEX idx_orders_date ON orders(order_date);
CREATE INDEX idx_orders_plant ON orders(plant_code);

-- =============================================================
-- ETL JOB LOG (SAP: SM37 – Background Job Log equivalent)
-- =============================================================
CREATE TABLE etl_job_log (
    job_id              SERIAL          PRIMARY KEY,
    job_name            VARCHAR(100)    NOT NULL,
    source_file         VARCHAR(255),
    status              VARCHAR(20)     NOT NULL DEFAULT 'RUNNING',
    records_extracted   INTEGER         DEFAULT 0,
    records_transformed INTEGER         DEFAULT 0,
    records_loaded      INTEGER         DEFAULT 0,
    records_failed      INTEGER         DEFAULT 0,
    started_at          TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at        TIMESTAMP,
    duration_seconds    NUMERIC(10, 2),
    error_message       TEXT,
    CONSTRAINT chk_job_status CHECK (status IN ('RUNNING','SUCCESS','FAILED','PARTIAL'))
);

-- =============================================================
-- FAILED RECORDS (Quarantine / Error Handling Table)
-- =============================================================
CREATE TABLE etl_failed_records (
    record_id           SERIAL          PRIMARY KEY,
    job_id              INTEGER         REFERENCES etl_job_log(job_id),
    source_table        VARCHAR(50)     NOT NULL,
    raw_record          TEXT            NOT NULL,
    failure_reason      TEXT            NOT NULL,
    failed_at           TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_failed_job ON etl_failed_records(job_id);
CREATE INDEX idx_failed_table ON etl_failed_records(source_table);
