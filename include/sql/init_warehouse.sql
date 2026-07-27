-- ============================================================================
-- Warehouse initialization
-- Three schemas: raw (source-shaped landing tables), warehouse (modeled output),
-- and etl_control (watermarks + run audit log used by all 3 DAGs for
-- idempotent, backfill-safe processing).
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS etl_control;

-- ----------------------------------------------------------------------------
-- etl_control: shared across all 3 DAGs
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS etl_control.watermarks (
    pipeline_name   TEXT PRIMARY KEY,
    last_run_ts     TIMESTAMPTZ NOT NULL,
    last_batch_date DATE
);

CREATE TABLE IF NOT EXISTS etl_control.run_audit (
    id              BIGSERIAL PRIMARY KEY,
    pipeline_name   TEXT NOT NULL,
    dag_run_id      TEXT NOT NULL,
    task_id         TEXT NOT NULL,
    batch_date      DATE,
    rows_extracted  BIGINT,
    rows_loaded     BIGINT,
    status          TEXT NOT NULL,       -- 'success' | 'failed' | 'retried'
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ,
    error_message    TEXT
);

-- ============================================================================
-- DOMAIN 1: E-commerce orders -> dimensional warehouse
-- ============================================================================
CREATE TABLE IF NOT EXISTS raw.ecommerce_orders (
    order_id        BIGINT NOT NULL,
    customer_id     BIGINT NOT NULL,
    order_ts        TIMESTAMPTZ NOT NULL,
    status          TEXT NOT NULL,
    total_amount    NUMERIC(12,2) NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, ingested_at)
);

CREATE TABLE IF NOT EXISTS raw.ecommerce_order_items (
    order_id        BIGINT NOT NULL,
    product_id      BIGINT NOT NULL,
    quantity        INT NOT NULL,
    unit_price      NUMERIC(12,2) NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.ecommerce_customers (
    customer_id     BIGINT NOT NULL,
    customer_name   TEXT NOT NULL,
    region          TEXT NOT NULL,
    signup_date     DATE NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS warehouse.dim_customer (
    customer_id     BIGINT PRIMARY KEY,
    customer_name   TEXT NOT NULL,
    region          TEXT NOT NULL,
    signup_date     DATE NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS warehouse.fact_orders (
    order_id        BIGINT PRIMARY KEY,
    customer_id     BIGINT NOT NULL REFERENCES warehouse.dim_customer(customer_id),
    order_date      DATE NOT NULL,
    status          TEXT NOT NULL,
    item_count      INT NOT NULL,
    total_amount    NUMERIC(12,2) NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ============================================================================
-- DOMAIN 2: IoT sensor telemetry -> windowed aggregates
-- ============================================================================
CREATE TABLE IF NOT EXISTS raw.iot_sensor_readings (
    device_id       TEXT NOT NULL,
    reading_ts      TIMESTAMPTZ NOT NULL,
    metric          TEXT NOT NULL,      -- 'temperature' | 'humidity' | 'vibration'
    value           DOUBLE PRECISION NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS warehouse.agg_sensor_hourly (
    device_id       TEXT NOT NULL,
    metric          TEXT NOT NULL,
    window_start    TIMESTAMPTZ NOT NULL,
    avg_value       DOUBLE PRECISION NOT NULL,
    min_value       DOUBLE PRECISION NOT NULL,
    max_value       DOUBLE PRECISION NOT NULL,
    reading_count   INT NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (device_id, metric, window_start)
);

-- ============================================================================
-- DOMAIN 3: Financial transactions -> daily reconciliation
-- ============================================================================
CREATE TABLE IF NOT EXISTS raw.finance_transactions (
    txn_id          BIGINT NOT NULL,
    account_id      BIGINT NOT NULL,
    txn_ts          TIMESTAMPTZ NOT NULL,
    txn_type        TEXT NOT NULL,       -- 'debit' | 'credit'
    amount          NUMERIC(14,2) NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (txn_id, ingested_at)
);

CREATE TABLE IF NOT EXISTS warehouse.daily_account_reconciliation (
    account_id          BIGINT NOT NULL,
    business_date       DATE NOT NULL,
    opening_balance      NUMERIC(14,2) NOT NULL,
    total_debits        NUMERIC(14,2) NOT NULL,
    total_credits       NUMERIC(14,2) NOT NULL,
    closing_balance      NUMERIC(14,2) NOT NULL,
    txn_count           INT NOT NULL,
    reconciled          BOOLEAN NOT NULL DEFAULT false,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, business_date)
);

-- ============================================================================
-- Timezone: Airflow's logical dates (context["ds"], data_interval_start/end)
-- are always UTC internally, regardless of the host machine's local
-- timezone. If this database's default session timezone differs (e.g. the
-- OS locale set it to a local zone during initdb), every `timestamptz::date`
-- cast in the DAGs would shift by that offset, silently misaligning
-- extraction windows with Airflow's actual batch boundaries. Pin it
-- explicitly so every new connection agrees.
-- ============================================================================
ALTER DATABASE warehouse SET timezone TO 'UTC';

-- Seed a small amount of source data so DAGs have something to process on first run.
INSERT INTO raw.ecommerce_customers (customer_id, customer_name, region, signup_date)
VALUES
    (1, 'Amara Ndlovu', 'ZA', '2024-01-15'),
    (2, 'Jamal Okafor', 'NG', '2024-03-02'),
    (3, 'Priya Naidoo', 'ZA', '2024-06-20')
ON CONFLICT DO NOTHING;

-- ============================================================================
-- Grants: this script runs as the 'postgres' superuser (simplest path for
-- local dev via peer auth), which makes postgres -- not 'warehouse' -- the
-- owner of every schema/table above. The DAGs and seed script connect as
-- 'warehouse', so it needs explicit privileges on both existing objects and
-- anything created later.
-- ============================================================================
GRANT USAGE, CREATE ON SCHEMA raw, warehouse, etl_control TO warehouse;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA raw, warehouse, etl_control TO warehouse;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA raw, warehouse, etl_control TO warehouse;
ALTER DEFAULT PRIVILEGES IN SCHEMA raw GRANT ALL ON TABLES TO warehouse;
ALTER DEFAULT PRIVILEGES IN SCHEMA warehouse GRANT ALL ON TABLES TO warehouse;
ALTER DEFAULT PRIVILEGES IN SCHEMA etl_control GRANT ALL ON TABLES TO warehouse;
ALTER DEFAULT PRIVILEGES IN SCHEMA raw GRANT ALL ON SEQUENCES TO warehouse;
ALTER DEFAULT PRIVILEGES IN SCHEMA warehouse GRANT ALL ON SEQUENCES TO warehouse;
ALTER DEFAULT PRIVILEGES IN SCHEMA etl_control GRANT ALL ON SEQUENCES TO warehouse;
