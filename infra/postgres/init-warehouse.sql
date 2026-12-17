-- Idempotent PostgreSQL warehouse & Airflow metadata initialization.
-- Runs on first Postgres container start and is safe to re-execute.

CREATE SCHEMA IF NOT EXISTS raw_gold;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Staging tables populated idempotently by Spark Batch (ON CONFLICT DO UPDATE)
CREATE TABLE IF NOT EXISTS raw_gold.stg_drivers (
    driver_id       VARCHAR(64) PRIMARY KEY,
    name            VARCHAR(160) NOT NULL,
    phone           VARCHAR(40),
    status          VARCHAR(32) NOT NULL,
    rating          DOUBLE PRECISION,
    vehicle_type    VARCHAR(100),
    city            VARCHAR(100),
    region          VARCHAR(64),
    longitude       DOUBLE PRECISION,
    latitude        DOUBLE PRECISION,
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL,
    run_date        DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_gold.stg_parts (
    part_id         VARCHAR(64) PRIMARY KEY,
    sku             VARCHAR(64) NOT NULL,
    name            VARCHAR(220) NOT NULL,
    brand           VARCHAR(120) NOT NULL,
    class_id        VARCHAR(64) NOT NULL,
    class_name      VARCHAR(120),
    unit_price      NUMERIC(12, 2) NOT NULL,
    stock_qty       INTEGER NOT NULL DEFAULT 0,
    warranty_months INTEGER,
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL,
    run_date        DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_gold.stg_service_requests (
    request_id        VARCHAR(64) PRIMARY KEY,
    customer_id       VARCHAR(64) NOT NULL,
    vehicle_make      VARCHAR(80),
    vehicle_model     VARCHAR(80),
    vehicle_year      INTEGER,
    issue_type        VARCHAR(80) NOT NULL,
    status            VARCHAR(32) NOT NULL,
    priority          VARCHAR(32) NOT NULL,
    driver_id         VARCHAR(64),
    part_count        INTEGER NOT NULL DEFAULT 0,
    primary_part_id   VARCHAR(64),
    city              VARCHAR(100),
    region            VARCHAR(64),
    longitude         DOUBLE PRECISION,
    latitude          DOUBLE PRECISION,
    response_time_sec INTEGER,
    estimated_cost    NUMERIC(12, 2),
    created_at        TIMESTAMPTZ NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL,
    run_date          DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_gold.stg_search_events (
    event_id       VARCHAR(64) PRIMARY KEY,
    session_id     VARCHAR(64) NOT NULL,
    query_text     VARCHAR(255) NOT NULL,
    brand_filter   VARCHAR(100),
    part_id        VARCHAR(64),
    class_id       VARCHAR(64),
    result_count   INTEGER NOT NULL DEFAULT 0,
    latency_ms     DOUBLE PRECISION NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ NOT NULL,
    run_date       DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_gold.daily_kpi_summary (
    kpi_date              DATE PRIMARY KEY,
    total_requests        INTEGER NOT NULL DEFAULT 0,
    completed_requests    INTEGER NOT NULL DEFAULT 0,
    avg_response_time_sec DOUBLE PRECISION,
    total_searches        INTEGER NOT NULL DEFAULT 0,
    part_click_rate       DOUBLE PRECISION,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_stg_requests_run_date ON raw_gold.stg_service_requests (run_date);
CREATE INDEX IF NOT EXISTS ix_stg_requests_created_at ON raw_gold.stg_service_requests (created_at);
CREATE INDEX IF NOT EXISTS ix_stg_searches_run_date ON raw_gold.stg_search_events (run_date);
CREATE INDEX IF NOT EXISTS ix_stg_searches_part_id ON raw_gold.stg_search_events (part_id);

-- Separate Airflow metadata database inside the same local Postgres instance to save RAM
SELECT 'CREATE DATABASE airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
