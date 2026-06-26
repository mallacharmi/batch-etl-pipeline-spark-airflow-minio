-- init.sql
-- Runs automatically on first Postgres container startup
-- (mounted into /docker-entrypoint-initdb.d/).

CREATE TABLE IF NOT EXISTS daily_business_metrics (
    id            SERIAL PRIMARY KEY,
    event_date    DATE NOT NULL,
    event_type    VARCHAR(50) NOT NULL,
    total_events  BIGINT NOT NULL DEFAULT 0,
    total_revenue NUMERIC(14, 2) NOT NULL DEFAULT 0,
    avg_price     NUMERIC(10, 2),
    created_at    TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_daily_business_metrics_date_type UNIQUE (event_date, event_type)
);

CREATE INDEX IF NOT EXISTS idx_daily_business_metrics_event_date
    ON daily_business_metrics (event_date);
