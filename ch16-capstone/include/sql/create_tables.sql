-- StockPulse Database Schema
-- Three schemas: raw (ingested), analytics (transformed), quality (checks)

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS quality;

CREATE TABLE IF NOT EXISTS raw.daily_prices (
    id              SERIAL PRIMARY KEY,
    symbol          VARCHAR(10) NOT NULL,
    trade_date      DATE NOT NULL,
    open_price      NUMERIC(12, 4),
    high_price      NUMERIC(12, 4),
    low_price       NUMERIC(12, 4),
    close_price     NUMERIC(12, 4),
    volume          BIGINT,
    ingested_at     TIMESTAMP DEFAULT NOW(),
    UNIQUE(symbol, trade_date)  -- CRITICAL for idempotent upserts
);

CREATE TABLE IF NOT EXISTS analytics.daily_metrics (
    id              SERIAL PRIMARY KEY,
    symbol          VARCHAR(10) NOT NULL,
    trade_date      DATE NOT NULL,
    close_price     NUMERIC(12, 4),
    daily_return    NUMERIC(10, 6),
    ma_7            NUMERIC(12, 4),
    ma_30           NUMERIC(12, 4),
    volatility_30   NUMERIC(10, 6),
    volume          BIGINT,
    avg_volume_30   NUMERIC(15, 2),
    volume_ratio    NUMERIC(10, 4),
    updated_at      TIMESTAMP DEFAULT NOW(),
    UNIQUE(symbol, trade_date)
);

CREATE TABLE IF NOT EXISTS quality.check_results (
    id              SERIAL PRIMARY KEY,
    check_name      VARCHAR(100) NOT NULL,
    check_date      DATE NOT NULL,
    status          VARCHAR(10) NOT NULL,  -- PASS / FAIL / WARN
    details         TEXT,
    checked_at      TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_daily_prices_symbol_date
    ON raw.daily_prices(symbol, trade_date DESC);
CREATE INDEX IF NOT EXISTS idx_daily_metrics_symbol_date
    ON analytics.daily_metrics(symbol, trade_date DESC);
CREATE INDEX IF NOT EXISTS idx_check_results_date
    ON quality.check_results(check_date DESC);
