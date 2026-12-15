IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'dim') EXEC('CREATE SCHEMA dim');
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'fact') EXEC('CREATE SCHEMA fact');
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'ops') EXEC('CREATE SCHEMA ops');
GO

-- ==========================================================
-- 1. DIMENSIONS (Exact match to Physical Schema)
-- ==========================================================
CREATE TABLE dim.dim_date (
    date_key INT NOT NULL,
    full_date DATE NOT NULL,
    [year] SMALLINT NOT NULL,
    [quarter] SMALLINT NOT NULL,
    [month] SMALLINT NOT NULL,
    month_name VARCHAR(15) NOT NULL,
    year_month CHAR(7) NOT NULL,
    week_of_year SMALLINT NOT NULL,
    day_of_month SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL,
    day_name VARCHAR(15) NOT NULL,
    is_weekend BIT NOT NULL,
    is_month_end BIT NOT NULL,
    is_market_holiday BIT NOT NULL,
    is_egx_trading_day BIT NOT NULL
);
GO

CREATE TABLE dim.dim_exchange (
    exchange_key INT NOT NULL,
    exchange_code VARCHAR(10) NOT NULL,
    exchange_name VARCHAR(100) NOT NULL,
    country_code CHAR(2) NOT NULL,
    currency_code CHAR(3) NOT NULL,
    timezone VARCHAR(40) NOT NULL,
    weekend_days VARCHAR(20) NOT NULL,
    yahoo_suffix VARCHAR(10) NULL
);
GO

CREATE TABLE dim.dim_source (
    source_key INT NOT NULL,
    source_code VARCHAR(30) NOT NULL,
    source_name VARCHAR(100) NOT NULL,
    source_type VARCHAR(20) NOT NULL,
    provider VARCHAR(60) NOT NULL,
    landing_path VARCHAR(200) NULL,
    licence_note VARCHAR(300) NULL,
    is_active BIT NOT NULL
);
GO

CREATE TABLE dim.dim_symbol (
    symbol_key INT NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    yahoo_ticker VARCHAR(20) NULL,
    isin CHAR(12) NULL,
    company_name VARCHAR(150) NULL,
    asset_class VARCHAR(20) NOT NULL,
    instrument_type VARCHAR(20) NULL,
    share_class VARCHAR(20) NULL,
    currency_code CHAR(3) NULL,
    is_primary_listing BIT NULL,
    exchange_key INT NOT NULL,
    logo_id VARCHAR(150) NULL,
    metadata_provider VARCHAR(20) NULL,
    found_by_isin BIT NULL,
    has_metadata BIT NOT NULL,
    has_price_data BIT NOT NULL,
    updated_at DATETIME2(0) NOT NULL
);
GO

CREATE TABLE dim.dim_currency_pair (
    pair_key INT NOT NULL,
    pair_code VARCHAR(10) NOT NULL,
    base_currency CHAR(3) NOT NULL,
    quote_currency CHAR(3) NOT NULL
);
GO

-- ==========================================================
-- 2. FACTS (Exact match to Physical Schema)
-- ==========================================================
CREATE TABLE fact.fact_daily_price (
    symbol_key INT NOT NULL,
    date_key INT NOT NULL,
    source_key INT NOT NULL,
    open_price DECIMAL(18,4) NULL,
    high_price DECIMAL(18,4) NULL,
    low_price DECIMAL(18,4) NULL,
    close_price DECIMAL(18,4) NULL,
    adj_close_price DECIMAL(18,4) NULL,
    volume BIGINT NULL,
    trade_value DECIMAL(22,3) NULL,
    dividend_amount DECIMAL(18,6) NULL,
    stock_split_ratio DECIMAL(12,6) NULL,
    capital_gains DECIMAL(18,6) NULL,
    is_traded BIT NOT NULL,
    dq_flags VARCHAR(200) NULL,
    fetched_at_utc DATETIME2(0) NULL,
    source_file VARCHAR(200) NULL,
    mongo_doc_id CHAR(24) NULL,
    run_id BIGINT NOT NULL,
    loaded_at DATETIME2(0) NOT NULL
);
GO

CREATE TABLE fact.fact_dividend_snapshot (
    symbol_key INT NOT NULL,
    snapshot_date DATE NOT NULL,
    source_key INT NOT NULL,
    dividend_type VARCHAR(20) NULL,
    amount_recent DECIMAL(18,6) NULL,
    ex_date_recent DATE NULL,
    amount_upcoming DECIMAL(18,6) NULL,
    ex_date_upcoming DATE NULL,
    yield_pct DECIMAL(9,4) NULL,
    run_id BIGINT NOT NULL
);
GO

CREATE TABLE fact.fact_fx_rate (
    date_key INT NOT NULL,
    pair_key INT NOT NULL,
    rate_type VARCHAR(10) NOT NULL,
    source_key INT NOT NULL,
    rate_value DECIMAL(18,6) NOT NULL,
    source_file VARCHAR(200) NULL,
    run_id BIGINT NOT NULL,
    loaded_at DATETIME2(0) NOT NULL
);
GO

-- ==========================================================
-- 3. OPS: PIPELINE RUN LOG (Exact match to Physical Schema)
-- ==========================================================
CREATE TABLE ops.pipeline_runs (
    run_id BIGINT NOT NULL,
    step_name VARCHAR(100) NOT NULL,
    status VARCHAR(20) NOT NULL,
    rows_read BIGINT NULL,
    rows_written BIGINT NULL,
    message VARCHAR(500) NULL,
    started_at DATETIME2(0) NOT NULL,
    finished_at DATETIME2(0) NULL
);
GO