# Gold Data Dictionary (SQL Server `EGX_Warehouse`)

Star schema. Source of truth: `sql/ddl/create_schema_and_tables.sql`. All loads use MERGE, so they can be re-run safely.

## ops.pipeline_runs
One row per load run (audit trail).
| Column | Type | Description |
|---|---|---|
| run_id | BIGINT IDENTITY, PK | Run number, referenced by the facts |
| step_name | NVARCHAR(100) | Which step ran |
| status | NVARCHAR(20) | running / success / failed |
| rows_read, rows_written | BIGINT | Row counts |
| message | NVARCHAR(500) | Result or error text |
| started_at, finished_at | DATETIME2(0) | Run times |

## gold.dim_exchange
| Column | Type | Description |
|---|---|---|
| exchange_key | INT IDENTITY, PK | Surrogate key |
| exchange_code | NVARCHAR(10), unique | e.g. EGX |
| exchange_name | NVARCHAR(100) | Egyptian Exchange |
| country_code | CHAR(2) | EG |
| currency_code | CHAR(3) | EGP |
| timezone | NVARCHAR(40) | Africa/Cairo |
| weekend_days | NVARCHAR(20) | Friday,Saturday |
| yahoo_suffix | NVARCHAR(10) | .CA |

## gold.dim_source
| Column | Type | Description |
|---|---|---|
| source_key | INT IDENTITY, PK | Surrogate key |
| source_code | NVARCHAR(30), unique | Short code of the source |
| source_name | NVARCHAR(100) | Readable name |
| source_type | NVARCHAR(20) | e.g. API / Live Batch, historical file |
| provider | NVARCHAR(60) | e.g. Yahoo Finance |
| landing_path | NVARCHAR(200) | Where the raw data lands |
| licence_note | NVARCHAR(300) | Usage terms |
| is_active | BIT | 1 = in use |

## gold.dim_date
One row per calendar day. `date_key` is the integer `yyyymmdd`.
| Column | Type | Description |
|---|---|---|
| date_key | INT, PK | 20261118 |
| full_date | DATE, unique | Calendar date |
| year, quarter, month | SMALLINT / TINYINT | Date parts |
| month_name, year_month, day_name | text | Labels, `year_month` like 2026-11 |
| week_of_year, day_of_month, day_of_week | TINYINT | Date parts |
| is_weekend | BIT | 1 = Friday or Saturday (EGX weekend) |
| is_month_end | BIT | 1 = last day of month |
| is_market_holiday | BIT | 1 = EGX holiday |
| is_egx_trading_day | BIT | 1 = EGX is open |

## gold.dim_symbol
One row per traded instrument. Symbols have no Yahoo suffix (`COMI`, not `COMI.CA`).
| Column | Type | Description |
|---|---|---|
| symbol_key | INT IDENTITY, PK | Surrogate key |
| symbol | NVARCHAR(20), unique | Natural symbol |
| yahoo_ticker | NVARCHAR(20) | Ticker used on Yahoo, can be NULL (e.g. the index) |
| isin | CHAR(12) | International security id |
| company_name | NVARCHAR(150) | Company name, can be NULL |
| asset_class | NVARCHAR(20) | `Equities` or `Indices` |
| instrument_type, share_class | NVARCHAR(20) | e.g. stock / common |
| currency_code | CHAR(3) | Trading currency |
| is_primary_listing | BIT | 1 = primary listing |
| exchange_key | INT, FK | -> dim_exchange |
| logo_id, metadata_provider | NVARCHAR | Metadata source details |
| found_by_isin, has_metadata, has_price_data | BIT | Data-availability flags |
| updated_at | DATETIME2(0) | Last update |

## gold.fact_daily_price
Grain: one row per symbol, per day, per source. Primary key `(symbol_key, date_key, source_key)`.
| Column | Type | Description |
|---|---|---|
| symbol_key, date_key, source_key | INT, FK | -> dim_symbol, dim_date, dim_source |
| open_price, high_price, low_price | DECIMAL(18,4) | Day prices |
| close_price | DECIMAL(18,4) | Closing price (not null) |
| adj_close_price | DECIMAL(18,4) | Close adjusted for splits and dividends; used by all metrics |
| volume | BIGINT | Shares traded |
| trade_value | DECIMAL(22,3) | close_price x volume |
| dividend_amount, stock_split_ratio, capital_gains | DECIMAL | Corporate actions, 0 when none |
| is_traded | BIT | 1 = traded that day (volume > 0) |
| dq_flags | NVARCHAR(200) | `OK` or list of data-quality problems, e.g. `HIGH_LT_LOW` |
| fetched_at_utc | DATETIME2(0) | When the source row was fetched |
| source_file | NVARCHAR(200) | Origin file or snapshot |
| mongo_doc_id | NVARCHAR(100) | Bronze document id, for lineage (Mongo ObjectId or Kafka `symbol\|interval\|bar_time_utc`) |
| run_id | BIGINT, FK | -> ops.pipeline_runs |
| loaded_at | DATETIME2(0) | When loaded into gold |

Data-quality flags set by `transform.py`: `NULL_OPEN`, `NULL_HIGH`, `NULL_LOW`, `NULL_CLOSE`, `NEG_PRICE`, `HIGH_LT_LOW`, `CLOSE_OUT_OF_RANGE`, `NEG_VOLUME`.

## gold.fact_dividend_snapshot
Grain: one row per symbol per snapshot date.
| Column | Type | Description |
|---|---|---|
| symbol_key, source_key | INT, FK | Links |
| snapshot_date | DATE | Date of the snapshot |
| dividend_type | NVARCHAR(20) | Type of dividend |
| amount_recent, ex_date_recent | DECIMAL / DATE | Latest paid dividend |
| amount_upcoming, ex_date_upcoming | DECIMAL / DATE | Next announced dividend |
| yield_pct | DECIMAL(9,4) | Dividend yield |
| run_id | BIGINT, FK | -> ops.pipeline_runs |
