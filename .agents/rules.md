# EGX Market Data Pipeline: Project Context

## Goal
Protect Egyptian savings: compare EGX stocks and the EGX30 index with gold, silver and USD/EGP (gold and FX not loaded yet).
Team of 6, graduation project.

## Stack
Python (yfinance) -> Kafka (KRaft, topic `prod.yahoo.egx_prices.v1`) -> MongoDB (bronze) -> PySpark (silver)
-> SQL Server `EGX_Warehouse` (gold star schema) -> dbt (metrics) -> Power BI. Airflow orchestration is planned, not built.

## Layers
- Bronze: Mongo `egx_raw_db.api_raw_responses`, `market_raw.live_prices`; raw files in `data/bronze/`
- Silver: Parquet `data/silver/fact_daily_price`; `stg` schema for historical files
- Gold: `gold.dim_*`, `gold.fact_daily_price`, `ops.pipeline_runs`
- Metrics: dbt models in schema `metrics`

## Rules
1. Follow `docs/naming_conventions.md` (snake_case, `dim_`/`fact_`/`stg_`/`metric_` prefixes).
2. Raw layers are never modified; all cleaning happens in silver.
3. Prices are DECIMAL, never float.
4. Trading date = first 10 characters of `bar_time` (market timezone), not the UTC date.
5. Loads are idempotent: MERGE on `(symbol_key, date_key, source_key)`; live and batch share one `source_key`.
6. Never commit `.env`, `profiles.yml`, `.venv`, `data/` or `exports/`.
7. Gold, silver and USD/EGP are not in `dim_symbol`; do not load them without adding the dimension rows first.

## Data facts
- Yahoo has only daily candles for EGX stocks, and the latest day lags about one day.
- EGX trades Sunday to Thursday, 10:00 to 14:30 Cairo time.
- The index symbol in `dim_symbol` is `EGX30` (asset_class `Indices`).
