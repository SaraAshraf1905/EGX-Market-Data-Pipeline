# EGX Market Data Platform — Microsoft Fabric

Cloud-native **Microsoft Fabric** implementation of the EGX Market Data Pipeline, migrating the local Docker/Airflow/SQL Server architecture onto **OneLake**, **Lakehouse**, **Eventstream**, **Data Warehouse**, **Data Factory Pipeline**, and **Power BI (DirectLake)**.

---

## Architecture Mapping (Local Stack → Microsoft Fabric)

| Layer | Local Stack | Microsoft Fabric (`EGX Market Data Platform`) |
|---|---|---|
| **Ingestion (Live)** | Python + Kafka (KRaft) + MongoDB | `NB_EGX_Live_Producer` (`ENV_EGX_Producer` + Azure Key Vault) → `ES_EGX_Live_Data` (Eventstream) |
| **Bronze** | MongoDB + raw files | `EGX_Lakehouse` (`Files/bronze_data/*.csv`, `dbo.bronze_live_stock_prices_raw`) |
| **Silver** | PySpark → Parquet | `nb_bronze_to_silver_Historical`, `NB_EGX_Live_Bronze_to_Silver` → `dbo.silver_stock_prices` (Delta) |
| **Gold** | SQL Server (`EGX_Warehouse`) | `EGX_Warehouse` (`dim.*`, `fact.*`, `ops.pipeline_runs`, `dbo.stg_recent_gold`) |
| **Metrics & Tests** | `dbt-sqlserver` (`metric_*`) | `EGX_Warehouse` (`analytics.metric_*` views) + `DQ Test.sql` |
| **Orchestration** | Apache Airflow DAG (9 tasks) | Data Pipeline `PL_EGX` (8 activities) |
| **Reporting** | CSV exports → Power BI Desktop | `SM_EGX_Analytics` (DirectLake + DAX measures) → `EGX_Analytics_Report` |

---

## Pipeline `PL_EGX` (8 Activities)

`Producer` → `Wait1 (1m)` → `Silver` → `Gold` → `Merge` → `Market_Day` → `DQ Tests` → `Semantic model refresh`

1. **`Producer` (`NB_EGX_Live_Producer.ipynb`):** Fetches latest daily (`1d`) bars via `yfinance` for 38 symbols (35 `.CA` equities + `GC=F`, `SI=F`, `EGP=X`), retrieves the Eventstream connection string from Azure Key Vault (`egx-kv-malak`), and publishes idempotent Kafka messages to `ES_EGX_Live_Data`.
2. **`Wait1`:** Waits 1 minute for Eventstream to flush messages into `dbo.bronze_live_stock_prices_raw`.
3. **`Silver` (`NB_EGX_Live_Bronze_to_Silver.ipynb`):** Strips `.CA`, casts types, applies 8 `dq_flags` rules, deduplicates on `(symbol, full_date)`, and runs an idempotent `DeltaTable.merge` over a 7-day window.
4. **`Gold` (`NB_EGX_Live_Gold.ipynb`):** Joins `dim.dim_symbol`, attaches latest `fetched_at_utc`, stages into `dbo.stg_recent_gold`, and logs actual row counts in `ops.pipeline_runs`.
5. **`Merge` (`incremental_load/Merge.sql`):** Inserts new dates into `dim.dim_date`, runs idempotent T-SQL `MERGE` into `fact.fact_daily_price`, updates `has_price_data` in `dim.dim_symbol`, and truncates `dbo.stg_recent_gold`.
6. **`Market_Day` (`NB_EGX_Market_Day.ipynb`):** Classifies actual EGX trading days into `dim.dim_market_day` using active-stock coverage and anomaly detection.
7. **`DQ Tests` (`dq/DQ Test.sql`):** Fails fast with `THROW` if duplicate `(symbol_key, date_key, source_key)` keys exist or if any positive drawdown (`> 0.0001`) is detected.
8. **`Semantic model refresh`:** Refreshes `SM_EGX_Analytics` for `EGX_Analytics_Report`.

---

## Folder Structure

```text
fabric/
├── notebooks/
│   ├── NB_EGX_Live_Producer.ipynb             # yfinance -> Key Vault -> Eventstream
│   ├── nb_bronze_to_silver_Historical.ipynb   # Historical CSVs -> Silver Delta tables
│   ├── NB_EGX_Live_Bronze_to_Silver.ipynb     # Bronze -> Silver cleaning, dq_flags & MERGE
│   ├── NB_EGX_Live_Gold.ipynb                 # Silver -> Warehouse staging & ops.pipeline_runs
│   └── NB_EGX_Market_Day.ipynb                # Empirical EGX trading-day classification
├── warehouse/
│   ├── DDL.sql                                # Warehouse schemas & Star Schema tables
│   └── load_gold_data.sql                     # Initial historical load into Gold Warehouse
├── incremental_load/
│   └── Merge.sql                              # Incremental Gold MERGE + dim_date + cleanup
├── dq/
│   └── DQ Test.sql                            # Automated data-quality gates
├── docs/
│   └── images/                                # Fabric workspace, pipeline, model & report screenshots
├── fabric_runbook.md                          # Operational runbook, schedule & capacity notes
└── README.md
```

---

## Operations & Schedule
See [fabric_runbook.md](fabric_runbook.md) for prerequisites, daily `3:30 PM` Cairo scheduling, and Trial / `F2` capacity management.
