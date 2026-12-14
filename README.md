# EGX Market Data Pipeline

An automated data pipeline and dashboard that answers one question for Egyptian savers:
**did savings in EGX stocks keep their value compared with other assets?**

The pipeline collects daily prices of Egyptian Exchange (EGX) stocks and the EGX30 index from Yahoo Finance and
historical files, cleans them, stores them in a SQL Server star schema, computes financial metrics with dbt, and feeds a
Power BI dashboard. Apache Airflow runs the whole chain from one trigger.

![Architecture](docs/images/architecture.jpeg)

## 📦 Deliverables

| Deliverable | Contents | Link |
|---|---|---|
| **Project Documentation** | Project planning, stakeholder analysis, database design, UI/UX design, architecture, Fabric implementation | [Documentation (PDF)] docs/ |
| **Source Code** | Kafka ingestion, PySpark, SQL Server warehouse, dbt, Airflow, Fabric notebooks | This repository |
| **Presentation** | Presentation slides (PDF) and video demonstration of the running platform | [Presentation & Demo](PRESENTATION_FOLDER_LINK) |

A copy of the documentation is also available in [`docs/EGX_Market_Data_Pipeline_Documentation_v1.4.pdf`](docs/EGX_Market_Data_Pipeline_Documentation_v1.4.pdf).

**Where to find each required item in the documentation**

| Required item | Section |
|---|---|
| Project Planning | 19 |
| Stakeholder Analysis | 20 |
| Database Design | 8 and 18.8 |
| UI/UX Design | 21 (built pages in 12.5 and 18.10) |

## Highlights
- **Two ingestion lanes, one dataset:** historical files and live Yahoo candles meet in one star schema.
- **Streaming ingestion:** Python producer → Kafka (KRaft) → idempotent MongoDB writer with a dead-letter collection.
- **Medallion layers:** bronze (raw, MongoDB and files) → silver (PySpark, typed and quality-flagged) → gold (SQL Server star schema).
- **Safe re-runs:** loads use `MERGE` on `(symbol_key, date_key, source_key)`, so running the pipeline twice never duplicates data.
- **Metrics as code:** dbt models for daily return, rebased price, volatility, drawdown and monthly return, with data tests.
- **One-click orchestration:** an Airflow DAG with 9 tasks, running in Docker.

## Architecture
| Layer | Technology | Content |
|---|---|---|
| Ingestion | Python, yfinance, Kafka (KRaft, topic `prod.yahoo.egx_prices.v1`) | Daily candles per symbol, key = symbol |
| Bronze | MongoDB, raw files | `api_raw_responses`, `live_prices`, `live_prices_dead_letter`; historical CSV/XLS |
| Silver | PySpark | Cleaned, typed Parquet; data-quality flags (`dq_flags`) |
| Gold | SQL Server `EGX_Warehouse` | `dim_date`, `dim_symbol`, `dim_exchange`, `dim_source`, `fact_daily_price`, `fact_dividend_snapshot` |
| Metrics | dbt (`dbt-sqlserver`) | Schema `metrics`: `metric_*` models |
| Orchestration | Apache Airflow 2.10 (Docker) | DAG `daily_egx_ingest_and_metrics` |
| Reporting | Power BI | Reads the prepared dashboard CSVs |

### DAG `daily_egx_ingest_and_metrics`
`check_services → extract_api_prices → consume_to_mongo → spark_clean → merge_to_gold → run_dbt_models → test_dbt_models → export_metrics_csv → prepare_dashboard_data`

| # | Task | What it does |
|---|---|---|
| 1 | `check_services` | Checks that Kafka, MongoDB and SQL Server are reachable |
| 2 | `extract_api_prices` | Producer publishes the latest daily candles to Kafka |
| 3 | `consume_to_mongo` | Consumer stores them in MongoDB (idempotent upsert) |
| 4 | `spark_clean` | PySpark cleans Mongo data into silver Parquet |
| 5 | `merge_to_gold` | MERGE into the gold star schema, logged in `ops.pipeline_runs` |
| 6 | `run_dbt_models` | Builds the metric views |
| 7 | `test_dbt_models` | Runs the dbt data tests |
| 8 | `export_metrics_csv` | Writes the metric tables as CSV files into `exports/` |
| 9 | `prepare_dashboard_data` | Builds the 6 dashboard files in `exports/dashboard/` that Power BI reads |

## Data model
Star schema with one fact table at the grain *one row per symbol, per trading day, per source*.
See [`docs/gold_data_dictionary.md`](docs/gold_data_dictionary.md) and the diagrams in
[`docs/architecture_diagrams/`](docs/architecture_diagrams/).

## Metrics
| Metric | Meaning |
|---|---|
| `metric_daily_return` | Day-to-day % change of the adjusted close |
| `metric_rebased_100` / `metric_compare_rebased` | Prices rebased to 100 (own start date / one common start date) |
| `metric_volatility_30d` | Annualised standard deviation of daily returns |
| `metric_drawdown` | Distance below the running peak |
| `metric_monthly_return` | Month-end to month-end return |

Full list: [`docs/metrics_data_dictionary.md`](docs/metrics_data_dictionary.md).

## Dashboard
The Power BI report reads the dashboard files that Airflow writes into `exports/dashboard/`. Five pages: market overview, stock explorer, compare stocks, risk and return, data and definitions (design previews in `powerbi/previews/`).
Setup and refresh steps: [`powerbi/README.md`](powerbi/README.md).

<!-- After adding your screenshots to docs/images/, uncomment these lines:
![Dashboard overview](docs/images/dashboard_overview.png)
![Airflow DAG](docs/images/airflow_dag_success.png)
-->

## Quick start (Docker + Windows)
Requirements: Docker Desktop (4 GB+ memory), SQL Server with TCP/IP on port 1433, MongoDB, Python 3.11+.

1. **Database:** run `sql/ddl/create_schema_and_tables.sql` in SSMS, then load the historical data (see `notebooks/` and `sql/elt/`).
2. **Logins:** create the SQL logins in [`docs/airflow_runbook.md`](docs/airflow_runbook.md).
3. **Config:** `copy .env.example .env` and fill in the passwords. `copy dbt-transformations\profiles.yml.example dbt-transformations\profiles.yml`.
4. **Kafka:** `cd kafka-live-ingestion` then `docker compose up -d`.
5. **Airflow:** from the repo root, `docker compose up -d --build`, then open http://localhost:8080 (`admin` / `admin`) and trigger `daily_egx_ingest_and_metrics`.
6. **Power BI:** open the report and press **Refresh** after the DAG finishes.

Running each step by hand and troubleshooting: [`docs/airflow_runbook.md`](docs/airflow_runbook.md) and [`kafka-live-ingestion/README.md`](kafka-live-ingestion/README.md).

## Repository structure
```
.
├── dags/                     Airflow DAG and task modules
├── src/
│   ├── ingestion/            batch API extractor, Mongo helpers
│   ├── transformation/       transform.py (Spark: bronze -> silver)
│   ├── incremental_load/     load_merged.py (silver -> gold MERGE)
│   └── export/               export_metrics_csv.py, prepare_dashboard_data.py (files for Power BI)
├── kafka-live-ingestion/     Kafka broker, producer, consumer, docs
├── dbt-transformations/      dbt project (models, tests, macros)
├── sql/                      DDL and ELT scripts
├── notebooks/                historical data cleaning (Spark, Colab)
├── powerbi/                  dashboard guide
├── docs/                     data dictionaries, diagrams, runbooks, conventions
├── tests/                    pytest unit tests
├── Dockerfile.gold, docker-compose.yml, requirements*.txt
└── .github/                  PR and issue templates, CODEOWNERS
```

## Testing
```
pip install -r requirements-dev.txt
python -m pytest
```
dbt data tests run inside the DAG (`test_dbt_models`) or with `dbt test` in `dbt-transformations/`.

## Engineering conventions
[`docs/naming_conventions.md`](docs/naming_conventions.md) · [`contributing.md`](contributing.md)

## Known limitations
- Gold, silver and USD/EGP are planned but not yet loaded: only `.CA` stocks and the EGX30 index flow through the pipeline.
- Yahoo provides only daily candles for EGX stocks, and the latest day can lag by about a day.
- The metric view `metric_savings_protection` (gold in EGP) stays off until gold and FX data are loaded.
- The EGX30 index comes only from historical files; the live feed covers stocks, so its line ends earlier than the stocks.

## Team
| Name | Role |
|---|---|
| Sara Ashraf | **lead** - Data Ingestion & Pipeline Engineer|
| Malak Tamer | Data Warehouse & Gold Layer Engineer |
| Saif Ramadan | Data Warehouse & Cloud Engineer |
| Malak Ahmed |  Incremental Loading & Cloud Integration Engineer |
| Salma Sherif | Data Modeling & Business Intelligence Engineer |
| Ziad Ragab | Historical Data Engineer & Spark Developer |





## License
MIT. See [`LICENSE`](LICENSE).
