# Architecture diagrams

| File | Shows |
|---|---|
| `../architecture.jpeg` | End-to-end pipeline |
| `1_conceptual_schema.png` | Business entities |
| `2_logical_schema.png` | Logical model (dimensions and facts) |
| `3_physical_schema.png` | SQL Server tables and types |
| `4_full_erd.png` | Full entity-relationship diagram |
| `all_schemas_and_erd.pdf` | All of the above in one PDF |

Differences between the diagrams and the deployed database:
- `fact_fx_rate` and `dim_currency_pair` are **planned**; they are not created yet (gold and USD/EGP are not loaded).
- `gold.fact_daily_price.mongo_doc_id` is shown as `CHAR(24)`. In the database it is `NVARCHAR(100)`, because live
  Kafka candles use ids like `COMI.CA|1d|2026-11-17T22:00:00Z`. `sql/ddl/create_schema_and_tables.sql` is the source of truth.
