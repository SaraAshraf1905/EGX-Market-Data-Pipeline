# Airflow Runbook (Docker, Windows)

DAG: `daily_egx_ingest_and_metrics`
`check_services -> extract_api_prices -> consume_to_mongo -> spark_clean -> merge_to_gold -> run_dbt_models -> test_dbt_models -> export_metrics_csv -> prepare_dashboard_data`

## Start
1. `copy .env.example .env` and fill in passwords. In `.env`, `DBT_SQL_USER/PASSWORD` and `SQL_USER/PASSWORD` must be real SQL logins.
2. `copy dbt-transformations\profiles.yml.example dbt-transformations\profiles.yml` (git-ignored).
3. Start Kafka: `cd kafka-live-ingestion` then `docker compose up -d`. Then `docker network ls` and put the network name in `.env` as `KAFKA_NETWORK`.
4. From the repo root: `docker compose up -d --build`.
5. Open http://localhost:8080 (admin / admin), open the DAG, press Trigger.

## One-time SQL Server login for the loader
```sql
USE master;
CREATE LOGIN egx_loader WITH PASSWORD = 'change_me', CHECK_POLICY = OFF;
GO
USE EGX_Warehouse;
CREATE USER egx_loader FOR LOGIN egx_loader;
ALTER ROLE db_datareader ADD MEMBER egx_loader;
ALTER ROLE db_datawriter ADD MEMBER egx_loader;
GO
```

## Troubleshooting
| Symptom | Fix |
|---|---|
| `check_services`: Kafka not reachable | Kafka compose is not running, or `KAFKA_NETWORK` is wrong |
| `check_services`: MongoDB not reachable | MongoDB must accept connections from Docker: set `bindIp: 127.0.0.1,0.0.0.0` in `mongod.cfg` and restart the service |
| `check_services`: SQL Server not reachable | Enable TCP/IP on port 1433 in SQL Server Configuration Manager |
| `spark_clean`: nothing to do | No unprocessed Mongo documents (the producer found no new data); not an error |
| `merge_to_gold`: Login failed | Wrong `SQL_USER` / `SQL_PASSWORD` in `.env` |
| `run_dbt_models`: profiles.yml not found | Step 2 above was skipped |
| `prepare_dashboard_data` fails: file not found | `export_metrics_csv` did not run; check its log |
| `test_dbt_models` fails | Data issue found by a dbt test (e.g. daily move over 100%); read the task log |
