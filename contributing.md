# Contributing

## First-time setup
1. Clone: `git clone https://github.com/SaraAshraf1905/EGX-Market-Data-Pipeline`
2. Create a virtual environment and install everything:
   ```
   python -m venv .venv
   .venv\Scripts\Activate.ps1
   pip install -r requirements-dev.txt
   ```
3. `copy .env.example .env` and fill in the passwords. Never commit `.env`.
4. (Optional) `pre-commit install` to run formatting and secret checks on every commit.

## Running only what you need
| Work on | Command |
|---|---|
| Kafka and live ingestion | `cd kafka-live-ingestion` then `docker compose up -d` (guide in that folder) |
| Spark cleaning | `python src/transformation/transform.py` |
| Gold load | `python src/incremental_load/load_merged.py` |
| dbt metrics | `cd dbt-transformations`, then `dbt run` and `dbt test` |
| Everything with Airflow | `docker compose up -d --build`, then http://localhost:8080 |
| Unit tests | `python -m pytest` |

## Git workflow
1. Update `main`: `git checkout main` and `git pull`.
2. Create a branch: `feature/<short-description>`, `bugfix/<short-description>` or `docs/<short-description>`.
3. Make small commits with imperative messages ("Add dbt metric", not "Added").
4. Before pushing: `python -m pytest` passes, and `git status` shows no `.env`, `profiles.yml`, `.venv`, `data/` or `exports/` files.
5. Push the branch and open a pull request using the template. Merge after review.

## Rules
- Follow [`docs/naming_conventions.md`](docs/naming_conventions.md).
- Raw (bronze) data is never modified; cleaning happens in silver.
- Prices are `DECIMAL`, never `FLOAT`.
- Loads must be idempotent (`MERGE` on `symbol_key, date_key, source_key`).
- Update the data dictionary in `docs/` when a table or column changes.
