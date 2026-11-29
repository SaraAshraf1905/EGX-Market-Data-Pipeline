## Summary & run instructions
<!-- 3 bullets: what this PR builds and the commands needed to run/test it -->
-
-
-

**Related issue:** Closes #<!-- issue number, if any -->

## Checklist
- [ ] **Branch name** follows `feature/<description>`, `bugfix/<description>` or `docs/<description>`
- [ ] **Naming conventions** (`docs/naming_conventions.md`): `snake_case` for SQL/data objects and files, verb-first Airflow task ids
- [ ] **No secrets**: no passwords, tokens or `.env` / `profiles.yml` files committed
- [ ] **Tests**: `python -m pytest` passes (and `dbt test` if dbt models changed)
- [ ] **Docs** updated (README / data dictionary) if tables or columns changed

## Data engineering guardrails (if applicable)
- [ ] Prices use `DECIMAL`, never `FLOAT`
- [ ] Trading date comes from the market-timezone `bar_time`, not the UTC date
- [ ] Loads are idempotent (MERGE on `symbol_key, date_key, source_key`)
- [ ] Live and batch data use the same `source_key`
