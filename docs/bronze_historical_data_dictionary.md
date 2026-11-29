# Bronze Data Dictionary: historical files

Raw files in `data/bronze/` (not committed to Git). Cleaned in the Spark notebook, then loaded into the `stg` schema.

| File | Content | Columns |
|---|---|---|
| Yahoo price CSVs (one per symbol) | Daily prices, 2000s to Oct 2026 | date column named `timestamp`, then open, high, low, close, adj close, volume, dividends, stock splits |
| `EGX30_daily.csv` | EGX30 index, daily | `time` (epoch seconds), `datetime_utc`, `open`, `high`, `low`, `close`, `volume` |
| `symbols_metadata.csv` | One row per listed company | `symbol, description, isin, type, typespecs, currency, is_primary, exchange, country, logoid, found_by_isin, provider` |
| `dividends_summary.csv` | Latest and upcoming dividend per symbol | `symbol, dividendType, amountRecent, exDateRecent, amountUpcoming, exDateUpcoming, yield` |
| `egx_holidays_clean.csv` | EGX market holidays | `holiday_date` |
| Index `.xls` files (EGX30, EGX30 Capped, EGX50 EWI, EGX70, EGX100, NILE) | Index history 2008 to 2019 | date, open, high, low, close, volume, value (as in the Excel sheet) |

Notes
- Yahoo date column is `timestamp`; the EGX30 file uses `time`. Do not assume one name.
- The Yahoo price files were last downloaded in Oct 2026. The gap after that is filled by the live and incremental load.
- Column lists of the Yahoo price files and the `.xls` sheets are summarised here; check a file's header before relying on a column.
