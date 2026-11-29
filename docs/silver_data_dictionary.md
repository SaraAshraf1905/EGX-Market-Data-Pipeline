# Silver Data Dictionary

Cleaned, typed data. Written by `src/transformation/transform.py` as Parquet (partitioned by `Full_Date`) at
`data/silver/fact_daily_price`, then read by `src/incremental_load/load_merged.py`.
Historical files are cleaned in the Spark notebook and loaded into the `stg` schema in SQL Server
(`stg.stock_prices`, `stg.egx30_daily`, `stg.indices_xls`, `stg.symbols`, `stg.holidays`, `stg.dividends_snapshot`).

## Parquet `fact_daily_price` (live + API data)
| Column | Type | Description |
|---|---|---|
| Symbol_Natural | string | Symbol without `.CA` (`COMI`) |
| Date_Key | int | `yyyymmdd` |
| Full_Date | date | Trading date |
| Open_Price, High_Price, Low_Price, Close_Price, Adj_Close_Price | decimal(18,4) | Prices; adj close falls back to close if missing or 0 |
| Volume | bigint | 0 if missing |
| Trade_Value | decimal(22,3) | Close_Price x Volume |
| Dividend_Amount, Capital_Gains | decimal(18,6) | 0 if missing |
| Stock_Split_Ratio | decimal(12,6) | 0 if missing |
| Is_Traded | boolean | Volume > 0 |
| DQ_Flags | string | `OK` or `;`-separated problem codes |
| Fetched_At | timestamp | When Yahoo was queried |
| Source_Name | string | Matches the key of `SOURCE_CONFIG` in load_merged.py |
| Source_File | string | Origin label |
| Mongo_Document_Id | string | Bronze `_id`, for lineage |
| Run_Id | string | Airflow / run label |
| Loaded_At | timestamp | Time of transformation |

Rules: one row per `(Symbol_Natural, Date_Key)` (duplicates dropped); raw values never change in bronze, all fixes happen here.
Note: these Parquet column names are `Pascal_Case` for historical reasons. The SQL Server gold tables use `snake_case`.
