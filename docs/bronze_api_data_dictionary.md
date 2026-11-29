# Bronze Data Dictionary: API and live data (MongoDB)

Raw data stored exactly as received. No business cleaning happens here.

## egx_raw_db.api_raw_responses (batch API, `api_extractor.py`)
One document per source + symbol + session date (unique index).
| Field | Type | Description |
|---|---|---|
| _id | ObjectId | Mongo id |
| source | string | `yahoo_finance_live_batch` |
| symbol | string | Yahoo ticker, e.g. `COMI.CA` |
| session_date | string | UTC date of the extraction |
| extraction_mode | string | `incremental` |
| airflow_run_id | string | Run label |
| ingested_at | datetime (UTC) | When stored |
| record_count | int | Number of rows in `raw_payload` |
| raw_payload | array | Rows with `Date, Open, High, Low, Close, Volume, Dividends, Stock Splits` as given by Yahoo |
| processed | bool | Set to true by `transform.py` after it is cleaned |

## market_raw.live_prices (Kafka consumer, `kafka-live-ingestion/src/consumer.py`)
One document per candle. `_id` = `symbol|interval|bar_time_utc`, so a repeated message overwrites instead of duplicating.
| Field | Type | Description |
|---|---|---|
| _id | string | e.g. `COMI.CA|1d|2026-11-17T22:00:00Z` |
| schema_version | int | Message format version (1) |
| source | string | `yahoo_egx_live` |
| symbol | string | Upper-case Yahoo ticker |
| interval | string | `1d` (EGX stocks have only daily candles on Yahoo) |
| bar_time | string | Candle start in market timezone; **the first 10 characters are the trading date** |
| bar_time_utc | string | Same instant in UTC |
| open, high, low, close | double | Prices as Yahoo sent them |
| volume | int | Shares traded |
| fetched_at_utc | string | When the producer fetched it |
| ingested_at | datetime | When the consumer stored it |
| kafka | object | topic, partition, offset |
| processed | bool | Set to true by `transform.py` |

## market_raw.live_prices_dead_letter
Messages that failed validation (kept for review, never lost).
| Field | Description |
|---|---|
| error | Why the message was rejected |
| kafka | topic, partition, offset |
| ingested_at | When it was stored |
| raw payload | The original message text |
