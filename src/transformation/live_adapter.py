"""Convert a live candle (Kafka -> MongoDB) into the document shape of api_raw_responses.

Kept in its own file (no Spark, no MongoDB) so it can be unit tested anywhere.
"""
from datetime import datetime

# Must equal the key in SOURCE_CONFIG of incremental_load/load_merged.py,
# so live data gets the SAME source_key as the API batch data.
LIVE_SOURCE_NAME = "yahoo_finance_live_batch"


def kafka_to_legacy(candle):
    """One Kafka/Mongo candle -> one api_raw_responses-style document."""
    # Trading date = first 10 chars of bar_time (market-timezone date), NOT the UTC date.
    trade_date = str(candle.get("bar_time") or candle["bar_time_utc"])[:10]
    fetched = datetime.fromisoformat(str(candle["fetched_at_utc"]).replace("Z", "+00:00"))
    return {
        "_id": candle["_id"],
        "source": LIVE_SOURCE_NAME,
        "symbol": candle["symbol"],
        "ingested_at": fetched,
        "airflow_run_id": "kafka_live",
        "raw_payload": [{
            "Date": trade_date,
            "Open": candle.get("open"),
            "High": candle.get("high"),
            "Low": candle.get("low"),
            "Close": candle.get("close"),
            "Volume": candle.get("volume"),
        }],
    }
