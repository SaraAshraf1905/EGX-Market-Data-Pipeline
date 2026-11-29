from datetime import timezone

from live_adapter import LIVE_SOURCE_NAME, kafka_to_legacy

CANDLE = {
    "_id": "COMI.CA|1d|2026-11-17T22:00:00Z",
    "symbol": "COMI.CA",
    "bar_time": "2026-11-18T00:00:00+02:00",
    "bar_time_utc": "2026-11-17T22:00:00Z",
    "open": 95.1, "high": 95.4, "low": 94.9, "close": 95.3, "volume": 120450,
    "fetched_at_utc": "2026-11-18T08:00:00Z",
}


def test_trading_date_comes_from_market_time_not_utc():
    doc = kafka_to_legacy(CANDLE)
    # UTC date would be 2026-11-17, but the EGX trading day is 2026-11-18
    assert doc["raw_payload"][0]["Date"] == "2026-11-18"


def test_same_source_name_as_api_batch():
    assert kafka_to_legacy(CANDLE)["source"] == LIVE_SOURCE_NAME == "yahoo_finance_live_batch"


def test_prices_and_volume_are_copied():
    row = kafka_to_legacy(CANDLE)["raw_payload"][0]
    assert (row["Open"], row["High"], row["Low"], row["Close"], row["Volume"]) == (95.1, 95.4, 94.9, 95.3, 120450)


def test_fetched_time_is_timezone_aware_utc():
    assert kafka_to_legacy(CANDLE)["ingested_at"].tzinfo == timezone.utc


def test_falls_back_to_utc_time_when_bar_time_missing():
    candle = {k: v for k, v in CANDLE.items() if k != "bar_time"}
    assert kafka_to_legacy(candle)["raw_payload"][0]["Date"] == "2026-11-17"
