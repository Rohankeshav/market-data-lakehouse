import json

import pytest

from mdlake.silver import build_silver
from mdlake.spark import build_spark


@pytest.fixture(scope="module")
def spark():
    session = build_spark("mdlake-silver-tests", master="local[1]")
    yield session
    session.stop()


def bronze_frame(spark, payloads):
    rows = []
    for offset, (key, payload) in enumerate(payloads):
        rows.append((key, payload, "trades.raw", 0, offset, None, None))
    return spark.createDataFrame(
        rows,
        schema=(
            "message_key string, raw_value string, topic string, partition int, offset long, "
            "kafka_timestamp timestamp, ingested_at timestamp"
        ),
    )


def trade_json(**overrides):
    message = {
        "source": "binance_spot_trades",
        "symbol": "BTCUSDT",
        "trade_id": 1,
        "price": "42283.58000000",
        "qty": "0.00069000",
        "quote_qty": "29.17567020",
        "event_time_ms": 1704067200000,
        "is_buyer_maker": True,
        "is_best_match": True,
        "replayed_at_ms": 1797742612678,
    }
    message.update(overrides)
    return json.dumps(message)


def test_silver_types_a_valid_trade_and_keeps_decimal_scale(spark):
    bronze = bronze_frame(spark, [("BTCUSDT", trade_json())])
    trades, quarantine = build_silver(bronze)
    row = trades.collect()[0]
    assert quarantine.count() == 0
    assert row.symbol == "BTCUSDT"
    assert row.trade_id == 1
    assert str(row.price) == "42283.58000000"
    assert str(row.qty) == "0.00069000"
    assert row.event_time is not None


def test_silver_quarantines_bad_rows_and_keeps_the_first_duplicate(spark):
    bronze = bronze_frame(
        spark,
        [
            ("BTCUSDT", trade_json(trade_id=1)),
            ("BTCUSDT", trade_json(trade_id=1, price="42283.59000000")),  # duplicate id
            ("BTCUSDT", trade_json(trade_id=2, price="0")),
            ("BTCUSDT", "not-json"),
            ("ETHUSDT", trade_json(trade_id=3)),  # key does not match symbol BTCUSDT
        ],
    )
    trades, quarantine = build_silver(bronze)
    assert trades.count() == 1
    assert trades.collect()[0].trade_id == 1
    reasons = sorted(row.reject_reason for row in quarantine.collect())
    assert reasons == ["duplicate", "key_symbol_mismatch", "non_positive", "unparsed"]
