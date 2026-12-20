import json
import os

import pytest

from mdlake.bronze import run_bronze, to_bronze
from mdlake.spark import build_spark


@pytest.fixture(scope="module")
def spark():
    session = build_spark("mdlake-bronze-tests", master="local[1]")
    yield session
    session.stop()


def kafka_like_frame(spark, rows):
    """A batch frame with the columns the Kafka source produces, so the projection can be
    tested without a broker."""
    return spark.createDataFrame(
        rows,
        schema=(
            "key binary, value binary, topic string, partition int, offset long, "
            "timestamp timestamp, timestampType int"
        ),
    )


def test_to_bronze_keeps_the_payload_unparsed(spark):
    payload = json.dumps({"symbol": "BTCUSDT", "trade_id": 1, "price": "42283.58000000"})
    frame = kafka_like_frame(
        spark,
        [(b"BTCUSDT", payload.encode(), "trades.raw", 0, 7, None, 0)],
    )
    row = to_bronze(frame).collect()[0]
    assert row.message_key == "BTCUSDT"
    assert row.raw_value == payload
    assert row.topic == "trades.raw"
    assert row.partition == 0
    assert row.offset == 7
    assert row.ingested_at is not None
    # Bronze must not invent typed columns. Parsing belongs to silver.
    assert "price" not in row.asDict()
    assert "trade_id" not in row.asDict()


def test_bronze_writes_are_append_only(spark, tmp_path):
    table = tmp_path / "bronze"
    first = to_bronze(
        kafka_like_frame(spark, [(b"BTCUSDT", b'{"trade_id":1}', "trades.raw", 0, 0, None, 0)])
    )
    first.write.format("delta").mode("append").save(str(table))
    second = to_bronze(
        kafka_like_frame(spark, [(b"ETHUSDT", b'{"trade_id":2}', "trades.raw", 0, 1, None, 0)])
    )
    second.write.format("delta").mode("append").save(str(table))

    stored = spark.read.format("delta").load(str(table))
    assert stored.count() == 2
    assert {row.message_key for row in stored.collect()} == {"BTCUSDT", "ETHUSDT"}


@pytest.mark.skipif(
    os.environ.get("MDLAKE_BRONZE_INTEGRATION") != "1",
    reason="set MDLAKE_BRONZE_INTEGRATION=1 to read the live topic",
)
def test_run_bronze_reads_the_topic_and_a_second_run_appends_nothing(spark, tmp_path):
    table = tmp_path / "bronze"
    checkpoint = tmp_path / "checkpoint"
    first = run_bronze(spark, "localhost:19092", "trades.raw", table, checkpoint)
    second = run_bronze(spark, "localhost:19092", "trades.raw", table, checkpoint)
    assert first > 0
    assert second == first
