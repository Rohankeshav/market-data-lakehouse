"""Silver: parse bronze JSON into typed trades, reject bad rows, and drop duplicates.

Bronze keeps every message as a string. Silver is the first table that is safe to aggregate:

- JSON is parsed with an explicit schema. A row that does not parse is quarantined.
- Price, quantity and quote quantity become DECIMAL(20, 8). The producer stored them as
  strings so this cast sees the exchange's digits, not a float.
- A row is rejected when a required field is null, a price or quantity is not positive, or
  the event time is outside the pinned day window used by the producer.
- Duplicate `(symbol, trade_id)` rows keep the earliest Kafka offset. Later copies go to
  quarantine with reason `duplicate`. Replaying the producer twice is the usual source.

Silver is rebuilt from the whole bronze table on every run (`overwrite`). Bronze is the
append-only history; silver is a pure function of that history, so a parser fix is applied
by re-running this job.

Usage:
    uv run mdlake-silver
"""

import argparse
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from mdlake.bronze import bronze_path
from mdlake.spark import build_spark

DEFAULT_SILVER_PATH = Path("data/lake/silver/trades")
DEFAULT_QUARANTINE_PATH = Path("data/lake/silver/quarantine")

# Same window the producer uses to recognise epoch milliseconds.
MIN_EVENT_TIME_MS = 1_483_228_800_000  # 2017-01-01
MAX_EVENT_TIME_MS = 1_893_456_000_000  # 2030-01-01

TRADE_JSON_SCHEMA = StructType(
    [
        StructField("source", StringType()),
        StructField("symbol", StringType()),
        StructField("trade_id", LongType()),
        StructField("price", StringType()),
        StructField("qty", StringType()),
        StructField("quote_qty", StringType()),
        StructField("event_time_ms", LongType()),
        StructField("is_buyer_maker", BooleanType()),
        StructField("is_best_match", BooleanType()),
        StructField("replayed_at_ms", LongType()),
    ]
)


def silver_path() -> Path:
    return Path(os.environ.get("SILVER_PATH", DEFAULT_SILVER_PATH))


def quarantine_path() -> Path:
    return Path(os.environ.get("QUARANTINE_PATH", DEFAULT_QUARANTINE_PATH))


def parse_bronze(bronze: DataFrame) -> DataFrame:
    """Parse `raw_value` and keep the Kafka coordinates that identify the bronze row."""
    parsed = bronze.select(
        "message_key",
        "topic",
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        "kafka_timestamp",
        "ingested_at",
        "raw_value",
        F.from_json("raw_value", TRADE_JSON_SCHEMA).alias("trade"),
    )
    return parsed.select(
        "message_key",
        "topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "ingested_at",
        "raw_value",
        "trade.*",
    )


def with_reject_reason(parsed: DataFrame) -> DataFrame:
    """Add `reject_reason`. Null means the row can enter the duplicate check."""
    price = F.col("price").cast("decimal(20,8)")
    qty = F.col("qty").cast("decimal(20,8)")
    quote_qty = F.col("quote_qty").cast("decimal(28,8)")
    reason = (
        F.when(F.col("trade_id").isNull() | F.col("symbol").isNull(), F.lit("unparsed"))
        .when(F.col("message_key") != F.col("symbol"), F.lit("key_symbol_mismatch"))
        .when(price.isNull() | qty.isNull() | quote_qty.isNull(), F.lit("bad_decimal"))
        .when((price <= 0) | (qty <= 0) | (quote_qty <= 0), F.lit("non_positive"))
        .when(F.col("trade_id") <= 0, F.lit("bad_trade_id"))
        .when(
            F.col("event_time_ms").isNull()
            | (F.col("event_time_ms") < MIN_EVENT_TIME_MS)
            | (F.col("event_time_ms") >= MAX_EVENT_TIME_MS),
            F.lit("bad_event_time"),
        )
        .when(F.col("replayed_at_ms").isNull(), F.lit("missing_replayed_at"))
        .when(
            F.col("is_buyer_maker").isNull() | F.col("is_best_match").isNull(),
            F.lit("missing_flag"),
        )
    )
    return parsed.withColumn("reject_reason", reason)


def split_valid(checked: DataFrame) -> tuple[DataFrame, DataFrame]:
    rejected = checked.filter(F.col("reject_reason").isNotNull())
    valid = checked.filter(F.col("reject_reason").isNull())
    return valid, rejected


def deduplicate(valid: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Keep the earliest Kafka offset for each (symbol, trade_id)."""
    order = Window.partitionBy("symbol", "trade_id").orderBy(
        F.col("kafka_partition"), F.col("kafka_offset")
    )
    ranked = valid.withColumn("dup_rank", F.row_number().over(order))
    kept = ranked.filter(F.col("dup_rank") == 1).drop("dup_rank")
    duplicates = (
        ranked.filter(F.col("dup_rank") > 1)
        .drop("dup_rank")
        .withColumn("reject_reason", F.lit("duplicate"))
    )
    return kept, duplicates


def to_silver_trades(kept: DataFrame) -> DataFrame:
    return kept.select(
        "symbol",
        "trade_id",
        F.col("price").cast("decimal(20,8)").alias("price"),
        F.col("qty").cast("decimal(20,8)").alias("qty"),
        F.col("quote_qty").cast("decimal(28,8)").alias("quote_qty"),
        F.col("event_time_ms"),
        F.timestamp_millis("event_time_ms").alias("event_time"),
        "is_buyer_maker",
        "is_best_match",
        "replayed_at_ms",
        F.timestamp_millis("replayed_at_ms").alias("replayed_at"),
        "kafka_partition",
        "kafka_offset",
        F.col("ingested_at").alias("bronze_ingested_at"),
    )


def quarantine_rows(rejected: DataFrame) -> DataFrame:
    return rejected.select(
        "reject_reason",
        "message_key",
        "symbol",
        "trade_id",
        "raw_value",
        "kafka_partition",
        "kafka_offset",
    )


def build_silver(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid, rejected = split_valid(with_reject_reason(parse_bronze(bronze)))
    kept, duplicates = deduplicate(valid)
    quarantine = quarantine_rows(rejected).unionByName(quarantine_rows(duplicates))
    return to_silver_trades(kept), quarantine


def run_silver(
    spark: SparkSession,
    bronze_table: Path,
    silver_table: Path,
    quarantine_table: Path,
) -> dict[str, int]:
    if not bronze_table.exists():
        raise SystemExit(f"Bronze table {bronze_table} does not exist. Run `uv run mdlake-bronze`.")
    bronze = spark.read.format("delta").load(str(bronze_table))
    trades, quarantine = build_silver(bronze)
    silver_table.parent.mkdir(parents=True, exist_ok=True)
    trades.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        str(silver_table)
    )
    quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        str(quarantine_table)
    )
    return {
        "bronze": bronze.count(),
        "silver": spark.read.format("delta").load(str(silver_table)).count(),
        "quarantine": spark.read.format("delta").load(str(quarantine_table)).count(),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the silver trades table from bronze.")
    parser.add_argument("--bronze-path", type=Path, default=bronze_path())
    parser.add_argument("--silver-path", type=Path, default=silver_path())
    parser.add_argument("--quarantine-path", type=Path, default=quarantine_path())
    args = parser.parse_args()

    spark = build_spark("mdlake-silver")
    try:
        counts = run_silver(spark, args.bronze_path, args.silver_path, args.quarantine_path)
    finally:
        spark.stop()
    print(
        f"Silver {counts['silver']:,} trades from {counts['bronze']:,} bronze rows; "
        f"quarantine {counts['quarantine']:,}"
    )


if __name__ == "__main__":
    main()
