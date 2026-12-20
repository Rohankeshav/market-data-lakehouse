"""Bronze: append raw Kafka messages to a Delta table. Nothing is parsed or dropped.

Each row is the Kafka record as the broker stored it, plus the time this job wrote it:
message key, raw JSON value, topic, partition, offset, Kafka timestamp, and ingested_at.
The JSON stays a string so a later schema change in the producer does not break bronze.
Silver is the layer that parses it.

The query uses Structured Streaming with trigger(availableNow=True): it reads every message
that is currently in the topic, writes them, and stops. The checkpoint records the offsets
already written, so a second run appends only messages that arrived after the first run.

Usage:
    uv run mdlake-bronze
    uv run mdlake-bronze --bronze-path data/lake/bronze/trades
"""

import argparse
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from mdlake import settings
from mdlake.spark import build_spark

DEFAULT_BRONZE_PATH = Path("data/lake/bronze/trades")
DEFAULT_CHECKPOINT_PATH = Path("data/checkpoints/bronze/trades")


def bronze_path() -> Path:
    return Path(os.environ.get("BRONZE_PATH", DEFAULT_BRONZE_PATH))


def checkpoint_path() -> Path:
    return Path(os.environ.get("BRONZE_CHECKPOINT", DEFAULT_CHECKPOINT_PATH))


def read_trades_stream(spark: SparkSession, bootstrap_servers: str, topic: str) -> DataFrame:
    """Read the topic from the earliest offset the checkpoint has not consumed yet."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        # A missing topic or a broker outage should fail the job, not look like an empty batch.
        .option("failOnDataLoss", "true")
        .load()
    )


def to_bronze(messages: DataFrame) -> DataFrame:
    """Project Kafka columns onto the bronze schema. The payload is not parsed."""
    return messages.select(
        F.col("key").cast("string").alias("message_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
    )


def run_bronze(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    table_path: Path,
    checkpoint: Path,
) -> int:
    """Append unread messages to the bronze table. Returns the table's row count afterwards."""
    table_path.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.mkdir(parents=True, exist_ok=True)
    query = (
        to_bronze(read_trades_stream(spark, bootstrap_servers, topic))
        .writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start(str(table_path))
    )
    query.awaitTermination()
    if not table_path.exists():
        return 0
    return spark.read.format("delta").load(str(table_path)).count()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Append raw trade messages to the bronze Delta table."
    )
    parser.add_argument("--topic", default=settings.trades_topic())
    parser.add_argument("--bootstrap-servers", default=settings.bootstrap_servers())
    parser.add_argument("--bronze-path", type=Path, default=bronze_path())
    parser.add_argument("--checkpoint", type=Path, default=checkpoint_path())
    args = parser.parse_args()

    spark = build_spark("mdlake-bronze")
    try:
        rows = run_bronze(
            spark, args.bootstrap_servers, args.topic, args.bronze_path, args.checkpoint
        )
    finally:
        spark.stop()
    print(f"Bronze table {args.bronze_path} now has {rows:,} rows")


if __name__ == "__main__":
    main()
