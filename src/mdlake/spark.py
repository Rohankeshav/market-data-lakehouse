"""One local Spark session for every lake job.

Spark 3.5 runs on Java 17. The Delta and Kafka connectors are resolved by Maven coordinates and
cached under ~/.ivy2 after the first run, so later runs start without downloading them again.
"""

import os

from pyspark.sql import SparkSession

# These versions must match the pinned pyspark package. A mismatch fails at query start with a
# missing class, which is harder to diagnose than a version pin here.
SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.3.2"


def build_spark(app_name: str, master: str | None = None) -> SparkSession:
    """Return a local Spark session with Delta and Kafka support.

    `local[2]` leaves cores free for Redpanda on a small machine. Override with SPARK_MASTER.
    """
    master = master or os.environ.get("SPARK_MASTER", "local[2]")
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.jars.packages", f"{DELTA_PACKAGE},{SPARK_KAFKA_PACKAGE}")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # The default of 200 shuffle partitions is sized for a cluster. This pipeline runs on
        # one machine, and 200 tiny tasks cost more in scheduling than they save.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
