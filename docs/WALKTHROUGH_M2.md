# M2 walkthrough: bronze Delta table

This document explains every file added or changed in M2, and the choices behind them.
Read it next to the code.

**What M2 delivers:** a Spark Structured Streaming job that reads `trades.raw` and appends
each Kafka message to a Delta table at `data/lake/bronze/trades`. Bronze does not parse the
JSON, drop bad rows, or remove duplicates. Those rules belong to silver in M3. Re-running the
job appends only messages the checkpoint has not already written.

---

## 1. File by file

### `pyproject.toml` and `uv.lock`
Two pinned runtime dependencies were added:

- `pyspark==3.5.5`
- `delta-spark==3.3.2`, the Delta release built for Spark 3.5

`mdlake-bronze` points at `mdlake.bronze:main`.

### `src/mdlake/spark.py`
Builds one local Spark session for every lake job.

- Maven packages `io.delta:delta-spark_2.12:3.3.2` and
  `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5`. The versions match the pinned PySpark.
  The first run downloads them into `~/.ivy2`; later runs reuse the cache.
- Delta extensions and the Delta catalog, so `format("delta")` works.
- `spark.sql.shuffle.partitions=8`. Spark's default of 200 is for a cluster. On one machine,
  200 tiny tasks spend more time being scheduled than doing work.
- Session time zone UTC, so timestamps do not shift with the laptop's zone.
- Spark UI off. The jobs are short local runs, and the UI port collides when tests and a job
  overlap.
- Master `local[2]` by default, leaving cores for Redpanda. `SPARK_MASTER` overrides it.
- Driver memory `2g` by default, overridable with `SPARK_DRIVER_MEMORY`.

Spark 3.5 supports Java 8, 11 and 17. Java 21 is not supported by this Spark release. Set
`JAVA_HOME` to a Java 17 install before running a lake job.

### `src/mdlake/bronze.py`
The `mdlake-bronze` command.

1. `read_trades_stream` opens a streaming read of the topic from `startingOffsets=earliest`.
   The checkpoint, not this option, decides where a later run resumes. `failOnDataLoss=true`
   makes a missing offset fail the job instead of skipping messages.
2. `to_bronze` casts the Kafka key and value to strings and keeps topic, partition, offset and
   the Kafka timestamp. `ingested_at` is the time Spark wrote the row. The JSON is not parsed.
3. `run_bronze` writes with `format("delta")`, `outputMode("append")` and
   `trigger(availableNow=True)`. Available-now means: process everything currently in the
   topic, then stop. The command is a finite job, which fits a replayed day and a laptop.
   A continuous trigger would be the choice for a live websocket producer.
4. The function returns the table row count after the write. An empty topic leaves no table
   and returns 0.

Defaults: table `data/lake/bronze/trades`, checkpoint `data/checkpoints/bronze/trades`.
Override with `--bronze-path`, `--checkpoint`, `BRONZE_PATH` or `BRONZE_CHECKPOINT`.

### `src/mdlake/settings.py`
Adds `LAKE_ROOT`, default `data/lake`. Bronze paths can also be passed directly.

### `tests/test_bronze.py`
- The projection test builds a batch frame with the Kafka column names and checks that bronze
  keeps the raw JSON and does not add `price` or `trade_id`.
- The append test writes two batches to a temp Delta table and checks that both rows remain.
- The broker test runs the real streaming query twice against `trades.raw`. The second run
  must leave the row count unchanged. It runs only when `MDLAKE_BRONZE_INTEGRATION=1`, because
  a full-day topic is too large for the default unit suite. The README records the measured
  full-day run separately.

### `.github/workflows/ci.yml`
The unit job installs Java 17, because the bronze tests start Spark.

### `README.md`
M2 is marked done, with the commands to land the replayed topic in bronze.

---

## 2. Design choices and alternatives

### Structured Streaming vs a batch read of Kafka
Spark can read Kafka as a batch with explicit start and end offsets. Streaming was chosen
because the checkpoint stores those offsets. A second run does not need the caller to remember
where the last run stopped. `availableNow` keeps the operational shape of a batch job: it
starts, catches up, and exits.

### Append-only raw strings vs parsing in bronze
Bronze is the copy of what arrived. If silver's parser has a bug, bronze can be re-read and
silver rebuilt. Parsing in bronze would throw away that option, and a producer change would
force a bronze rewrite. The cost is that bronze is not convenient to query. That is silver's
job.

### One bronze table vs one table per symbol
Both symbols share `trades.raw`, and bronze stores the Kafka key, which is the symbol. One
table keeps the ingest job simple. Partitioning by symbol can be added later if queries need
it; M2 does not partition, because the only reader so far is the row count and, next, silver.

### Local Spark vs a Spark cluster in Docker
A local session is one process, needs no cluster manager, and is enough for one day of trades.
The trade-off is that this is not a distributed run. The README measurements say so.

### Delta vs Parquet
Delta adds a transaction log, so an append is committed or not. A failed Parquet write can
leave a partial directory that the next reader treats as data. Bronze is append-only, which
is the simplest Delta write: no updates, no merges, no deletes.

### `availableNow` vs `processingTime`
A replayed file has a known end. Available-now drains the topic and stops, so Airflow in M6
can treat bronze as a task that finishes. A live feed would use a processing-time trigger and
a job that stays up.

---

## 3. M2 measurements

One run on the same machine as M1, after the connector jars were cached. Java 17, Spark 3.5.5,
Delta 3.3.2, `local[2]`, driver memory 2g. The topic held 1,651,293 messages.

| Measurement | Value |
|---|---|
| Bronze rows | 1,651,293 |
| Rows after a second run | 1,651,293 |
| Table size | 68,942,096 bytes |
| Wall clock | 16.83 s |
| Peak RSS sampled every 0.5 s | 1,138,480 KB |

`/usr/bin/time` on the Python launcher reported about 31 MB, because the Spark driver is a
child JVM. The RSS figure above sums resident memory of the matching Python and SparkSubmit
processes.

---

## 4. Likely interview questions

**Q1. Why is bronze append-only?**
It is the record of messages that arrived. Rebuilding silver from bronze is possible only if
bronze still has every message, including duplicates and rows silver will later reject.

**Q2. What does the checkpoint do?**
It stores the Kafka offsets already written to Delta. Without it, every run would append the
whole topic again. With it, a second run appends only new messages.

**Q3. Why keep the payload as a string?**
Bronze should not depend on the JSON schema. Silver parses and types the fields. If the
producer adds a field, bronze still lands the message.

**Q4. Why Java 17?**
Spark 3.5 supports Java 8, 11 and 17. A newer JDK can fail during startup. The project
documents Java 17 rather than relying on whatever `java` is first on the PATH.

**Q5. Why is the trigger available-now?**
The input is a finished replay, not an endless feed. Available-now uses the streaming source
and checkpoint, then exits when it has caught up, so a later orchestrator can wait for it.
