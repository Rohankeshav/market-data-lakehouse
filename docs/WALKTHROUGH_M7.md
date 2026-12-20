# M7 walkthrough: measurements

**What M7 delivers:** `mdlake-measure` records lake sizes, row counts, and a before/after
silver scan. A separate timed replay measured end-to-end freshness. Every number below came
from a run on this machine. None of them is an average unless the text says so.

Machine: 4 vCPU Intel Xeon, 16,387,308 kB RAM, Linux 6.12.120+. Java 17, Spark 3.5.5,
`local[2]`, driver memory 2g.

---

## 1. File by file

### `src/mdlake/measure.py`
Reads the current lake and writes `data/measurements/report.json`.

- Byte counts are the sum of file sizes under each path.
- Freshness in this command is the age from `replayed_at` to the moment the command runs.
  That number grows while the tables sit idle, so it is not the pipeline latency.
- The scan timing groups silver by symbol, once on the Delta table and once after writing a
  Parquet copy partitioned by symbol. Each timing is one run.

### `tests/test_measure.py`
Checks the nearest-rank percentile helper on a ten-value list.

---

## 2. What was measured

### Volume

| Item | Value |
|---|---|
| Raw zip bytes | 21,854,627 |
| Bronze rows | 1,651,293 |
| Bronze bytes | 68,942,096 |
| Silver rows | 1,651,293 |
| Silver bytes on disk | 92,659,716 |
| Silver Parquet files | 4 |
| Gold bars | 2,880 |
| DuckDB warehouse bytes | 798,720 |

Silver was 46,330,366 bytes after the first M3 build. After the Airflow rebuild it was
92,659,716 bytes in 4 Parquet files. Delta overwrite leaves old files until a vacuum, which
is why the directory grew while the row count stayed the same.

### End-to-end freshness

A fresh topic, `trades.fresh`, received the full pinned replay: 1,651,293 messages in 15.1 s.
Bronze, silver, and the same one-minute aggregation used by the gold model then ran on that
replay. Freshness is `gold_finished_at - replayed_at` for each silver trade.

| Measurement | Value |
|---|---|
| Trades | 1,651,293 |
| Gold bars | 2,880 |
| Gold aggregation time | 0.9258708953857422 s |
| Freshness p50 | 247.429 s |
| Freshness p95 | 254.209 s |
| Freshness min | 239.873 s |
| Freshness max | 254.978 s |

The gap between min and max is about 15 seconds, close to the 15.1 s produce time: the first
trades were sent before the last ones. Most of the delay is bronze plus silver, not the gold
query. This gold step was the DuckDB aggregation, not `dbt build`. The earlier `mdlake-gold`
run took 6.88 s and was not part of this freshness sample.

`replayed_at` is the clock because the exchange event time is 2024-01-01. Seconds from event
time to gold would mostly measure the age of the historical file.

### Partitioning and scan time

One scan each: `SELECT symbol, count(*), sum(qty) ... GROUP BY symbol`.

| Layout | Parquet files | Scan time |
|---|---:|---:|
| Silver Delta, as written | 4 | 0.022499338000216085 s |
| Parquet partitioned by symbol | 2 | 0.009992063000026974 s |

The partitioned copy was faster on this one pair of runs. It is not a general speedup claim.
No compaction job was run on the Delta table itself. The silver directory still holds the
files left by overwrite.

### Resource snapshot

`docker stats --no-stream`, taken while the stack was idle after the Airflow run:

| Container | CPU | Memory |
|---|---|---|
| airflow | 2.68% | 1.524 GiB / 15.63 GiB |
| console | 0.00% | 24.61 MiB / 15.63 GiB |
| postgres | 0.74% | 53.31 MiB / 15.63 GiB |
| redpanda | 0.09% | 272.2 MiB / 15.63 GiB |

This is one idle snapshot, not usage during the Spark jobs.

---

## 3. Likely interview questions

**Q1. Why measure freshness from replay time?**
The trades happened in January 2024. Event-to-gold would be tens of millions of seconds and
would not describe this pipeline. Replay time is when the message entered the system.

**Q2. Why is p95 about 254 seconds?**
On this run the producer took 15.1 s, and bronze plus silver took most of the rest. Gold was
under a second. p95 is close to the maximum because every trade waited for the same batch
jobs.

**Q3. Why did silver's directory get larger after a rebuild?**
The row count stayed 1,651,293. Delta overwrite writes new files and leaves the previous ones
until they are vacuumed. The byte count is what was on disk, not the logical table size.

**Q4. Did partitioning make queries faster?**
On one scan, the symbol-partitioned Parquet copy took 0.009992063000026974 s and the Delta
table took 0.022499338000216085 s. That is one comparison, not a benchmark series.
