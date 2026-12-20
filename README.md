# market-data-lakehouse

Replay public crypto trades into Kafka, then model them as a bronze / silver / gold lakehouse
with Spark, Delta Lake, dbt and Airflow, all running locally in Docker. The goal is a pipeline
a data engineer can explain end to end: every file, every design choice, and every measured number.

This repository is built milestone by milestone. **M1 to M8 are done:** the pipeline has been
measured on this machine, and a Streamlit page reads the gold bars.

## Status

| Milestone | What it adds | Status |
|---|---|---|
| M1 | Repo skeleton, Docker Compose (Redpanda, Postgres), pinned Binance trade dumps, replay producer | Done |
| M2 | Bronze: Spark Structured Streaming writes raw messages to Delta, append-only | Done |
| M3 | Silver: parsed, typed, deduplicated, validated trades in Delta | Done |
| M4 | Gold: dbt models, e.g. OHLCV bars per symbol per minute | Done |
| M5 | Data-quality tests and a count of what they caught | Done |
| M6 | Airflow DAGs for the batch steps, with retries | Done |
| M7 | Measurements: volume, freshness, partitioning, resource use | Done |
| M8 | Streamlit dashboard, results README, walkthrough docs | Done |

## Data source (pinned)

[Binance public market data](https://data.binance.vision/), spot **trades**, one zip per symbol
per day. The downloader checks each file against the SHA-256 pinned in
[`src/mdlake/source.py`](src/mdlake/source.py); those hashes match Binance's published
`.CHECKSUM` files.

| File | Zip bytes | CSV bytes (unzipped) | Trades |
|---|---:|---:|---:|
| `BTCUSDT-trades-2024-01-01.zip` | 14,585,540 | 82,411,197 | 1,114,623 |
| `ETHUSDT-trades-2024-01-01.zip` | 7,269,087 | 39,184,343 | 536,670 |
| **Total** | **21,854,627** | **121,595,540** | **1,651,293** |

Each CSV row is `trade_id, price, qty, quote_qty, time, is_buyer_maker, is_best_match`. Times in
these 2024 files are epoch milliseconds. The files are downloaded into `data/`, which is
git-ignored.

## M1 results

Measured on one run of this machine: 4 vCPU (Intel Xeon), 16,387,308 kB RAM, Linux
6.12.120+, Docker 29.1.3, Redpanda v26.3.2 with `--smp=1` and `--memory=1G`. The producer sent
the full pinned day as fast as the broker accepted it (`--speed 0`). These are single-run
numbers, not averages.

| Measurement | Value |
|---|---|
| Messages produced and acknowledged | 1,651,293 (0 failed) |
| BTCUSDT / ETHUSDT | 1,114,623 / 536,670 |
| Replay time reported by the producer | 15.3 s |
| Replay throughput reported by the producer | 107,670 msg/s |
| Wall clock for the producer process (`/usr/bin/time`) | 15.47 s |
| Producer peak resident memory | 60,620 KB |
| Messages read back by `mdlake-peek` | 1,651,293 (0 invalid) |
| Peek wall clock | 14.99 s |
| Peek peak resident memory | 108,964 KB |
| Partition that received the messages | partition 0 only (1,651,293); partitions 1 and 2 had 0 |

Both symbol keys hashed to partition 0 on this 3-partition topic. Kafka still preserves order
per symbol, because each key is only ever written to one partition. A later milestone can add
symbols or a different key if parallel consumers need the other partitions.

A second replay of the same files, after emptying the topic, again produced and peeked
1,651,293 messages with 0 failures. That second run's producer reported 15.1 s and
109,097 msg/s. The table above is the first timed run, including the `/usr/bin/time` figures.

## M2 results

Same machine as M1: 4 vCPU Intel Xeon, 16,387,308 kB RAM. Java 17, Spark 3.5.5, Delta 3.3.2,
`local[2]`, driver memory 2g. The topic already held the 1,651,293 replayed messages. One run,
jars already cached.

| Measurement | Value |
|---|---|
| Bronze rows after the run | 1,651,293 |
| Rows after a second run with the same checkpoint | 1,651,293 |
| Bronze table size on disk | 68,942,096 bytes |
| Wall clock for the bronze job | 16.83 s |
| Peak RSS of the Spark and Python processes, sampled every 0.5 s | 1,138,480 KB |

The first bronze row is partition 0, offset 0, key `BTCUSDT`, and the raw JSON still has
`"price":"42283.58000000"`. Bronze does not parse that field.

## M3 results

Same machine and Spark settings as M2. Silver was rebuilt from the bronze table of 1,651,293
rows. One run.

| Measurement | Value |
|---|---|
| Bronze rows read | 1,651,293 |
| Silver trades written | 1,651,293 |
| BTCUSDT / ETHUSDT | 1,114,623 / 536,670 |
| Quarantine rows | 0 |
| Duplicate `(symbol, trade_id)` pairs in silver | 0 |
| Silver table size | 46,330,366 bytes |
| Quarantine table size | 3,130 bytes |
| Wall clock for `mdlake-silver` | 226.03 s |

The pinned day had no invalid rows and no duplicate trade ids, so quarantine is empty. The
silver tests cover the reject and duplicate paths with synthetic rows.

## M4 results

One `mdlake-gold` run on the same machine, reading the M3 silver table.

| Measurement | Value |
|---|---|
| One-minute bars | 2,880 |
| BTCUSDT / ETHUSDT bars | 1,440 / 1,440 |
| Sum of bar trade counts | 1,651,293 |
| dbt build | 10 passed, 0 warnings, 0 errors |
| Wall clock | 6.88 s |
| DuckDB file size | 536,576 bytes |

The first BTCUSDT minute matched silver: open 42283.58000000, high 42298.62000000, low
42261.02000000, close 42298.61000000, volume 35.92724000, 1,327 trades.

## M5 results

One `mdlake-quality` run on the pinned day. 9 checks examined the tables and caught 0 issues.
Wall clock was 0.77 s. The per-check counts are in [`docs/WALKTHROUGH_M5.md`](docs/WALKTHROUGH_M5.md).
A unit test with a planted out-of-order trade shows the order and late checks do find an issue
when one is present.

## M6 results

One manual run of `mdlake_batch` in the Compose Airflow container. Bronze took 15.0 s, silver
229.4 s, gold 9.1 s, and quality 1.2 s. All four tasks succeeded. Silver still held 1,651,293
rows afterwards.

## M7 results

Same machine as the earlier milestones. Freshness is seconds from `replayed_at` to the end of
the gold aggregation, on a fresh full-day replay.

| Measurement | Value |
|---|---|
| Raw zip bytes | 21,854,627 |
| Bronze / silver rows | 1,651,293 / 1,651,293 |
| Bronze bytes | 68,942,096 |
| Silver bytes on disk | 92,659,716 |
| Gold bars | 2,880 |
| Freshness p50 / p95 | 247.429 s / 254.209 s |
| Silver scan before / after partitioning by symbol | 0.022499338000216085 s / 0.009992063000026974 s |

The idle container snapshot and the measurement notes are in
[`docs/WALKTHROUGH_M7.md`](docs/WALKTHROUGH_M7.md).

## M8 results

The dashboard reads the gold warehouse built above. For BTCUSDT it shows 1,440 bars and
1,114,623 trades, the same counts as gold and silver. The page, the measured resume bullets,
and the walkthrough are in [`docs/WALKTHROUGH_M8.md`](docs/WALKTHROUGH_M8.md) and
[`docs/INTERVIEW_PREP.md`](docs/INTERVIEW_PREP.md).

## Quick start

Needs Docker with Compose, Python 3.11+, and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/Rohankeshav/market-data-lakehouse
cd market-data-lakehouse
uv sync
docker compose up -d --wait          # Redpanda, topic init, Console, Postgres, Airflow
uv run mdlake-download               # pinned zips -> data/raw/
uv run mdlake-produce                # replay the full day into trades.raw
uv run mdlake-peek --expect 1651293  # read the topic back and check the count
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64   # Spark 3.5 needs Java 17
uv run mdlake-bronze                 # append raw messages to the bronze Delta table
uv run mdlake-silver                 # parse, validate, and deduplicate into silver
uv run mdlake-gold                   # dbt one-minute OHLCV bars
uv run mdlake-quality                # data-quality report
uv run mdlake-measure                # record volume, freshness, and scan timings
uv run mdlake-dashboard              # Streamlit page at http://localhost:8501
```

Airflow UI: http://localhost:8081, user and password `airflow`. Unpause `mdlake_batch` and
trigger it after the topic has messages. The host commands above do the same steps without
Airflow.

`--wait` returns only after the `redpanda-init` job has created `trades.raw`, so the producer
can start immediately. Redpanda Console is at http://localhost:8080. Postgres is on
localhost:5432 (user, password and database all `airflow`); nothing in M1 uses it yet. It is
there for Airflow's metadata in M6.

Useful variants:

```bash
uv run mdlake-produce --limit 10000          # first 10,000 trades, both symbols
uv run mdlake-produce --speed 60             # one hour of market time per minute
uv run mdlake-produce --input BTCUSDT=tests/fixtures/BTCUSDT-trades-sample.csv
uv run mdlake-peek --show 10
docker compose down                          # stop; add -v to also delete broker and Postgres data
```

Replaying twice appends a second copy. To start from an empty topic:

```bash
docker compose exec redpanda rpk topic delete trades.raw
docker compose up redpanda-init
```

## How M1 fits together

```mermaid
flowchart LR
    B[Binance daily trade zips<br/>pinned by SHA-256] --> D[mdlake-download]
    D --> R[mdlake-produce<br/>merge symbols by trade time]
    R -->|JSON, key = symbol| T[(Redpanda topic<br/>trades.raw)]
    T --> P[mdlake-peek]
    T -.-> S[Spark bronze<br/>M2]
```

1. **Download and verify.** `mdlake-download` fetches the pinned zips and refuses a file whose
   hash does not match.
2. **Replay.** `mdlake-produce` streams both CSVs, merges them into trade-time order, and sends
   one JSON message per trade, keyed by symbol.
3. **Check.** `mdlake-peek` reads the topic from the start up to the current end and prints
   counts by symbol and partition.

Each message looks like this (one real trade from the pinned BTCUSDT file):

```json
{"source":"binance_spot_trades","symbol":"BTCUSDT","trade_id":3344774379,"price":"42283.58000000","qty":"0.00069000","quote_qty":"29.17567020","event_time_ms":1704067200000,"is_buyer_maker":true,"is_best_match":true,"replayed_at_ms":1797742612678}
```

Prices and quantities stay as the exchange's decimal strings. `event_time_ms` is when the trade
happened; `replayed_at_ms` is when this process sent it.

## Tests

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest
```

Unit tests use the small synthetic CSVs in `tests/fixtures/` and a fake Kafka producer, so they
need neither the download nor a broker. CI also starts Compose and replays those fixtures into
the real topic. See [`docs/WALKTHROUGH_M1.md`](docs/WALKTHROUGH_M1.md) for every file and the
design choices behind it.
