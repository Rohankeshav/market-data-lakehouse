# M1 walkthrough: skeleton, pinned trades, replay into Kafka

This document explains every file added in M1, why it exists, and the trade-offs behind it.
Read it alongside the code; each section points at the file it describes.

**What M1 delivers:** a local Docker stack (Redpanda, a one-shot topic setup job, Redpanda
Console, Postgres), a downloader for two pinned Binance trade files, and a producer that
replays those trades into the Kafka topic `trades.raw`. M1 has no Spark, Delta, dbt, Airflow
DAGs or dashboard yet. Postgres is started now because M6 will use it for Airflow's metadata.

---

## 1. File by file

### `pyproject.toml`
The single config file for the project (PEP 621). It declares:

- **One runtime dependency:** `confluent-kafka`, the client used to produce and consume.
- **`[project.scripts]`:** three commands.
  - `mdlake-download` → `mdlake.source:main`
  - `mdlake-produce` → `mdlake.producer:main`
  - `mdlake-peek` → `mdlake.peek:main`
- **`[dependency-groups] dev`:** `pytest` and `ruff`, needed to develop, not to run.
- **`[build-system]`:** `hatchling`, required by the src layout so the package can be installed.
- **`[tool.ruff]`:** `E`/`F` for basic errors, `I` for import order, `UP` for modern syntax,
  `B` for likely bugs, `SIM` for simplifications. Line length 100.
- **`[tool.pytest.ini_options]`:** tests live in `tests/`. `-ra` summarizes skips and failures.

### `uv.lock` and `.python-version`
`uv.lock` pins every package version and hash. `uv sync --frozen` in CI fails if the lockfile
and `pyproject.toml` disagree. `.python-version` selects Python 3.12; the code itself supports
3.11+.

### `.gitignore`
Ignores `data/` (the downloaded zips, about 21 MB, re-downloadable and not ours to
redistribute in git), virtualenvs, caches, and `.env`.

### `.env.example`
Documents the environment variables and their defaults: broker address, topic name, and the
local Postgres credentials. Every value is already the default, so a `.env` file is optional.
Nothing here is a real secret. The Postgres password is a local-development default.

### `LICENSE`
MIT, the same choice as the P1 portfolio repo. The Binance files keep Binance's own terms; the
repo downloads them and does not commit them.

### `README.md`
Roadmap, the pinned files, the M1 measurements, and the commands to run M1.

### `docker-compose.yml`
Four services:

- **`redpanda`**, image `v26.3.2`. `--mode=dev-container` relaxes fsync and memory checks for a
  laptop. `--smp=1` and `--memory=1G` keep the broker small enough to run beside later Spark
  jobs. Two Kafka listeners: containers use `redpanda:9092`, the host uses `localhost:19092`.
  A client must be told an address it can actually reach, which is why each listener advertises
  a different name. The healthcheck waits until `rpk cluster health` reports healthy.
- **`redpanda-init`**, the same image, runs once and exits. It turns off automatic topic
  creation (`rpk cluster config set auto_create_topics_enabled false`) and creates `trades.raw`
  with 3 partitions, replication factor 1, and `retention.ms=-1` if the topic is missing. The
  job is safe to re-run: an existing topic is left alone. `$$topic` in the compose file is a
  literal `$topic` for the shell inside the container.
- **`console`**, Redpanda Console `v3.15.0` on http://localhost:8080, a browser for topics and
  messages. It waits for `redpanda-init` to finish successfully. That dependency is what makes
  `docker compose up -d --wait` return only after the topic exists.
- **`postgres`**, image `postgres:16`, for Airflow metadata from M6. M1 does not connect to it.

Volumes `redpanda-data` and `postgres-data` keep broker logs and the database across restarts.
`docker compose down -v` deletes them.

### `src/mdlake/__init__.py`
Marks the package and re-exports `PINNED_FILES` and `Trade`.

### `src/mdlake/settings.py`
Reads `KAFKA_BOOTSTRAP_SERVERS` and `TRADES_TOPIC`, defaulting to `localhost:19092` and
`trades.raw`. The defaults match Compose, so local commands need no configuration.

### `src/mdlake/source.py`
The data source and the `mdlake-download` command.

- `PinnedFile` holds symbol, date, and SHA-256, and builds the download URL and filename.
- `PINNED_FILES` is the whole dataset definition: BTCUSDT and ETHUSDT trades for 2024-01-01.
  The hashes were checked against the `.CHECKSUM` files Binance publishes beside each zip.
- `download_file` writes a `.part` file and renames it only when the download finishes, so an
  interrupted download cannot look complete.
- `download_pinned` skips files that are already present (`--force` re-downloads), then verifies
  the hash. A mismatch deletes the file and raises `ChecksumMismatch`.
- `Trade` is one row. Prices and quantities stay strings. `trade_id` and `trade_time_ms` become
  ints, and the two flags become bools. Only the exact strings `True` and `False` are accepted.
- `parse_row` requires 7 columns and a timestamp between 2017-01-01 and 2030-01-01 in epoch
  milliseconds. Binance switched spot trade timestamps to microseconds on 2025-01-01; a
  microsecond value is about 1000 times larger and is rejected with a message that says so.
- `read_trades` streams a zip (which must contain exactly one file) or a plain CSV, one row at a
  time. A bad row raises `ValueError` that names the file and line. Skipping bad rows would
  silently change every count downstream.
- `merge_by_time` uses `heapq.merge` to interleave the per-symbol streams into trade-time order,
  the order a live feed would have delivered them. `heapq.merge` assumes each input is sorted,
  so `_require_sorted` checks that as it reads. Ties break by symbol, then trade id, so the
  replay order is deterministic. Memory stays constant: one pending trade per input stream.
- `main` is the CLI: `--data-dir` (default `data/raw`) and `--force`.

### `src/mdlake/producer.py`
The replay producer.

- `to_message` writes compact JSON (`separators=(",", ":")`) with the original decimal strings
  and two timestamps: `event_time_ms` (exchange time) and `replayed_at_ms` (send time). M7 will
  measure freshness from `replayed_at_ms`, because the historical event time is years in the past.
- `Pacer` sleeps so messages leave with the same gaps they had on the exchange, divided by
  `--speed`. `speed <= 0` disables pacing. Each wait is computed from the first trade's time,
  not from the previous trade, so a slightly long sleep does not accumulate into drift. The
  clock and sleep function are arguments, which is how the unit tests check the schedule
  without waiting.
- `replay` is the send loop. It calls `produce` with the symbol as the key. If the client's
  local queue is full (`BufferError`), it polls and retries the same message. `poll(0)` serves
  delivery callbacks without blocking. After the last message, `flush(60)` waits for the broker
  to acknowledge everything still queued. A delivery error, or messages still queued after 60
  seconds, counts as a failure and the process exits 1.
- `make_producer` sets `acks=all` and `enable.idempotence=True`, so a retry after a network
  blip does not duplicate or reorder a message on that producer session. `linger.ms=20` and
  `compression.type=lz4` batch and compress. Replaying 1.65 million ~250-byte JSON objects one
  request at a time would be dominated by request overhead.
- `ensure_topic_exists` fails immediately if the broker is unreachable or the topic is missing,
  and tells you to run `docker compose up -d`. Auto-create is off, so a missing topic would
  otherwise show up as a confusing produce error.
- `main` uses the pinned files unless `--input SYMBOL=PATH` is given. `--limit` stops after N
  messages, which is how you try a short replay. Progress prints every 100,000 messages.

### `src/mdlake/peek.py`
A consumer used only to check the producer, until Spark exists in M2.

It assigns every partition, snapshots each partition's low and high offsets, and reads from the
low offset until it reaches the high offset it saw at the start. So it terminates even if a
producer is still writing, and a second peek sees the same snapshot semantics for whatever is
in the topic at that moment. It uses a random group id and `enable.auto.commit=False`, and it
never commits, so it does not disturb a real consumer group. If polls stay empty for 15
seconds it stops, because a high watermark can sit past the last readable record. `--expect N`
exits 1 unless the topic holds exactly N messages; CI uses that.

### `tests/`
- `fixtures/BTCUSDT-trades-sample.csv` (20 rows) and `ETHUSDT-trades-sample.csv` (15 rows) are
  synthetic, in the same 7-column layout, with timestamps inside the pinned day. They are not
  excerpts of the Binance files.
- `test_source.py` covers parsing, the microsecond rejection, zip versus CSV, a multi-file zip,
  a bad line number, the merge order, the unsorted-input error, the pinned URL shape, and a
  checksum mismatch that deletes the bad file. Downloads are stubbed, so the tests need no
  network.
- `test_producer.py` uses a fake producer. It checks the JSON, the pacing schedule, drift, the
  merge of the two fixtures, `--limit`, a full local queue, and delivery failures.
- `test_peek.py` checks the summary counters on bytes, including messages that are not trade JSON.

### `.github/workflows/ci.yml`
Two jobs on every pull request and every push to `main`:

1. **Lint and unit tests:** `uv sync --frozen`, `ruff check`, `ruff format --check`, `pytest`.
2. **Compose smoke test:** `docker compose up -d --wait`, replay the two fixtures, and
   `mdlake-peek --expect 35`. On failure it prints `docker compose logs`. It always runs
   `docker compose down -v`.

---

## 2. Design choices and alternatives

### Historical replay vs a live websocket
M1 replays a finished day of trades. Reasons:

- The input is fixed. The same 1,651,293 trades can be replayed again after a bug fix, and row
  counts can be checked against the CSV.
- CI and a laptop do not depend on an exchange being reachable, or on whatever the market is
  doing during the demo.
- Late and out-of-order events (M5) can be injected on purpose. A live feed gives you whatever
  arrives, which is harder to test.

A Binance websocket (`btcusdt@trade`) would look more like production streaming. It can be added
later as a second producer that writes the same JSON shape. The rest of the pipeline would not
need to change.

### Binance public dumps vs another free source
`data.binance.vision` needs no API key, publishes a checksum next to every file, and the trade
CSV is small and documented. Coinbase and others also publish trades, but this source is enough
for two liquid symbols and one full day, which is already 1.65 million events.

One day was chosen so a full replay finishes in seconds on a laptop and still exercises batching.
More days are more files in the same layout; `PINNED_FILES` is the only list that has to grow.

### Why pin the date and the hash
"Download yesterday's file" would make every run a different dataset, and a README number would
not be reproducible. Pinning symbol, date and SHA-256 means two people who run
`mdlake-download` get the same bytes, or the command fails. Checking the hash on every run, not
only after a download, also catches a truncated or edited file in `data/raw/`.

### Why 2024-01-01, and why reject other timestamps
2024 files use millisecond timestamps, which match the `event_time_ms` field name. From
2025-01-01 Binance spot files use microseconds. Accepting both without looking would store a
microsecond value in a field named milliseconds and shift every event by a factor of 1000. The
range check rejects that. Supporting 2025 files would mean detecting the unit and converting,
which this milestone does not need.

### Keep prices as strings vs parse them as floats
`42283.58000000` parsed as a float is not guaranteed to round-trip to the same decimal. The
bronze layer in M2 stores the raw message; silver in M3 casts to `DECIMAL`. Parsing to float in
the producer would throw away the exact value before the lake ever saw it. The cost is that
M1 itself cannot do arithmetic on prices, and it does not need to.

### JSON messages vs Avro or the original CSV line
JSON is readable in Console and in `mdlake-peek`, and Spark can parse it with a schema in M2.
The original CSV line is smaller but has no symbol column (the symbol is in the filename) and
no replay timestamp. Avro or Protobuf plus a schema registry is the usual production choice: a
smaller payload and a enforced schema. It adds a registry service and generated code, which is
a lot of machinery before the first Spark job exists. JSON keeps the message inspectable while
the pipeline is being built. The field names are the contract M2 will parse.

### Key by symbol vs no key
Kafka sends all messages with the same key to the same partition, and a partition is totally
ordered. Keying by symbol means one symbol's trades stay in order for any consumer of that
partition. With no key, the client spreads messages across partitions and two trades of the
same symbol can be read out of order.

The measured run put every message on partition 0: both `BTCUSDT` and `ETHUSDT` hashed there.
Order is still preserved. What is lost, with only these two symbols, is parallel consumption
across the 3 partitions. That is recorded in the README rather than "fixed" by dropping the key.
Adding symbols later may spread the load; if it does not, the key can include something else,
at the cost of the per-symbol order guarantee.

### Three partitions, infinite retention, auto-create off
Three partitions leave room for a later consumer to read in parallel. Retention `-1` keeps the
replay on disk, so bronze can be rebuilt by reading the topic from the beginning. Auto-create
is off so a typo fails instead of producing into a new empty topic that nobody is reading.

### Redpanda vs Kafka in Docker
Redpanda speaks the Kafka protocol, so the same client and the same Spark Kafka source work
against it. It is one process, with no ZooKeeper or KRaft controller to configure, which keeps
`docker-compose.yml` short enough to explain. The trade-off is that this is not a multi-broker
Kafka cluster: replication factor is 1, and `--mode=dev-container` can lose data on an unclean
shutdown. That is acceptable for a local portfolio pipeline and is called out in the compose
file.

### Idempotent producer vs at-least-once
`enable.idempotence` stops the client from writing the same send twice when it retries. It does
not make the replay exactly-once across process restarts: running `mdlake-produce` twice appends
the day twice. Downstream deduplication belongs in silver (M3), keyed by symbol and `trade_id`.
Putting that in the producer would hide duplicates that a real feed can also produce.

### Pacing default is "as fast as possible"
`--speed 0` is the default so a full-day check finishes in seconds. `--speed 1` replays a day in
a day, which is the right mode when M2 measures streaming freshness. `--speed 60` is a
compromise for a demo. The pacer is tested with a fake clock; the full-day measurement in the
README used `--speed 0`.

### Postgres in M1, before Airflow exists
The brief asks M1 for Postgres for Airflow and metadata. Starting it now means `docker compose
up` is the same command in later milestones. Nothing in M1 reads or writes it. The credentials
are local defaults, and the port is published so a host process can connect in M6.

### Peek as a separate command vs trusting the producer's counter
The producer counts broker acknowledgements. `mdlake-peek` counts what is actually stored,
including a second replay. The two numbers matching (1,651,293 and 1,651,293 on the measured
run) is the check that the producer did not just believe its own loop. CI does the same check
on the 35 fixture rows.

### src layout and uv
Same reasons as the P1 repo. The package is importable only after it is installed, so tests do
not accidentally import from the working directory. uv locks dependencies and runs the commands.
`pip install -e .` still works, because the project metadata is standard `pyproject.toml`.

---

## 3. Facts about the data (observed on download)

| File | Trades | First trade time (ms) | Last trade time (ms) |
|---|---:|---:|---:|
| BTCUSDT 2024-01-01 | 1,114,623 | 1704067200000 | 1704153599999 |
| ETHUSDT 2024-01-01 | 536,670 | 1704067200000 | 1704153599999 |

- Each zip contains exactly one CSV, and the CSV has no header row.
- The first and last timestamps are the first and last millisecond of 2024-01-01 UTC.
- In both files, trade ids strictly increase and trade times never go backwards. A full scan of
  both CSVs confirmed that. The merge still checks sorted order as it reads, and raises if a
  file is not sorted.
- Every price, quantity and quote quantity in both files is written with 8 decimal places.
- On the measured machine, the two zips downloaded and hash-checked without `--force` in one
  `mdlake-download` run. Sizes are in the README.

---

## 4. M1 measurements

Single run, `--speed 0`, topic emptied before the run. Machine: 4 vCPU Intel Xeon, 16,387,308 kB
RAM, Linux 6.12.120+, Docker 29.1.3. Redpanda: v26.3.2, `--smp=1`, `--memory=1G`.

| Measurement | Value |
|---|---|
| Messages acknowledged | 1,651,293 |
| Failed deliveries | 0 |
| Producer-reported time | 15.3 s |
| Producer-reported rate | 107,670 msg/s |
| Process wall clock | 15.47 s |
| Producer peak RSS | 60,620 KB |
| Peek message count | 1,651,293 |
| Peek invalid messages | 0 |
| Peek wall clock | 14.99 s |
| Peek peak RSS | 108,964 KB |
| Messages on partitions 0 / 1 / 2 | 1,651,293 / 0 / 0 |

These numbers describe this machine and this one run. They are not a benchmark of Redpanda.
A second full replay, after the topic was emptied, again produced 1,651,293 messages with 0
failures; that run's producer reported 15.1 s and 109,097 msg/s. The table is the first run,
which is the one that was timed with `/usr/bin/time`.

---

## 5. Likely interview questions

**Q1. Why replay a historical file instead of connecting to a live exchange websocket?**
A pinned file is reproducible: the same trades, the same counts, and a checksum. A live feed
cannot be replayed after a bug fix, and a test cannot depend on the market. The producer writes
a JSON shape a websocket producer could write later, so the rest of the pipeline stays the same.

**Q2. Why keep price and quantity as strings?**
They are decimal values from the exchange. Converting them to binary floats in the producer can
change the value before bronze stores it. Silver will cast them to `DECIMAL` when the pipeline
needs to compute with them.

**Q3. Why is the Kafka key the symbol?**
So every trade for one symbol lands on one partition, and Kafka's per-partition order keeps that
symbol's trades in order. On the measured run both symbols hashed to partition 0, so the other
two partitions stayed empty. Order was preserved; parallelism across partitions was not used.

**Q4. What does idempotent produce guarantee, and what does it not guarantee?**
Within one producer session, retries do not create duplicate writes, and order is preserved.
Running the replay a second time still appends a second copy of every trade. Exactly-once for
the lake is a silver-layer job: deduplicate on symbol and trade id.

**Q5. How do you know the broker really stored the trades?**
The producer exits non-zero if any delivery fails or `flush` times out. Separately,
`mdlake-peek` reads the topic back and, on the measured run, counted 1,651,293 messages, matching
the CSV row counts 1,114,623 + 536,670.

**Q6. Why disable topic auto-creation?**
With auto-create on, a misspelled topic name succeeds and writes to a topic no consumer reads.
The producer checks that `trades.raw` exists and exits with the command that creates it.

**Q7. How do the tests run without Binance or Kafka?**
`tests/fixtures` holds 35 synthetic rows. Parser, merge and message tests use those files. The
producer loop is tested with a fake client that records messages and can simulate a full queue
or a failed delivery. CI additionally starts Compose and replays the 35 rows into the real
broker, which is the only test that needs Docker.

**Q8. Why is `replayed_at_ms` on the message if the trade happened in 2024?**
`event_time_ms` is the exchange time and is what bars and ordering should use. Freshness of this
pipeline is the delay from the moment a message is replayed until it reaches a later layer.
That delay has to be measured from send time, which is `replayed_at_ms`.

**Q9. What happens if the Binance file changes?**
The next `mdlake-download` that reads the cached file checks the SHA-256 and raises
`ChecksumMismatch` if the bytes differ. A fresh download that does not match the pin is deleted.
Updating the pin is a deliberate code change, so a silent upstream change cannot alter the
dataset.
