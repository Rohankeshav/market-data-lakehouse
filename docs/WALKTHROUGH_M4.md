# M4 walkthrough: gold OHLCV bars

**What M4 delivers:** dbt models that read the silver Delta table and write one-minute OHLCV
bars per symbol into a local DuckDB file, `data/warehouse/mdlake.duckdb`.

---

## 1. File by file

### `dbt/dbt_project.yml` and `dbt/profiles.yml`
The dbt project uses the DuckDB adapter. The profile writes `data/warehouse/mdlake.duckdb`
and loads the DuckDB `delta` extension. Paths are relative to the repository root, which is
the working directory `mdlake-gold` uses.

### `dbt/packages.yml`
`dbt_utils` 1.3.2 supplies the uniqueness test on `(symbol, bar_start)`. `dbt deps` installs
it into `dbt/dbt_packages/`, which is git-ignored.

### `dbt/models/staging/sources.yml`
Declares the silver Delta table as a dbt source. `external_location` is
`delta_scan(...)`, so DuckDB reads Delta files directly. `SILVER_PATH` overrides the default
path.

### `dbt/models/staging/stg_trades.sql`
A view over silver with the columns gold needs. It does not re-parse JSON.

### `dbt/models/gold/ohlcv_1m.sql`
Groups trades by symbol and the minute of `event_time`.

- `open` is the price of the first trade, ordered by `event_time`, then `trade_id`.
- `close` is the price of the last trade, with the same tie-break reversed.
- `high` and `low` are the max and min price.
- `volume` is the sum of `qty`. `quote_volume` is the sum of `quote_qty`.
- `trade_count` is the number of trades in the bar.

### `dbt/models/gold/schema.yml`
`not_null` tests on the bar columns, and a uniqueness test on `(symbol, bar_start)`.

### `src/mdlake/gold.py`
`mdlake-gold` checks that silver exists, then runs `dbt deps` and `dbt build`. dbt artifacts
and logs go under `data/dbt/`.

---

## 2. Design choices and alternatives

### dbt-duckdb vs dbt-spark
Gold is a group-by over a table that already fits on one machine. DuckDB reads the Delta
table in-process and does not start a Spark session. dbt-spark would reuse Spark, at the cost
of a JVM for a query that finished in about a second. The trade-off is a second engine to
explain. The SQL itself is ordinary.

### Event time vs replay time
A bar describes when trades happened on the exchange, so it uses `event_time`. `replayed_at`
is when this pipeline saw the trade, and it is the clock for freshness in M7.

### One-minute bars vs other sizes
The brief asks for OHLCV per symbol per minute. Other sizes can be more models on the same
staging view.

### Tie-break by trade id
Several trades can share a millisecond. `trade_id` increases within a symbol in the pinned
files, so it is a stable second key for first and last.

---

## 3. M4 measurements

One `mdlake-gold` run after silver existed. Same machine as earlier milestones.

| Measurement | Value |
|---|---|
| Bars written | 2,880 |
| BTCUSDT bars / ETHUSDT bars | 1,440 / 1,440 |
| Sum of `trade_count` | 1,651,293 |
| dbt build result | PASS=10 WARN=0 ERROR=0 |
| Wall clock for `mdlake-gold` | 6.88 s |
| DuckDB file size | 536,576 bytes |

The first BTCUSDT bar, `2024-01-01 00:00:00` UTC, matched a separate query of silver for that
minute: open 42283.58000000, high 42298.62000000, low 42261.02000000, close 42298.61000000,
volume 35.92724000, trade_count 1327.

---

## 4. Likely interview questions

**Q1. How do you pick open and close when trades share a timestamp?**
Order by event time, then trade id. Open is the first row, close is the last.

**Q2. Why does gold use event time?**
A minute bar is a statement about the market at that minute. Replay time only says when this
pipeline processed the trade.

**Q3. Why DuckDB for dbt?**
The silver table is local Delta. DuckDB can scan it and run the aggregation without a Spark
cluster. Spark stays responsible for ingest and cleaning.

**Q4. What does the uniqueness test protect?**
Two rows for the same symbol and minute would double-count that minute in any later chart or
sum.
