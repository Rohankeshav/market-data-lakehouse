# M3 walkthrough: silver trades

**What M3 delivers:** a batch job that reads the bronze Delta table and writes two Delta
tables. `data/lake/silver/trades` holds one typed row per `(symbol, trade_id)`.
`data/lake/silver/quarantine` holds every bronze row that was rejected, with a reason.
Silver is overwritten on each run, so it always matches the current bronze table.

---

## 1. File by file

### `src/mdlake/silver.py`
`mdlake-silver` runs these steps:

1. `parse_bronze` applies `from_json` with `TRADE_JSON_SCHEMA`. Prices stay strings at this
   point. Kafka partition and offset are kept so a silver row can be traced back to bronze.
2. `with_reject_reason` labels a row when JSON did not parse, the Kafka key disagrees with
   `symbol`, a decimal does not cast, a price or quantity is not positive, the trade id is
   not positive, the event time is outside 2017-01-01 to 2030-01-01, or a flag or replay
   timestamp is missing.
3. `deduplicate` keeps the earliest `(kafka_partition, kafka_offset)` for each
   `(symbol, trade_id)`. Later copies are quarantined as `duplicate`.
4. `to_silver_trades` casts decimals and turns epoch milliseconds into timestamps.
5. Both outputs are written with `mode("overwrite")`.

### `tests/test_silver.py`
One test checks that a valid trade keeps eight decimal places. The other feeds a duplicate,
a zero price, invalid JSON, and a key/symbol mismatch, and checks the quarantine reasons.

### `docs/WALKTHROUGH_M3.md`, `README.md`, `pyproject.toml`
The command, the design notes, and the measured counts from the pinned day.

---

## 2. Design choices and alternatives

### Rebuild silver vs merge new bronze rows
A merge would update silver incrementally. Overwrite is easier to explain and to re-run after
a parser fix: silver is defined as a function of bronze. The cost is reading all of bronze
each time. One day of trades is small enough for that on this machine.

### Quarantine vs dropping bad rows
Dropping bad rows makes the silver count disagree with bronze and hides the reason. The
quarantine table keeps the raw JSON and the reason, which M5 counts.

### Duplicates quarantined vs silently dropped
A silent drop looks the same as a producer that never sent the second copy. Recording
`duplicate` makes a double replay visible.

### DECIMAL vs double
The exchange publishes decimal strings. `DECIMAL(20, 8)` stores those eight fractional digits.
A double cannot. Quote quantity uses `DECIMAL(28, 8)` because it is price times quantity.

### Batch silver vs streaming silver
Deduplication needs to see an earlier copy of the same trade id. A streaming job can do that
with state and a watermark, which is more machinery than this replay needs. Bronze stays the
streaming boundary. Silver reads the bronze table.

---

## 3. M3 measurements

One run on the M2 bronze table. Same machine and Spark settings as M2.

| Measurement | Value |
|---|---|
| Bronze rows | 1,651,293 |
| Silver trades | 1,651,293 |
| BTCUSDT / ETHUSDT | 1,114,623 / 536,670 |
| Quarantine rows | 0 |
| Duplicate keys in silver | 0 |
| Silver table size | 46,330,366 bytes |
| Quarantine table size | 3,130 bytes |
| Wall clock | 226.03 s |

---

## 4. Likely interview questions

**Q1. Why rebuild silver instead of appending?**
Silver should contain each trade once. Appending would repeat trades whenever bronze grew or
the job was re-run. Overwrite makes the output depend only on bronze.

**Q2. Which duplicate do you keep?**
The copy with the earliest Kafka offset. That is the first time the trade arrived.

**Q3. Why is a key/symbol mismatch rejected?**
The producer sets the Kafka key to the symbol so a symbol's trades share a partition. A
mismatch means the message was not produced by that contract, and ordering by key would be
wrong.

**Q4. Where did the float risk go?**
The producer never converted prices to floats. Silver casts the original decimal string to
`DECIMAL`.
