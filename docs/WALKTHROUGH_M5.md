# M5 walkthrough: data-quality checks

**What M5 delivers:** `mdlake-quality` runs nine checks over bronze, silver, quarantine, and
gold. It prints how many rows each check examined and how many issues it found, writes
`data/quality/report.json`, and exits 1 if any check finds an issue.

---

## 1. File by file

### `src/mdlake/quality.py`
DuckDB reads the Delta tables with `delta_scan` and attaches the gold DuckDB file read-only.

| Check | What counts as an issue |
|---|---|
| `bronze_raw_value_present` | Bronze row with empty raw JSON |
| `silver_required_not_null` | Silver row missing symbol, trade id, price, quantity, event time, or replay time |
| `silver_unique_trade` | More than one silver row for the same symbol and trade id |
| `silver_positive_price_and_qty` | Price, quantity, or quote quantity less than or equal to zero |
| `silver_event_time_order` | Within a symbol, a trade whose event time is earlier than the previous trade in Kafka offset order |
| `silver_late_events` | Within a symbol, a trade more than 60 seconds behind the latest event time already seen |
| `gold_ohlc_bounds` | Bar with low above high, open or close outside low/high, or non-positive volume or trade count |
| `gold_trade_count_matches_silver` | Absolute difference between silver rows and the sum of gold trade counts |
| `quarantine_rows` | Rows silver rejected, with the reason counts in the detail text |

The 60 second late threshold is a constant, `LATE_AFTER_MS`. It is a rule of this project, not
a value measured from the exchange.

### `tests/test_quality.py`
The report formatter is tested on two fake results. A second test builds four in-memory rows,
including one that goes backwards by 100.5 seconds, and checks that the same SQL used by the
order and late checks finds one issue each.

---

## 2. Design choices and alternatives

### Report vs reject
Silver already quarantines rows it can judge one at a time. Quality looks at relationships:
order, lateness, bar bounds, and whether gold still accounts for every silver trade. Failing
the command makes the problem visible to Airflow in M6.

### Kafka offset order vs event-time order
The producer sends each symbol in event-time order, and the symbol key keeps that order inside
a partition. Checking event time along Kafka offsets asks whether that contract held. Sorting
by event time first would hide an out-of-order arrival.

### dbt tests vs this command
M4 already runs dbt not-null and uniqueness tests while gold is built. This command adds the
cross-table checks and prints one issue count. Both stay: dbt guards the model build, and
`mdlake-quality` is the report.

---

## 3. M5 measurements

One run on the pinned day, same machine as earlier milestones.

| Check | Checked | Issues |
|---|---:|---:|
| bronze_raw_value_present | 1,651,293 | 0 |
| silver_required_not_null | 1,651,293 | 0 |
| silver_unique_trade | 1,651,293 | 0 |
| silver_positive_price_and_qty | 1,651,293 | 0 |
| silver_event_time_order | 1,651,293 | 0 |
| silver_late_events | 1,651,293 | 0 |
| gold_ohlc_bounds | 2,880 | 0 |
| gold_trade_count_matches_silver | 1,651,293 | 0 |
| quarantine_rows | 1,651,293 | 0 |

9 checks, issues caught: 0. Wall clock 0.77 s. The command exited 0.

The unit test planted one out-of-order trade that was also more than 60 seconds late, and both
checks found it. That fixture is not part of the pinned-day count above.

---

## 4. Likely interview questions

**Q1. The pinned day found zero issues. Did the checks run?**
Yes. Each check reports the rows it examined, and those counts match bronze, silver, and the
2,880 gold bars. Zero issues means this replay was clean, not that the checks were skipped.

**Q2. How is a late trade defined?**
While reading a symbol in Kafka offset order, a trade is late if its event time is more than
60 seconds behind the latest event time already seen for that symbol.

**Q3. Why check order in Kafka offset order?**
That is the order consumers see. If a later offset has an earlier event time, the feed arrived
out of order even if a sort would make it look tidy.

**Q4. Why fail the command when a check finds an issue?**
So a scheduler can mark the run failed. The report is still written before the exit.
