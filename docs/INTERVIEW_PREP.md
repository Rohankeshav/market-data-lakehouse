# Interview prep

These notes use only measurements recorded in this repository. The machine was 4 vCPU Intel
Xeon with 16,387,308 kB RAM.

## What to say the project does

It replays a pinned day of Binance BTCUSDT and ETHUSDT trades into Redpanda, lands the raw
Kafka messages in a bronze Delta table, cleans them into silver, builds one-minute OHLCV bars
with dbt, checks the tables, and runs those batch steps from Airflow. A Streamlit page reads
the gold bars.

## Resume bullets

- Replayed 1,651,293 pinned Binance trades into Kafka in 15.3 s, 1,114,623 BTCUSDT and 536,670
  ETHUSDT, with 0 failed deliveries.
- Appended those 1,651,293 messages to a bronze Delta table in 16.83 s; a second run left the
  row count unchanged.
- Built 1,651,293 typed silver trades with 0 quarantined rows on the pinned day, in 226.03 s.
- Published 2,880 one-minute bars, 1,440 per symbol, whose trade counts sum to 1,651,293.
- Ran 9 data-quality checks on that day and caught 0 issues.
- Ran the batch DAG once in Airflow: bronze 15.0 s, silver 229.4 s, gold 9.1 s, quality 1.2 s,
  all successful.
- Measured freshness p95 of 254.209 s from replay time to the end of the gold aggregation on a
  fresh full-day replay.

## Questions worth practicing

**Why replay files instead of a live websocket?**
The same 1,651,293 trades can be replayed again, and the checksum pins the input. A live feed
cannot be replayed after a fix.

**Why is bronze append-only and unparsed?**
Silver can be rebuilt from bronze after a parser change. Parsing in bronze would discard the
original message.

**Why keep prices as decimals?**
The exchange sends decimal strings. A float cannot store every one of those values exactly.
Silver stores `DECIMAL`.

**What does the Kafka key do?**
The key is the symbol, so one symbol's trades stay ordered in one partition. On the measured
replay both symbols hashed to partition 0.

**Why did the quality run find nothing?**
The pinned day parsed cleanly, had no duplicate trade ids, and arrived in event-time order.
The checks still report how many rows they examined. A unit test plants an out-of-order trade
and the order check finds it.

**What is the freshness number?**
254.209 s p95 from `replayed_at` to the end of the gold aggregation, on one fresh replay of
the full day. It is not the age of the January 2024 event time.
