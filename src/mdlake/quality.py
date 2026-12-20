"""Data-quality checks over bronze, silver, quarantine, and gold.

Each check returns how many rows it examined and how many issues it found. The command prints
that table and writes it to `data/quality/report.json`. A check with issues does not rewrite
the lake; it reports. The command exits 1 when any check finds an issue, so Airflow can fail
the run.

Checks:
- bronze payload is present
- silver required columns are not null
- silver `(symbol, trade_id)` is unique
- silver prices and quantities are positive
- within each symbol, event time does not go backwards when trades are read in Kafka offset order
- a trade is late when its event time is more than 60 seconds behind the latest event time
  already seen for that symbol, again in Kafka offset order
- gold bars satisfy low <= open, close <= high, and trade counts sum to the silver row count
- quarantine rows, grouped by reason, are counted and reported

Usage:
    uv run mdlake-quality
"""

import argparse
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import duckdb

LATE_AFTER_MS = 60_000


@dataclass
class CheckResult:
    name: str
    checked: int
    issues: int
    detail: str


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    return con


def scalar(con: duckdb.DuckDBPyConnection, sql: str) -> int:
    value = con.execute(sql).fetchone()[0]
    return int(value or 0)


def run_checks(
    bronze: Path,
    silver: Path,
    quarantine: Path,
    warehouse: Path,
) -> list[CheckResult]:
    con = connect()
    con.execute(f"CREATE VIEW bronze AS SELECT * FROM delta_scan('{bronze}')")
    con.execute(f"CREATE VIEW silver AS SELECT * FROM delta_scan('{silver}')")
    con.execute(f"CREATE VIEW quarantine AS SELECT * FROM delta_scan('{quarantine}')")
    con.execute(f"ATTACH '{warehouse}' AS warehouse (READ_ONLY)")

    results = []

    bronze_rows = scalar(con, "SELECT count(*) FROM bronze")
    results.append(
        CheckResult(
            "bronze_raw_value_present",
            bronze_rows,
            scalar(con, "SELECT count(*) FROM bronze WHERE raw_value IS NULL OR raw_value = ''"),
            "bronze rows whose raw JSON is missing",
        )
    )

    silver_rows = scalar(con, "SELECT count(*) FROM silver")
    results.append(
        CheckResult(
            "silver_required_not_null",
            silver_rows,
            scalar(
                con,
                """
                SELECT count(*) FROM silver
                WHERE symbol IS NULL OR trade_id IS NULL OR price IS NULL OR qty IS NULL
                   OR event_time IS NULL OR replayed_at IS NULL
                """,
            ),
            "silver rows missing a required column",
        )
    )
    results.append(
        CheckResult(
            "silver_unique_trade",
            silver_rows,
            scalar(
                con,
                """
                SELECT count(*) FROM (
                    SELECT symbol, trade_id FROM silver
                    GROUP BY symbol, trade_id HAVING count(*) > 1
                )
                """,
            ),
            "duplicate symbol and trade_id groups in silver",
        )
    )
    results.append(
        CheckResult(
            "silver_positive_price_and_qty",
            silver_rows,
            scalar(
                con,
                "SELECT count(*) FROM silver WHERE price <= 0 OR qty <= 0 OR quote_qty <= 0",
            ),
            "silver rows with a non-positive price or quantity",
        )
    )

    # Read each symbol in the order Kafka stored it. A trade is out of order when its event
    # time is earlier than the previous trade of that symbol. It is late when it is more than
    # 60 seconds behind the latest event time seen so far for that symbol.
    con.execute(
        """
        CREATE VIEW ordered AS
        SELECT
            symbol,
            event_time_ms,
            lag(event_time_ms) OVER (
                PARTITION BY symbol ORDER BY kafka_partition, kafka_offset
            ) AS prev_event_time_ms,
            max(event_time_ms) OVER (
                PARTITION BY symbol ORDER BY kafka_partition, kafka_offset
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ) AS max_event_time_ms
        FROM silver
        """
    )
    results.append(
        CheckResult(
            "silver_event_time_order",
            silver_rows,
            scalar(
                con,
                """
                SELECT count(*) FROM ordered
                WHERE prev_event_time_ms IS NOT NULL AND event_time_ms < prev_event_time_ms
                """,
            ),
            "trades whose event time is earlier than the previous trade of that symbol",
        )
    )
    results.append(
        CheckResult(
            "silver_late_events",
            silver_rows,
            scalar(
                con,
                f"""
                SELECT count(*) FROM ordered
                WHERE max_event_time_ms IS NOT NULL
                  AND event_time_ms < max_event_time_ms - {LATE_AFTER_MS}
                """,
            ),
            "trades more than 60 seconds behind the latest event time already seen",
        )
    )

    gold_rows = scalar(con, "SELECT count(*) FROM warehouse.ohlcv_1m")
    results.append(
        CheckResult(
            "gold_ohlc_bounds",
            gold_rows,
            scalar(
                con,
                """
                SELECT count(*) FROM warehouse.ohlcv_1m
                WHERE low > high
                   OR open < low OR open > high
                   OR close < low OR close > high
                   OR volume <= 0 OR trade_count <= 0
                """,
            ),
            "bars whose open or close sits outside low/high, or whose volume is not positive",
        )
    )
    gold_trades = scalar(con, "SELECT coalesce(sum(trade_count), 0) FROM warehouse.ohlcv_1m")
    results.append(
        CheckResult(
            "gold_trade_count_matches_silver",
            silver_rows,
            abs(gold_trades - silver_rows),
            "absolute difference between silver rows and the sum of gold trade counts",
        )
    )

    quarantine_rows = scalar(con, "SELECT count(*) FROM quarantine")
    reasons = con.execute(
        "SELECT reject_reason, count(*) FROM quarantine GROUP BY 1 ORDER BY 1"
    ).fetchall()
    reason_text = ", ".join(f"{reason}={count}" for reason, count in reasons) or "none"
    results.append(
        CheckResult(
            "quarantine_rows",
            bronze_rows,
            quarantine_rows,
            f"bronze rows rejected by silver; reasons: {reason_text}",
        )
    )
    return results


def format_report(results: list[CheckResult]) -> str:
    lines = [f"{len(results)} checks"]
    for result in results:
        lines.append(
            f"  {result.name}: checked {result.checked:,}, "
            f"issues {result.issues:,} ({result.detail})"
        )
    lines.append(f"issues caught: {sum(result.issues for result in results):,}")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run data-quality checks and write a report.")
    parser.add_argument("--bronze-path", type=Path, default=Path("data/lake/bronze/trades"))
    parser.add_argument("--silver-path", type=Path, default=Path("data/lake/silver/trades"))
    parser.add_argument("--quarantine-path", type=Path, default=Path("data/lake/silver/quarantine"))
    parser.add_argument("--warehouse", type=Path, default=Path("data/warehouse/mdlake.duckdb"))
    parser.add_argument("--report", type=Path, default=Path("data/quality/report.json"))
    args = parser.parse_args()

    for path in (args.bronze_path, args.silver_path, args.quarantine_path, args.warehouse):
        if not path.exists():
            raise SystemExit(f"Missing {path}. Run bronze, silver, and gold first.")

    results = run_checks(args.bronze_path, args.silver_path, args.quarantine_path, args.warehouse)
    print(format_report(results))
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps([asdict(result) for result in results], indent=2) + "\n")
    if any(result.issues for result in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
