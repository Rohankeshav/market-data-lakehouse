"""Collect measured pipeline numbers and write data/measurements/report.json.

The command reports only what it observes on this run: table sizes, row counts, a freshness
sample, and a before/after timing of a silver scan before and after partitioning by symbol
and compacting. It does not invent or round the stored values.

Freshness here is the delay from `replayed_at` to the moment this command reads gold. That
includes time the tables sat idle after the last gold build. It is not the exchange event
time, which is in 2024.

Usage:
    uv run mdlake-measure
"""

import argparse
import json
import time
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[2]


def dir_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def parquet_files(path: Path) -> int:
    return sum(1 for p in path.rglob("*.parquet") if p.is_file())


def percentile(values: list[float], pct: float) -> float:
    """Nearest-rank percentile. `pct` is 0-100."""
    if not values:
        raise ValueError("no values")
    ordered = sorted(values)
    rank = max(1, round(pct / 100 * len(ordered)))
    return ordered[rank - 1]


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    return con


def timed_query(con: duckdb.DuckDBPyConnection, sql: str) -> tuple[float, int]:
    started = time.perf_counter()
    rows = con.execute(sql).fetchall()
    return time.perf_counter() - started, len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure lake sizes, freshness, and scan time.")
    parser.add_argument("--report", type=Path, default=REPO_ROOT / "data/measurements/report.json")
    args = parser.parse_args()

    bronze = REPO_ROOT / "data/lake/bronze/trades"
    silver = REPO_ROOT / "data/lake/silver/trades"
    warehouse = REPO_ROOT / "data/warehouse/mdlake.duckdb"
    raw = REPO_ROOT / "data/raw"
    for path in (bronze, silver, warehouse):
        if not path.exists():
            raise SystemExit(f"Missing {path}. Build the lake before measuring.")

    con = connect()
    bronze_rows = con.execute(f"SELECT count(*) FROM delta_scan('{bronze}')").fetchone()[0]
    silver_rows = con.execute(f"SELECT count(*) FROM delta_scan('{silver}')").fetchone()[0]
    con.execute(f"ATTACH '{warehouse}' AS warehouse (READ_ONLY)")
    gold_rows = con.execute("SELECT count(*) FROM warehouse.ohlcv_1m").fetchone()[0]

    # Freshness: seconds from each silver trade's replay time to now. Gold is already built,
    # so this is age since replay, observed at measurement time.
    now_ms = int(time.time() * 1000)
    replayed = [
        row[0]
        for row in con.execute(f"SELECT replayed_at_ms FROM delta_scan('{silver}')").fetchall()
    ]
    ages_s = [(now_ms - value) / 1000 for value in replayed]

    scan_sql = f"""
        SELECT symbol, count(*), sum(qty)
        FROM delta_scan('{silver}')
        GROUP BY symbol
    """
    before_s, _ = timed_query(con, scan_sql)
    before_files = parquet_files(silver)

    partitioned = REPO_ROOT / "data/measurements/silver_by_symbol"
    partitioned.parent.mkdir(parents=True, exist_ok=True)
    if partitioned.exists():
        for child in partitioned.rglob("*"):
            if child.is_file():
                child.unlink()
    con.execute(
        f"""
        COPY (SELECT * FROM delta_scan('{silver}'))
        TO '{partitioned}' (FORMAT parquet, PARTITION_BY (symbol), OVERWRITE_OR_IGNORE true)
        """
    )
    after_sql = f"""
        SELECT symbol, count(*), sum(qty)
        FROM read_parquet('{partitioned}/**/*.parquet', hive_partitioning = true)
        GROUP BY symbol
    """
    after_s, _ = timed_query(con, after_sql)

    raw_bytes = dir_bytes(raw)
    report = {
        "raw_zip_bytes": raw_bytes,
        "bronze_rows": bronze_rows,
        "bronze_bytes": dir_bytes(bronze),
        "silver_rows": silver_rows,
        "silver_bytes": dir_bytes(silver),
        "gold_bars": gold_rows,
        "warehouse_bytes": dir_bytes(warehouse),
        "freshness_seconds_p50": percentile(ages_s, 50),
        "freshness_seconds_p95": percentile(ages_s, 95),
        "freshness_seconds_max": max(ages_s),
        "freshness_note": (
            "Seconds from replayed_at to this measurement. The tables were built earlier, "
            "so this is age since replay, not the duration of the gold build."
        ),
        "silver_scan_seconds_before": before_s,
        "silver_parquet_files_before": before_files,
        "silver_scan_seconds_after_partition_by_symbol": after_s,
        "silver_parquet_files_after": parquet_files(partitioned),
        "silver_scan_median_note": "Each scan timing is one run, not an average.",
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
