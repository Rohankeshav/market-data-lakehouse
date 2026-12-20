"""Streamlit dashboard over the gold bars and the quality report.

Usage:
    uv run mdlake-dashboard
    # then open http://localhost:8501
"""

import json
import sys
from pathlib import Path

import duckdb
import streamlit as st

REPO_ROOT = Path(__file__).resolve().parents[2]
WAREHOUSE = REPO_ROOT / "data/warehouse/mdlake.duckdb"
QUALITY_REPORT = REPO_ROOT / "data/quality/report.json"


def load_bars(symbol: str, warehouse: Path = WAREHOUSE):
    con = duckdb.connect(str(warehouse), read_only=True)
    try:
        return con.execute(
            """
            SELECT bar_start, open, high, low, close, volume, trade_count
            FROM ohlcv_1m
            WHERE symbol = ?
            ORDER BY bar_start
            """,
            [symbol],
        ).df()
    finally:
        con.close()


def symbols(warehouse: Path = WAREHOUSE) -> list[str]:
    con = duckdb.connect(str(warehouse), read_only=True)
    try:
        rows = con.execute("SELECT DISTINCT symbol FROM ohlcv_1m ORDER BY symbol").fetchall()
    finally:
        con.close()
    return [row[0] for row in rows]


def render() -> None:
    st.set_page_config(page_title="Market-data lakehouse", layout="wide")
    st.title("Market-data lakehouse")
    st.caption("One-minute bars built from the pinned Binance replay.")

    if not WAREHOUSE.exists():
        st.error("Gold warehouse is missing. Run bronze, silver, and gold first.")
        st.stop()

    available = symbols()
    symbol = st.selectbox("Symbol", available)
    bars = load_bars(symbol)
    left, right = st.columns(2)
    left.metric("Bars", f"{len(bars):,}")
    right.metric("Trades in these bars", f"{int(bars['trade_count'].sum()):,}")

    chart = bars.set_index("bar_start")
    st.subheader("Close")
    st.line_chart(chart["close"])
    st.subheader("Volume")
    st.bar_chart(chart["volume"])
    st.subheader("Latest bars")
    st.dataframe(bars.tail(20), width="stretch")

    if QUALITY_REPORT.exists():
        st.subheader("Quality report")
        st.json(json.loads(QUALITY_REPORT.read_text()))
    else:
        st.info("No quality report yet. Run `uv run mdlake-quality`.")


def main() -> None:
    from streamlit.web import cli as stcli

    sys.argv = [
        "streamlit",
        "run",
        str(Path(__file__).resolve()),
        "--server.headless",
        "true",
        *sys.argv[1:],
    ]
    raise SystemExit(stcli.main())


if __name__ == "__main__":
    render()
