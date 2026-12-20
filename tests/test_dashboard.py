from pathlib import Path

import duckdb

from mdlake.dashboard import load_bars, symbols


def test_dashboard_reads_gold_bars(tmp_path: Path):
    warehouse = tmp_path / "mdlake.duckdb"
    con = duckdb.connect(str(warehouse))
    con.execute(
        """
        CREATE TABLE ohlcv_1m AS
        SELECT * FROM (
            VALUES
                ('BTCUSDT', TIMESTAMP '2024-01-01 00:00:00', 1.0, 2.0, 0.5, 1.5, 3.0, 2),
                ('BTCUSDT', TIMESTAMP '2024-01-01 00:01:00', 1.5, 1.6, 1.4, 1.55, 1.0, 1),
                ('ETHUSDT', TIMESTAMP '2024-01-01 00:00:00', 10.0, 11.0, 9.0, 10.5, 4.0, 3)
        ) AS bars(symbol, bar_start, open, high, low, close, volume, trade_count)
        """
    )
    con.close()

    assert symbols(warehouse) == ["BTCUSDT", "ETHUSDT"]
    bars = load_bars("BTCUSDT", warehouse)
    assert list(bars["trade_count"]) == [2, 1]
    assert float(bars["close"].iloc[0]) == 1.5
