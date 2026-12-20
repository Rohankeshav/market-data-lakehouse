import duckdb

from mdlake.quality import CheckResult, format_report


def test_format_report_counts_checks_and_issues():
    results = [
        CheckResult("silver_unique_trade", 3, 1, "duplicate groups"),
        CheckResult("gold_ohlc_bounds", 2, 0, "bad bars"),
    ]
    text = format_report(results)
    assert "2 checks" in text
    assert "issues caught: 1" in text
    assert "silver_unique_trade: checked 3, issues 1" in text


def test_order_and_late_checks_catch_planted_rows():
    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE silver AS SELECT * FROM (VALUES
            ('BTCUSDT', 0, 0, 1_000_000),
            ('BTCUSDT', 0, 1, 1_000_500),
            ('BTCUSDT', 0, 2, 900_000),
            ('BTCUSDT', 0, 3, 1_200_000)
        ) AS t(symbol, kafka_partition, kafka_offset, event_time_ms)
        """
    )
    out_of_order = con.execute(
        """
        SELECT count(*) FROM (
            SELECT
                event_time_ms,
                lag(event_time_ms) OVER (
                    PARTITION BY symbol ORDER BY kafka_partition, kafka_offset
                ) AS prev_event_time_ms
            FROM silver
        )
        WHERE prev_event_time_ms IS NOT NULL AND event_time_ms < prev_event_time_ms
        """
    ).fetchone()[0]
    late = con.execute(
        """
        SELECT count(*) FROM (
            SELECT
                event_time_ms,
                max(event_time_ms) OVER (
                    PARTITION BY symbol ORDER BY kafka_partition, kafka_offset
                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                ) AS max_event_time_ms
            FROM silver
        )
        WHERE max_event_time_ms IS NOT NULL AND event_time_ms < max_event_time_ms - 60000
        """
    ).fetchone()[0]
    # Offset 2 goes backwards, and it is also more than 60 seconds behind the max so far.
    assert out_of_order == 1
    assert late == 1
