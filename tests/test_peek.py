import json

from mdlake.peek import TopicSummary, format_summary


def msg(symbol: str, event_ms: int) -> bytes:
    return json.dumps({"symbol": symbol, "event_time_ms": event_ms}).encode()


def test_summary_counts_symbols_partitions_and_time_range():
    summary = TopicSummary()
    summary.add(0, msg("BTCUSDT", 300), show=2)
    summary.add(0, msg("BTCUSDT", 100), show=2)
    summary.add(2, msg("ETHUSDT", 200), show=2)

    assert summary.messages == 3
    assert summary.per_symbol == {"BTCUSDT": 2, "ETHUSDT": 1}
    assert summary.per_partition == {0: 2, 2: 1}
    assert (summary.min_event_ms, summary.max_event_ms) == (100, 300)
    assert len(summary.samples) == 2


def test_summary_counts_invalid_messages_without_crashing():
    summary = TopicSummary()
    summary.add(0, b"not json", show=0)
    summary.add(0, b'{"symbol": "BTCUSDT"}', show=0)
    assert summary.messages == 2
    assert summary.invalid == 2
    assert "2 not valid trade JSON" in format_summary(summary, "trades.raw")
