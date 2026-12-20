import argparse
import json

import pytest

from mdlake.producer import Pacer, parse_input, replay, resolve_inputs, to_message
from mdlake.source import Trade, merge_by_time, read_trades


def trade(trade_id: int, time_ms: int, symbol: str = "BTCUSDT") -> Trade:
    return Trade(
        symbol, trade_id, "42283.58000000", "0.00069000", "29.17567020", time_ms, True, True
    )


class FakeClock:
    def __init__(self):
        self.now = 1000.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class FakeProducer:
    """Records messages and acknowledges them on the next poll/flush, like the real client."""

    def __init__(self, fail_keys=(), full_every=0, stuck=0):
        self.sent: list[tuple[str, bytes, bytes]] = []
        self.pending = []
        self.fail_keys = set(fail_keys)
        self.full_every = full_every
        self.stuck = stuck
        self.calls = 0

    def produce(self, topic, value, key, on_delivery):
        self.calls += 1
        if self.full_every and self.calls % self.full_every == 0:
            raise BufferError("queue full")
        self.sent.append((topic, key, value))
        self.pending.append((key, on_delivery))

    def poll(self, timeout):
        served = len(self.pending)
        for key, callback in self.pending:
            callback("broker said no" if key in self.fail_keys else None, None)
        self.pending = []
        return served

    def flush(self, timeout):
        self.poll(timeout)
        return self.stuck


def test_to_message_is_compact_json_with_exact_decimal_strings():
    raw = to_message(trade(1, 1704067200000), replayed_at_ms=1766000000000)
    assert b" " not in raw
    assert json.loads(raw) == {
        "source": "binance_spot_trades",
        "symbol": "BTCUSDT",
        "trade_id": 1,
        "price": "42283.58000000",
        "qty": "0.00069000",
        "quote_qty": "29.17567020",
        "event_time_ms": 1704067200000,
        "is_buyer_maker": True,
        "is_best_match": True,
        "replayed_at_ms": 1766000000000,
    }


def test_pacer_disabled_never_sleeps():
    clock = FakeClock()
    pacer = Pacer(0, clock, clock.sleep)
    for t in (0, 5_000, 60_000):
        pacer.wait_for(t)
    assert clock.sleeps == []


def test_pacer_scales_event_gaps_by_speed():
    clock = FakeClock()
    pacer = Pacer(10, clock, clock.sleep)
    pacer.wait_for(0)  # first trade goes immediately
    pacer.wait_for(1_000)  # 1 s of market time at 10x = 0.1 s
    pacer.wait_for(1_000)  # same timestamp: no wait
    pacer.wait_for(3_000)  # 2 s more = 0.2 s
    assert clock.sleeps == pytest.approx([0.1, 0.2])


def test_pacer_does_not_accumulate_drift():
    clock = FakeClock()
    pacer = Pacer(1, clock, clock.sleep)
    pacer.wait_for(0)
    clock.now += 0.5  # sending took 0.5 s of wall time
    pacer.wait_for(1_000)  # due 1 s after start, so only 0.5 s left to wait
    assert clock.sleeps == pytest.approx([0.5])


def test_replay_sends_every_trade_keyed_by_symbol(btc_sample, eth_sample):
    producer = FakeProducer()
    trades = merge_by_time([read_trades(btc_sample, "BTCUSDT"), read_trades(eth_sample, "ETHUSDT")])
    stats = replay(trades, producer, "trades.raw", wall_clock_ms=lambda: 42)

    assert stats.produced == stats.delivered == 35
    assert stats.failed == 0
    assert stats.per_symbol == {"BTCUSDT": 20, "ETHUSDT": 15}
    assert {topic for topic, _, _ in producer.sent} == {"trades.raw"}
    for _, key, value in producer.sent:
        message = json.loads(value)
        assert key == message["symbol"].encode()
        assert message["replayed_at_ms"] == 42
    times = [json.loads(v)["event_time_ms"] for _, _, v in producer.sent]
    assert times == sorted(times)
    assert (stats.first_event_ms, stats.last_event_ms) == (times[0], times[-1])


def test_replay_respects_limit():
    producer = FakeProducer()
    stats = replay((trade(i, 1704067200000 + i) for i in range(100)), producer, "t", limit=7)
    assert stats.produced == 7
    assert len(producer.sent) == 7


def test_replay_retries_when_the_local_queue_is_full():
    producer = FakeProducer(full_every=3)
    stats = replay([trade(i, 1704067200000 + i) for i in range(10)], producer, "t")
    assert stats.produced == stats.delivered == 10
    assert [json.loads(v)["trade_id"] for _, _, v in producer.sent] == list(range(10))


def test_replay_counts_delivery_failures_and_unflushed_messages():
    producer = FakeProducer(fail_keys={b"ETHUSDT"}, stuck=2)
    trades = [trade(1, 1704067200000), trade(2, 1704067200001, "ETHUSDT")]
    stats = replay(trades, producer, "t")
    assert stats.delivered == 1
    assert stats.failed == 1 + 2
    assert stats.first_error == "broker said no"


def test_parse_input():
    assert parse_input("btcusdt=data/x.csv")[0] == "BTCUSDT"
    with pytest.raises(argparse.ArgumentTypeError):
        parse_input("data/x.csv")


def test_resolve_inputs_explains_how_to_download(tmp_path):
    with pytest.raises(SystemExit, match="mdlake-download"):
        resolve_inputs([], tmp_path)
