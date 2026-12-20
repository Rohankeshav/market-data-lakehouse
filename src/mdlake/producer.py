"""Replay historical trades into a Kafka topic, optionally at (a multiple of) the original pace.

Each trade becomes one JSON message keyed by symbol. Keying by symbol sends every trade of a
symbol to the same partition, and Kafka keeps order within a partition, so consumers see each
symbol's trades in order.

Usage:
    uv run mdlake-produce                      # pinned files, as fast as possible
    uv run mdlake-produce --speed 60           # one hour of market time per minute
    uv run mdlake-produce --limit 10000        # first 10,000 trades only
    uv run mdlake-produce --input BTCUSDT=path/to/trades.csv
"""

import argparse
import json
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from mdlake import settings
from mdlake.source import DEFAULT_DATA_DIR, PINNED_FILES, Trade, merge_by_time, read_trades

SOURCE_NAME = "binance_spot_trades"


class KafkaProducerLike(Protocol):
    """The subset of confluent_kafka.Producer we use, so tests can pass a fake."""

    def produce(self, topic: str, value: bytes, key: bytes, on_delivery: Callable) -> None: ...
    def poll(self, timeout: float) -> int: ...
    def flush(self, timeout: float) -> int: ...


def to_message(trade: Trade, replayed_at_ms: int) -> bytes:
    """Serialize a trade as compact JSON.

    `event_time_ms` is when the trade happened on the exchange; `replayed_at_ms` is when we sent
    it. The gap between them is meaningless for historical data, but `replayed_at_ms` is what
    end-to-end freshness (replay -> gold) will be measured from in M7.
    """
    message = {
        "source": SOURCE_NAME,
        "symbol": trade.symbol,
        "trade_id": trade.trade_id,
        "price": trade.price,
        "qty": trade.qty,
        "quote_qty": trade.quote_qty,
        "event_time_ms": trade.trade_time_ms,
        "is_buyer_maker": trade.is_buyer_maker,
        "is_best_match": trade.is_best_match,
        "replayed_at_ms": replayed_at_ms,
    }
    return json.dumps(message, separators=(",", ":")).encode()


class Pacer:
    """Sleeps so that trades go out with the same spacing they had on the exchange, divided by
    `speed`. speed=1 is real time, speed=60 plays one market hour per minute, and speed<=0
    disables pacing (send as fast as the broker accepts).

    Every trade is scheduled against the first trade's time, not the previous trade's. That way
    small oversleeps don't accumulate into drift over a long replay.
    """

    def __init__(
        self,
        speed: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.speed = speed
        self.clock = clock
        self.sleep = sleep
        self._origin: tuple[float, int] | None = None  # (wall seconds, event ms) of first trade

    def wait_for(self, event_time_ms: int) -> None:
        if self.speed <= 0:
            return
        if self._origin is None:
            self._origin = (self.clock(), event_time_ms)
            return
        origin_wall, origin_event_ms = self._origin
        target = origin_wall + (event_time_ms - origin_event_ms) / 1000 / self.speed
        delay = target - self.clock()
        if delay > 0:
            self.sleep(delay)


@dataclass
class ReplayStats:
    produced: int = 0
    delivered: int = 0
    failed: int = 0
    per_symbol: Counter = field(default_factory=Counter)
    first_event_ms: int | None = None
    last_event_ms: int | None = None
    seconds: float = 0.0
    first_error: str | None = None


def replay(
    trades: Iterable[Trade],
    producer: KafkaProducerLike,
    topic: str,
    speed: float = 0.0,
    limit: int | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    wall_clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    progress_every: int = 0,
) -> ReplayStats:
    """Send `trades` to `topic` and wait until the broker has acknowledged every message."""
    stats = ReplayStats()
    pacer = Pacer(speed, clock, sleep)

    def on_delivery(err, _msg) -> None:
        if err is None:
            stats.delivered += 1
        else:
            stats.failed += 1
            stats.first_error = stats.first_error or str(err)

    started = clock()
    for trade in trades:
        if limit is not None and stats.produced >= limit:
            break
        pacer.wait_for(trade.trade_time_ms)
        value = to_message(trade, wall_clock_ms())
        key = trade.symbol.encode()
        while True:
            try:
                producer.produce(topic, value=value, key=key, on_delivery=on_delivery)
                break
            except BufferError:
                # The client's local queue is full: let it send a batch, then retry.
                producer.poll(0.5)
        # Serves delivery callbacks for messages already acknowledged; never blocks.
        producer.poll(0)

        stats.produced += 1
        stats.per_symbol[trade.symbol] += 1
        if stats.first_event_ms is None:
            stats.first_event_ms = trade.trade_time_ms
        stats.last_event_ms = trade.trade_time_ms
        if progress_every and stats.produced % progress_every == 0:
            print(f"  {stats.produced:,} produced, {stats.delivered:,} acknowledged", flush=True)

    not_delivered = producer.flush(60)
    if not_delivered:
        stats.failed += not_delivered
        stats.first_error = stats.first_error or f"{not_delivered} messages still queued after 60s"
    stats.seconds = clock() - started
    return stats


def make_producer(bootstrap_servers: str):
    from confluent_kafka import Producer

    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "mdlake-producer",
            # Wait for all in-sync replicas, and let the broker drop duplicates caused by
            # client retries (idempotence), so a network blip can't duplicate or reorder a trade.
            "acks": "all",
            "enable.idempotence": True,
            # Wait up to 20 ms to fill a batch, and compress whole batches: far fewer requests
            # and much less disk than one request per 250-byte message.
            "linger.ms": 20,
            "compression.type": "lz4",
        }
    )


def ensure_topic_exists(producer, topic: str) -> None:
    """Fail fast with a useful message instead of hanging when the broker or topic is missing."""
    try:
        metadata = producer.list_topics(timeout=10)
    except Exception as exc:  # confluent_kafka raises KafkaException with a broker-level code
        raise SystemExit(f"Cannot reach Kafka ({exc}). Is `docker compose up -d` running?") from exc
    if topic not in metadata.topics:
        raise SystemExit(
            f"Topic {topic!r} does not exist. `docker compose up -d` creates it "
            "(see the redpanda-init service)."
        )


def parse_input(value: str) -> tuple[str, Path]:
    symbol, sep, path = value.partition("=")
    if not sep or not symbol or not path:
        raise argparse.ArgumentTypeError(f"expected SYMBOL=PATH, got {value!r}")
    return symbol.upper(), Path(path)


def resolve_inputs(inputs: list[tuple[str, Path]], data_dir: Path) -> list[tuple[str, Path]]:
    resolved = inputs or [(p.symbol, data_dir / p.filename) for p in PINNED_FILES]
    missing = [str(path) for _, path in resolved if not path.exists()]
    if missing:
        raise SystemExit(
            f"Missing input files: {', '.join(missing)}. Run `uv run mdlake-download` first."
        )
    return resolved


def format_summary(stats: ReplayStats, topic: str) -> str:
    rate = stats.produced / stats.seconds if stats.seconds else 0.0
    lines = [
        f"Produced {stats.produced:,} messages to {topic!r} in {stats.seconds:.1f}s "
        f"({rate:,.0f} msg/s); acknowledged {stats.delivered:,}, failed {stats.failed:,}",
    ]
    for symbol, count in sorted(stats.per_symbol.items()):
        lines.append(f"  {symbol}: {count:,}")
    if stats.first_event_ms is not None:
        lines.append(f"  event_time_ms range: {stats.first_event_ms} .. {stats.last_event_ms}")
    if stats.first_error:
        lines.append(f"  first error: {stats.first_error}")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay historical trades into Kafka.")
    parser.add_argument(
        "--speed",
        type=float,
        default=0.0,
        help="replay speed as a multiple of real time (1 = real time); 0 = no pacing (default)",
    )
    parser.add_argument("--limit", type=int, default=None, help="stop after this many trades")
    parser.add_argument("--topic", default=settings.trades_topic())
    parser.add_argument("--bootstrap-servers", default=settings.bootstrap_servers())
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument(
        "--input",
        type=parse_input,
        action="append",
        default=[],
        metavar="SYMBOL=PATH",
        help="replay this zip/CSV instead of the pinned files (repeatable)",
    )
    args = parser.parse_args()

    inputs = resolve_inputs(args.input, args.data_dir)
    producer = make_producer(args.bootstrap_servers)
    ensure_topic_exists(producer, args.topic)

    print(f"Replaying {', '.join(s for s, _ in inputs)} -> {args.topic} (speed={args.speed})")
    trades = merge_by_time(read_trades(path, symbol) for symbol, path in inputs)
    stats = replay(
        trades, producer, args.topic, speed=args.speed, limit=args.limit, progress_every=100_000
    )
    print(format_summary(stats, args.topic))
    if stats.failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
