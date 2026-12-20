"""Read everything currently in the trades topic and summarize it: a quick check that the
producer worked, without needing Spark yet.

It reads each partition from its first offset up to the end offset it had when we started, so it
always terminates and never commits offsets (it is invisible to real consumer groups).

Usage:
    uv run mdlake-peek                    # summary + first 3 messages
    uv run mdlake-peek --show 10
    uv run mdlake-peek --expect 5000      # exit 1 unless exactly 5000 messages (used in CI)
"""

import argparse
import json
import sys
import uuid
from collections import Counter
from dataclasses import dataclass, field

from mdlake import settings


@dataclass
class TopicSummary:
    messages: int = 0
    invalid: int = 0
    per_symbol: Counter = field(default_factory=Counter)
    per_partition: Counter = field(default_factory=Counter)
    min_event_ms: int | None = None
    max_event_ms: int | None = None
    samples: list[str] = field(default_factory=list)

    def add(self, partition: int, value: bytes, show: int) -> None:
        self.messages += 1
        self.per_partition[partition] += 1
        if len(self.samples) < show:
            self.samples.append(value.decode(errors="replace"))
        try:
            message = json.loads(value)
            symbol = message["symbol"]
            event_ms = int(message["event_time_ms"])
        except (ValueError, KeyError, TypeError):
            self.invalid += 1
            return
        self.per_symbol[symbol] += 1
        self.min_event_ms = (
            event_ms if self.min_event_ms is None else min(self.min_event_ms, event_ms)
        )
        self.max_event_ms = (
            event_ms if self.max_event_ms is None else max(self.max_event_ms, event_ms)
        )


def read_topic(bootstrap_servers: str, topic: str, show: int) -> TopicSummary:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"mdlake-peek-{uuid.uuid4()}",  # required by the client; never committed
            "enable.auto.commit": False,
        }
    )
    summary = TopicSummary()
    try:
        metadata = consumer.list_topics(topic, timeout=10)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            raise SystemExit(f"Topic {topic!r} not found. Is `docker compose up -d` running?")

        # Snapshot each partition's [low, high) offset range, then read exactly that range.
        assignments = []
        end_offsets = {}
        for partition in topic_metadata.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
            if high > low:
                assignments.append(TopicPartition(topic, partition, low))
                end_offsets[partition] = high
        consumer.assign(assignments)

        empty_polls = 0
        while end_offsets:
            msg = consumer.poll(5.0)
            if msg is None:
                # The end offset can sit past the last readable message (e.g. a transaction
                # marker), so give up after 15 quiet seconds rather than waiting forever.
                empty_polls += 1
                if empty_polls >= 3:
                    break
                continue
            empty_polls = 0
            if msg.error():
                raise SystemExit(f"Consumer error: {msg.error()}")
            summary.add(msg.partition(), msg.value(), show)
            if msg.offset() + 1 >= end_offsets.get(msg.partition(), 0):
                end_offsets.pop(msg.partition(), None)
    finally:
        consumer.close()
    return summary


def format_summary(summary: TopicSummary, topic: str) -> str:
    lines = [f"{topic}: {summary.messages:,} messages ({summary.invalid:,} not valid trade JSON)"]
    for symbol, count in sorted(summary.per_symbol.items()):
        lines.append(f"  symbol {symbol}: {count:,}")
    for partition, count in sorted(summary.per_partition.items()):
        lines.append(f"  partition {partition}: {count:,}")
    if summary.min_event_ms is not None:
        lines.append(f"  event_time_ms range: {summary.min_event_ms} .. {summary.max_event_ms}")
    if summary.samples:
        lines.append("  first messages:")
        lines.extend(f"    {sample}" for sample in summary.samples)
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Summarize the messages in the trades topic.")
    parser.add_argument("--topic", default=settings.trades_topic())
    parser.add_argument("--bootstrap-servers", default=settings.bootstrap_servers())
    parser.add_argument("--show", type=int, default=3, help="print this many raw messages")
    parser.add_argument("--expect", type=int, default=None, help="exit 1 unless exactly N messages")
    args = parser.parse_args()

    summary = read_topic(args.bootstrap_servers, args.topic, args.show)
    print(format_summary(summary, args.topic))
    if args.expect is not None and summary.messages != args.expect:
        print(f"Expected {args.expect:,} messages, found {summary.messages:,}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
