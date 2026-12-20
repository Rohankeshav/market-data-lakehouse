"""The pinned historical data source: Binance spot trade dumps from https://data.binance.vision.

Binance publishes one zip per symbol per day, each holding a single headerless CSV with one row
per trade:

    trade_id, price, qty, quote_qty, time_ms, is_buyer_maker, is_best_match
    3344774379,42283.58000000,0.00069000,29.17567020,1704067200000,True,True

We pin exact files (symbol + date) and their SHA-256 hashes, so every run replays byte-identical
data. Binance switched spot timestamps from milliseconds to microseconds on 2025-01-01; the
pinned 2024 files use milliseconds, and `parse_row` rejects anything that does not look like
milliseconds rather than silently mis-dating it.

Usage:
    uv run mdlake-download [--data-dir data/raw] [--force]
"""

import argparse
import csv
import hashlib
import heapq
import io
import shutil
import urllib.request
import zipfile
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path

BASE_URL = "https://data.binance.vision/data/spot/daily/trades"
DEFAULT_DATA_DIR = Path("data/raw")

# Epoch milliseconds for 2017-01-01 and 2030-01-01. Binance spot trading started in 2017, and a
# microsecond timestamp is about 1000x larger, so anything outside this window is a format error.
MIN_TIME_MS = 1_483_228_800_000
MAX_TIME_MS = 1_893_456_000_000


@dataclass(frozen=True)
class PinnedFile:
    """One daily trades file we depend on, identified by symbol, date and content hash."""

    symbol: str
    date: str  # YYYY-MM-DD
    sha256: str

    @property
    def filename(self) -> str:
        return f"{self.symbol}-trades-{self.date}.zip"

    @property
    def url(self) -> str:
        return f"{BASE_URL}/{self.symbol}/{self.filename}"


# Hashes were checked against the .CHECKSUM file Binance publishes next to each zip.
PINNED_FILES: tuple[PinnedFile, ...] = (
    PinnedFile(
        "BTCUSDT", "2024-01-01", "a312617d895cdae43a58551f05fc9bc6b97285fab2e5d0daf774b4fb61e0a0c0"
    ),
    PinnedFile(
        "ETHUSDT", "2024-01-01", "5cbd575bb0d63dc3e2e1725051ff2a7aa61d714ba39f6fb02e82f048fc8f5849"
    ),
)


@dataclass(frozen=True)
class Trade:
    """One trade, exactly as the exchange reported it.

    Prices and quantities stay as the original decimal strings. Parsing them into floats here
    would round them before they ever reach the lake; the silver layer casts them to DECIMAL.
    """

    symbol: str
    trade_id: int
    price: str
    qty: str
    quote_qty: str
    trade_time_ms: int
    is_buyer_maker: bool
    is_best_match: bool


class ChecksumMismatch(Exception):
    pass


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify(path: Path, expected_sha256: str) -> None:
    actual = sha256_of(path)
    if actual != expected_sha256:
        raise ChecksumMismatch(f"{path}: expected sha256 {expected_sha256}, got {actual}")


def download_file(url: str, destination: Path) -> None:
    """Stream `url` to `destination` via a `.part` file, so an interrupted download never leaves
    a truncated file that looks complete."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    partial = destination.with_suffix(destination.suffix + ".part")
    with urllib.request.urlopen(url, timeout=60) as response, partial.open("wb") as out:
        shutil.copyfileobj(response, out)
    partial.rename(destination)


def download_pinned(data_dir: Path = DEFAULT_DATA_DIR, force: bool = False) -> list[Path]:
    """Download every pinned file that is missing (or all of them with `force`) and verify each
    hash. A file that fails verification is deleted so the next run downloads it again."""
    paths = []
    for pinned in PINNED_FILES:
        path = data_dir / pinned.filename
        if force or not path.exists():
            print(f"Downloading {pinned.url} ...")
            download_file(pinned.url, path)
        try:
            verify(path, pinned.sha256)
        except ChecksumMismatch:
            path.unlink()
            raise
        print(f"{pinned.symbol} {pinned.date}: {path.stat().st_size:,} bytes, sha256 ok -> {path}")
        paths.append(path)
    return paths


def parse_bool(value: str) -> bool:
    if value == "True":
        return True
    if value == "False":
        return False
    raise ValueError(f"expected True or False, got {value!r}")


def parse_row(symbol: str, row: list[str]) -> Trade:
    """Turn one CSV row into a Trade. Raises ValueError on a malformed row, because a replay that
    quietly skips rows would make every row count downstream wrong."""
    if len(row) != 7:
        raise ValueError(f"expected 7 columns, got {len(row)}: {row}")
    trade_id, price, qty, quote_qty, time_ms, is_buyer_maker, is_best_match = row
    trade_time_ms = int(time_ms)
    if not MIN_TIME_MS <= trade_time_ms < MAX_TIME_MS:
        raise ValueError(f"time {trade_time_ms} is not epoch milliseconds (microseconds?)")
    return Trade(
        symbol=symbol,
        trade_id=int(trade_id),
        price=price,
        qty=qty,
        quote_qty=quote_qty,
        trade_time_ms=trade_time_ms,
        is_buyer_maker=parse_bool(is_buyer_maker),
        is_best_match=parse_bool(is_best_match),
    )


def _iter_csv_rows(text: Iterable[str], symbol: str, origin: str) -> Iterator[Trade]:
    for line_number, row in enumerate(csv.reader(text), start=1):
        try:
            yield parse_row(symbol, row)
        except ValueError as exc:
            raise ValueError(f"{origin} line {line_number}: {exc}") from exc


def read_trades(path: Path, symbol: str) -> Iterator[Trade]:
    """Yield trades from a Binance zip (one CSV inside) or a plain CSV, one row at a time.

    Streaming matters: the BTCUSDT CSV is ~80 MB unzipped, and we never need it all in memory.
    """
    if path.suffix == ".zip":
        with zipfile.ZipFile(path) as archive:
            members = archive.namelist()
            if len(members) != 1:
                raise ValueError(f"{path}: expected one CSV in the zip, found {members}")
            with archive.open(members[0]) as raw:
                text = io.TextIOWrapper(raw, encoding="utf-8", newline="")
                yield from _iter_csv_rows(text, symbol, f"{path}:{members[0]}")
    else:
        with path.open(encoding="utf-8", newline="") as text:
            yield from _iter_csv_rows(text, symbol, str(path))


def _require_sorted(trades: Iterator[Trade]) -> Iterator[Trade]:
    previous: Trade | None = None
    for trade in trades:
        if previous and (trade.trade_time_ms, trade.trade_id) < (
            previous.trade_time_ms,
            previous.trade_id,
        ):
            raise ValueError(
                f"{trade.symbol}: trade {trade.trade_id} at {trade.trade_time_ms} comes after "
                f"trade {previous.trade_id} at {previous.trade_time_ms}; input is not sorted"
            )
        previous = trade
        yield trade


def merge_by_time(streams: Iterable[Iterator[Trade]]) -> Iterator[Trade]:
    """Interleave several per-symbol streams into one stream sorted by trade time, the way a live
    multi-symbol feed would deliver them.

    `heapq.merge` assumes every input is already sorted and holds only one pending trade per
    stream, so memory stays constant. Each input is checked as it is read, because an unsorted
    input would silently produce an unsorted merge. Ties are broken by symbol, then trade id, so
    the order is fully deterministic.
    """
    checked = [_require_sorted(iter(stream)) for stream in streams]
    return heapq.merge(*checked, key=lambda t: (t.trade_time_ms, t.symbol, t.trade_id))


def main() -> None:
    parser = argparse.ArgumentParser(description="Download the pinned Binance trade files.")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--force", action="store_true", help="re-download even if cached")
    args = parser.parse_args()
    download_pinned(args.data_dir, force=args.force)


if __name__ == "__main__":
    main()
