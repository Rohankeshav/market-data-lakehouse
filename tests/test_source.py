import hashlib
import re
import zipfile

import pytest

from mdlake import source
from mdlake.source import (
    PINNED_FILES,
    ChecksumMismatch,
    Trade,
    merge_by_time,
    parse_row,
    read_trades,
)

ROW = ["3344774379", "42283.58000000", "0.00069000", "29.17567020", "1704067200000", "True", "True"]


def trade(symbol: str, trade_id: int, time_ms: int) -> Trade:
    return Trade(symbol, trade_id, "1.0", "1.0", "1.0", time_ms, False, True)


def test_parse_row_keeps_decimal_strings_and_types_the_rest():
    t = parse_row("BTCUSDT", ROW)
    assert t == Trade(
        symbol="BTCUSDT",
        trade_id=3344774379,
        price="42283.58000000",
        qty="0.00069000",
        quote_qty="29.17567020",
        trade_time_ms=1704067200000,
        is_buyer_maker=True,
        is_best_match=True,
    )


def test_parse_row_rejects_microsecond_timestamps():
    with pytest.raises(ValueError, match="microseconds"):
        parse_row("BTCUSDT", ROW[:4] + ["1704067200000000"] + ROW[5:])


@pytest.mark.parametrize(
    "row",
    [
        ROW[:6],  # missing a column
        ROW[:5] + ["true", "True"],  # lower-case bool
        ["abc"] + ROW[1:],  # non-numeric id
    ],
)
def test_parse_row_rejects_malformed_rows(row):
    with pytest.raises(ValueError):
        parse_row("BTCUSDT", row)


def test_read_trades_from_csv(btc_sample):
    trades = list(read_trades(btc_sample, "BTCUSDT"))
    assert len(trades) == 20
    assert trades[0].trade_id == 1000
    assert {t.symbol for t in trades} == {"BTCUSDT"}


def test_read_trades_from_zip_matches_csv(tmp_path, btc_sample):
    archive = tmp_path / "BTCUSDT-trades-sample.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.write(btc_sample, arcname=btc_sample.name)
    assert list(read_trades(archive, "BTCUSDT")) == list(read_trades(btc_sample, "BTCUSDT"))


def test_read_trades_rejects_zip_with_several_files(tmp_path):
    archive = tmp_path / "bad.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr("a.csv", "")
        zf.writestr("b.csv", "")
    with pytest.raises(ValueError, match="expected one CSV"):
        list(read_trades(archive, "BTCUSDT"))


def test_read_trades_reports_the_bad_line(tmp_path):
    path = tmp_path / "trades.csv"
    path.write_text(",".join(ROW) + "\nnot,a,trade\n")
    with pytest.raises(ValueError, match=r"line 2"):
        list(read_trades(path, "BTCUSDT"))


def test_merge_by_time_interleaves_and_breaks_ties_deterministically():
    btc = [trade("BTCUSDT", 1, 100), trade("BTCUSDT", 2, 300)]
    eth = [trade("ETHUSDT", 7, 100), trade("ETHUSDT", 8, 200)]
    merged = [(t.symbol, t.trade_id) for t in merge_by_time([iter(eth), iter(btc)])]
    assert merged == [("BTCUSDT", 1), ("ETHUSDT", 7), ("ETHUSDT", 8), ("BTCUSDT", 2)]


def test_merge_by_time_rejects_unsorted_input():
    unsorted = [trade("BTCUSDT", 1, 200), trade("BTCUSDT", 2, 100)]
    with pytest.raises(ValueError, match="not sorted"):
        list(merge_by_time([iter(unsorted)]))


def test_merge_of_fixtures_is_time_ordered(btc_sample, eth_sample):
    merged = list(
        merge_by_time([read_trades(btc_sample, "BTCUSDT"), read_trades(eth_sample, "ETHUSDT")])
    )
    assert len(merged) == 35
    times = [t.trade_time_ms for t in merged]
    assert times == sorted(times)


def test_pinned_files_are_specific_days_with_sha256():
    assert {p.symbol for p in PINNED_FILES} == {"BTCUSDT", "ETHUSDT"}
    for pinned in PINNED_FILES:
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", pinned.date)
        assert re.fullmatch(r"[0-9a-f]{64}", pinned.sha256)
        assert pinned.url.startswith("https://data.binance.vision/data/spot/daily/trades/")
        assert pinned.url.endswith(f"/{pinned.symbol}/{pinned.symbol}-trades-{pinned.date}.zip")


def test_download_pinned_verifies_and_deletes_bad_files(tmp_path, monkeypatch):
    content = b"pretend zip"
    good = source.PinnedFile("BTCUSDT", "2024-01-01", hashlib.sha256(content).hexdigest())
    bad = source.PinnedFile("ETHUSDT", "2024-01-01", "0" * 64)

    def fake_download(url, destination):
        destination.write_bytes(content)

    monkeypatch.setattr(source, "download_file", fake_download)

    monkeypatch.setattr(source, "PINNED_FILES", (good,))
    assert source.download_pinned(tmp_path) == [tmp_path / good.filename]

    monkeypatch.setattr(source, "PINNED_FILES", (bad,))
    with pytest.raises(ChecksumMismatch):
        source.download_pinned(tmp_path)
    assert not (tmp_path / bad.filename).exists()
