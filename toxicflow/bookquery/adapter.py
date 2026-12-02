"""Build events / trades / valid_intervals tables straight from raw recordings.

A stand-in until BookQuery reads the event log's Parquet output (M4). It produces
tables in the shape BookQuery.load expects:

    tables = build_tables(l3_paths, public_paths, symbol="BTC/USD")
    bq = BookQuery.load(tables.events, tables.trades, tables.valid_intervals,
                        pair=tables.pair, depth=tables.depth)

Validity comes from toxicflow.validity (DECISIONS.md D1 to D4), the one
implementation: an item becomes an event row only if its message lies inside a
valid L3 interval, and valid_intervals is that table's L3 rows for the symbol,
in both clocks. This module decides nothing about validity. It does check that
every trusted item reproduces Kraken's checksum in its own integer book, and
raises if one does not, which would mean the two books disagree.
"""

import logging
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from toxicflow.conventions import GAP_S, S
from toxicflow.execsim.reader import KIND_META, KIND_MSG, RecordingReader
from toxicflow.kraken.book import PairInfo
from toxicflow.kraken.recorder import read_recording
from toxicflow.validity import L3, Validity

from .book import ASK, BID, EVENT_CODES, SIDE_NAMES, SNAPSHOT, Book
from .units import decimal_to_ticks, parse_iso_ns

log = logging.getLogger(__name__)

EVENT_COLUMNS = ["seq", "msg_id", "ts_exchange", "ts_recv", "symbol", "order_id", "side",
                 "price_ticks", "qty_lots", "event"]
TRADE_COLUMNS = ["trade_id", "ts_exchange", "ts_recv", "symbol", "side", "price_ticks", "qty_lots", "ord_type"]
INTERVAL_COLUMNS = ["symbol", "start_exchange", "end_exchange", "start_recv", "end_recv", "end_reason"]


@dataclass
class Tables:
    """events: one row per L3 order event while the book was in sync
        (snapshot orders included as event="snapshot"), in message order.
        `seq` is the global tie-breaker, `msg_id` groups events of one message.
    trades: one row per trade; `side` is the aggressor (taker) side.
    valid_intervals: [start, end] inclusive, in ns, for both clocks.
    """

    events: pd.DataFrame
    trades: pd.DataFrame
    valid_intervals: pd.DataFrame
    pair: PairInfo
    depth: int
    stats: Counter = field(default_factory=Counter)


def build_tables(
    l3_paths: Iterable[Path | str],
    public_paths: Iterable[Path | str] = (),
    *,
    symbol: str,
    gap_s: float = GAP_S,
    validity: Validity | None = None,
) -> Tables:
    """Replay L3 (and optionally public trade) recordings into tables. Files are read in name (= time)
    order. `validity` is the table for these recordings (built from them when None)."""
    l3_paths = sorted((Path(p) for p in l3_paths), key=lambda p: p.name)
    gap_ns = int(gap_s * S)
    if validity is None:
        validity = Validity.from_files(l3_paths, symbols=[symbol], gap_ns=gap_ns)
    events: list[tuple] = []
    stats: Counter = Counter()
    pair: PairInfo | None = None
    depth: int | None = None
    book: Book | None = None
    seq = msg_id = 0
    for rec in RecordingReader(files=l3_paths, symbols=[symbol], gap_ns=gap_ns):
        if rec.kind == KIND_META:
            info = rec.payload["pairs"].get(symbol)
            if info is None:
                raise ValueError(f"{symbol} not recorded in {rec.file}")
            new_pair = PairInfo(symbol, int(info["price_precision"]), int(info["qty_precision"]))
            if pair is not None and (new_pair != pair or rec.payload["depth"] != depth):
                raise ValueError(f"{rec.file}: precision/depth changed mid-dataset")
            pair, depth = new_pair, int(rec.payload["depth"])
            continue
        payload = rec.payload
        if rec.kind != KIND_MSG or payload.get("channel") != "level3" or payload.get("type") not in (
                "snapshot", "update"):
            continue
        msg_type = payload["type"]
        pos = rec.pos
        for item in payload["data"]:
            if item["symbol"] != symbol:
                continue
            if validity.item_interval(L3, symbol, pos) is None:
                stats["untrusted_items"] += 1
                continue
            assert pair is not None and depth is not None, "message before meta line"
            if msg_type == "snapshot":
                book = Book(pair, depth)  # the interval's first item, or a continuous resync (D4)
            ts = parse_iso_ns(item["timestamp"])
            rows = []
            for side, name in ((BID, "bids"), (ASK, "asks")):
                for ev in item.get(name, ()):
                    code = SNAPSHOT if msg_type == "snapshot" else EVENT_CODES[ev["event"]]
                    price = decimal_to_ticks(ev["limit_price"], pair.price_precision)
                    qty = decimal_to_ticks(ev["order_qty"], pair.qty_precision)
                    book.apply(code, side, ev["order_id"], price, qty)
                    rows.append((ev["order_id"], SIDE_NAMES[side], price, qty,
                                 "snapshot" if code == SNAPSHOT else ev["event"]))
            book.truncate()
            if book.checksum() != item["checksum"]:  # the table and this book disagree: a bug
                raise RuntimeError(f"{symbol} item at {rec.file.name}:{rec.line_no} is trusted but fails its "
                                   "checksum in the integer book")
            for oid, side_name, price, qty, ev_name in rows:
                events.append((seq, msg_id, ts, rec.recv_ns, symbol, oid, side_name, price, qty, ev_name))
                seq += 1
            msg_id += 1
    if pair is None or depth is None:
        raise ValueError("no L3 recordings found")

    events_df = pd.DataFrame(events, columns=EVENT_COLUMNS).astype(
        {"seq": "int64", "msg_id": "int64", "ts_exchange": "int64", "ts_recv": "int64",
         "price_ticks": "int64", "qty_lots": "int64"})
    iv = validity.intervals(L3, symbol)
    intervals_df = pd.DataFrame({
        "symbol": iv["symbol"], "start_exchange": iv["start_ns"], "end_exchange": iv["end_ns"],
        "start_recv": iv["start_recv_ns"], "end_recv": iv["end_recv_ns"], "end_reason": iv["end_reason"],
    }, columns=INTERVAL_COLUMNS)
    trades_df = _read_trades(public_paths, symbol, pair)
    cov = validity.coverage.get("feeds", {}).get(L3, {}).get(symbol, {})
    for key in ("checksum_ok", "checksum_fail", "snapshots", "skipped_unsynced", "ts_backwards",
                "resyncs_continuous", "resyncs_breaking"):
        stats[key] = cov.get(key, 0)
    stats["gaps"] = validity.coverage.get("streams", {}).get("l3", {}).get("gaps", 0)
    stats["events"] = len(events_df)
    stats["trades"] = len(trades_df)
    return Tables(events_df, trades_df, intervals_df, pair, depth, stats)


def _read_trades(paths: Iterable[Path | str], symbol: str, pair: PairInfo) -> pd.DataFrame:
    rows: dict[int, tuple] = {}  # trade_id -> row; the subscribe snapshot repeats recent trades
    for path in sorted(Path(p) for p in paths):
        for recv, kind, payload in read_recording(path):
            if kind != "msg" or payload.get("channel") != "trade":
                continue
            for t in payload["data"]:
                if t["symbol"] != symbol or t["trade_id"] in rows:
                    continue
                rows[t["trade_id"]] = (
                    t["trade_id"], parse_iso_ns(t["timestamp"]), recv, symbol, t["side"],
                    decimal_to_ticks(t["price"], pair.price_precision),
                    decimal_to_ticks(t["qty"], pair.qty_precision), t.get("ord_type"),
                )
    df = pd.DataFrame(sorted(rows.values()), columns=TRADE_COLUMNS)
    return df.astype({"trade_id": "int64", "ts_exchange": "int64", "ts_recv": "int64",
                      "price_ticks": "int64", "qty_lots": "int64"})
