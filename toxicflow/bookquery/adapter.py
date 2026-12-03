"""Load BookQuery from the pipeline's tables: the event log (stage `eventlog`) and validity (stage `validity`).

    books = Books.from_dirs()                  # data/derived/eventlog + data/derived/validity
    bq = books["BTC/USD"]                      # BookQuery, built on first use
    bq = load("ETH/USD")                       # one symbol

This is the only way BookQuery gets data: no raw-JSON path. Rows are the event log's valid rows
(inside a valid L3 interval), in its stored order (msg_id, in_msg_idx); intervals are the validity
table's L3 rows for the symbol, in both clocks.
"""

import json
from collections.abc import Iterator, Mapping
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from toxicflow.kraken.book import PairInfo
from toxicflow.kraken.config import DATA_DIR
from toxicflow.validity import L3, TABLE_FILE

from .query import BookQuery

EVENTLOG_DIR = DATA_DIR / "derived" / "eventlog"
VALIDITY_DIR = DATA_DIR / "derived" / "validity"

_EVENT_COLUMNS = ["msg_id", "in_msg_idx", "exchange_ts_ns", "recv_ns", "event", "order_id", "side",
                  "price_ticks", "qty_lots"]
_TRADE_COLUMNS = ["trade_id", "exchange_ts_ns", "recv_ns", "taker_side", "maker_side", "price_ticks", "qty_lots",
                  "price", "qty", "ord_type", "matched_qty_lots", "hidden_liquidity", "l3_valid", "feed_valid"]


def read_meta(eventlog_dir: Path | str = EVENTLOG_DIR) -> dict:
    """{"depth": int, "pairs": {symbol: {"price_precision", "qty_precision"}}} as recorded."""
    return json.loads((Path(eventlog_dir) / "summary.json").read_text())["meta"]


def read_events(symbol: str, eventlog_dir: Path | str = EVENTLOG_DIR) -> pd.DataFrame:
    """Valid event rows of one symbol, in stored order, with BookQuery's column names."""
    t = pq.read_table(Path(eventlog_dir) / "events.parquet", columns=_EVENT_COLUMNS,
                      filters=[("symbol", "==", symbol), ("valid", "==", True)])
    return _events_frame(t.to_pandas())


def _events_frame(df: pd.DataFrame) -> pd.DataFrame:
    df = df[_EVENT_COLUMNS].rename(columns={"exchange_ts_ns": "ts_exchange", "recv_ns": "ts_recv"})
    df = df.reset_index(drop=True)
    df["seq"] = np.arange(len(df), dtype=np.int64)
    return df


def read_trades(symbol: str, eventlog_dir: Path | str = EVENTLOG_DIR) -> pd.DataFrame:
    """Every trade of one symbol; `side` is the taker's (+1 buy / -1 sell)."""
    t = pq.read_table(Path(eventlog_dir) / "trades.parquet", columns=_TRADE_COLUMNS,
                      filters=[("symbol", "==", symbol)])
    df = t.to_pandas().rename(columns={"exchange_ts_ns": "ts_exchange", "recv_ns": "ts_recv"})
    df["side"] = df["taker_side"]
    return df


def read_intervals(symbol: str, validity_dir: Path | str = VALIDITY_DIR) -> pd.DataFrame:
    """The symbol's valid L3 intervals, inclusive, in both clocks."""
    return _intervals_frame(pq.read_table(Path(validity_dir) / TABLE_FILE).to_pandas(), symbol)


def _intervals_frame(t: pd.DataFrame, symbol: str) -> pd.DataFrame:
    t = t[(t["feed"] == L3) & (t["symbol"] == symbol)].sort_values("start_ns")
    return pd.DataFrame({
        "symbol": t["symbol"], "start_exchange": t["start_ns"], "end_exchange": t["end_ns"],
        "start_recv": t["start_recv_ns"], "end_recv": t["end_recv_ns"], "end_reason": t["end_reason"],
    }).reset_index(drop=True)


def load(symbol: str, eventlog_dir: Path | str = EVENTLOG_DIR, validity_dir: Path | str = VALIDITY_DIR,
         **kw) -> BookQuery:
    """BookQuery for one symbol from the stored tables; `kw` goes to BookQuery.load (clock, checkpoint_every,
    cache_dir, strict)."""
    meta = read_meta(eventlog_dir)
    p = meta["pairs"][symbol]
    pair = PairInfo(symbol, int(p["price_precision"]), int(p["qty_precision"]))
    return BookQuery.load(read_events(symbol, eventlog_dir), read_trades(symbol, eventlog_dir),
                          read_intervals(symbol, validity_dir), pair=pair, symbol=None, depth=int(meta["depth"]), **kw)


def from_tables(symbol: str, events, validity, meta: dict, **kw) -> BookQuery:
    """BookQuery from an event log built in memory (kraken.eventlog.build(...)["events"], a pyarrow Table or
    DataFrame) and a Validity object: the same rows and intervals load() reads from disk."""
    ev = events.to_pandas() if hasattr(events, "to_pandas") else events
    ev = ev[(ev["symbol"] == symbol) & ev["valid"]]
    p = meta["pairs"][symbol]
    pair = PairInfo(symbol, int(p["price_precision"]), int(p["qty_precision"]))
    return BookQuery.load(_events_frame(ev), None, _intervals_frame(validity.table, symbol), pair=pair,
                          depth=int(meta["depth"]), **kw)


class Books(Mapping):
    """One BookQuery per symbol, built on first access (books["BTC/USD"] or books.for_symbol(...))."""

    def __init__(self, eventlog_dir: Path | str = EVENTLOG_DIR, validity_dir: Path | str = VALIDITY_DIR, **kw):
        self.eventlog_dir, self.validity_dir, self.kw = Path(eventlog_dir), Path(validity_dir), kw
        self.meta = read_meta(eventlog_dir)
        self._books: dict[str, BookQuery] = {}

    @classmethod
    def from_dirs(cls, eventlog_dir: Path | str = EVENTLOG_DIR, validity_dir: Path | str = VALIDITY_DIR,
                  **kw) -> "Books":
        return cls(eventlog_dir, validity_dir, **kw)

    def for_symbol(self, symbol: str) -> BookQuery:
        bq = self._books.get(symbol)
        if bq is None:
            if symbol not in self.meta["pairs"]:
                raise KeyError(symbol)
            bq = self._books[symbol] = load(symbol, self.eventlog_dir, self.validity_dir, **self.kw)
        return bq

    def __getitem__(self, symbol: str) -> BookQuery:
        return self.for_symbol(symbol)

    def __iter__(self) -> Iterator[str]:
        return iter(sorted(self.meta["pairs"]))

    def __len__(self) -> int:
        return len(self.meta["pairs"])
