"""Mid-price sampling and signed markouts (design §11.5).

sample_mids() answers "what was the mid at t" from BookQuery (the one book layer, M8): the event log of the same
recordings is built in memory, and each time gets the mid from every event stamped strictly before t, inside the
valid interval containing t (BookQuery.mid_before). That is the state a decision at t sees, so future prices can
never reach a decision. A time with no mid gets a reason, never a forward-filled value:

    UNSYNCED    before the first valid interval, in a gap between intervals, or nothing yet applied in it
    NO_DATA     after the last valid interval
    ONE_SIDED   a side of the book is empty;  CROSSED  bid >= ask (never inside a valid interval)

Signed markout in basis points, positive = favorable to us:

    markout_bps = sign * (mid(t_fill + D) - fill_price) / fill_price * 10_000,  sign = +1 buy, -1 sell

The denominator is the fill (limit) price, as in the §11.5 formula. The markout study (toxicflow/markouts.py)
uses mid0 instead (D5); the two differ only in the second order.
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

import numpy as np

from toxicflow.conventions import HORIZONS_NS

from .config import SimConfig
from .models import BookView, Side
from .reader import StreamRecord

BPS = Decimal(10_000)
DEFAULT_MARKOUT_HORIZONS_NS = HORIZONS_NS  # conventions (D15)


@dataclass(frozen=True, slots=True)
class MidSample:
    symbol: str
    ts_ns: int
    mid: Decimal | None
    missing: str | None  # why mid is None: an engine SkipReason (UNSYNCED, DATA_GAP, NO_DATA), ONE_SIDED or CROSSED


def view_mid(view: BookView) -> tuple[Decimal | None, str | None]:
    """Mid of a view, or None with a reason when either side is empty or the book is locked or crossed."""
    bid, ask = view.best_bid, view.best_ask
    if bid is None or ask is None:
        return None, "ONE_SIDED"
    if bid >= ask:
        return None, "CROSSED"
    return (bid + ask) / 2, None


def sample_mids(cfg: SimConfig, times: Iterable[tuple[str, int]], files: Sequence[Path] | None = None,
                records: Iterable[StreamRecord] | None = None, validity=None) -> dict[tuple[str, int], MidSample]:
    """Mid at each (symbol, ts_ns), from `files` or an already-built record stream, via BookQuery."""
    from toxicflow.bookquery.adapter import from_tables
    from toxicflow.kraken.eventlog import build
    from toxicflow.validity import L3, Validity

    from .reader import RecordingReader
    from .trades import TradeIndex

    if (files is None) == (records is None):
        raise ValueError("give exactly one of files or records")
    records = list(RecordingReader(files=files, symbols=cfg.symbols, gap_ns=cfg.gap_ns) if files is not None
                   else records)
    if validity is None:
        validity = Validity.build(l3_records=records, symbols=cfg.symbols)
    wanted = sorted({(sym, int(ts)) for sym, ts in times})
    log = build(records, TradeIndex.from_records([], cfg.symbols), validity, symbols=cfg.symbols)
    meta = log["summary"].get("meta") or {}
    out = {}
    for sym in sorted({s for s, _ in wanted}):
        ts = np.array([t for s, t in wanted if s == sym], dtype=np.int64)
        iv = validity.intervals(L3, sym)
        if sym not in meta.get("pairs", {}) or not len(iv):
            out.update({(sym, int(t)): MidSample(sym, int(t), None, "UNSYNCED") for t in ts})
            continue
        bq = from_tables(sym, log["events"], validity, meta)
        tick = Decimal(1).scaleb(-bq.pair.price_precision)
        q = bq.quote_before(ts)
        inside = bq.is_valid(ts)
        last_end = int(iv["end_ns"].max())
        for k, t in enumerate(ts.tolist()):
            bid, ask = int(q["bid_ticks"].iloc[k]), int(q["ask_ticks"].iloc[k])
            if not inside[k] or (bid < 0 and ask < 0):
                reason = "NO_DATA" if t > last_end else "UNSYNCED"
                out[(sym, t)] = MidSample(sym, t, None, reason)
            elif bid < 0 or ask < 0:
                out[(sym, t)] = MidSample(sym, t, None, "ONE_SIDED")
            elif bid >= ask:
                out[(sym, t)] = MidSample(sym, t, None, "CROSSED")
            else:
                out[(sym, t)] = MidSample(sym, t, (bid + ask) * tick / 2, None)
    return out


def signed_markout_bps(side: Side, price: Decimal, future_mid: Decimal) -> Decimal:
    """sign * (future_mid - price) / price * 10_000; positive when the market moved in our favor."""
    if price <= 0:
        raise ValueError(f"price must be positive, got {price}")
    return side.sign * (future_mid - price) / price * BPS


def edge_bps(side: Side, price: Decimal, mid: Decimal) -> Decimal:
    """Price improvement versus the decision mid (§11.5): sign * (mid - price) / mid * 10_000."""
    return side.sign * (mid - price) / mid * BPS


def drift_bps(side: Side, mid_now: Decimal, future_mid: Decimal) -> Decimal:
    """Signed mid move with no fill: sign * (mid(t + D) - mid(t)) / mid(t) * 10_000 (adverse-selection baseline)."""
    return side.sign * (future_mid - mid_now) / mid_now * BPS
