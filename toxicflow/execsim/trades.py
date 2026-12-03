"""Trade prints as execution evidence for L3 reductions (design §6.5.2, §6.5.4, §6.5.5, §8.7; Phase 3).

What the recordings support (measured on 2026-10-18 hours, see the Stage 5 notes):

* The public stream (data/raw/public) records Kraken's v2 `trade` channel: symbol, `side`
  (the TAKER side), price, qty, ord_type, trade_id (contiguous per book) and an exchange
  timestamp with microsecond digits. There is no maker order ID, so a trade is never tied
  to a resting order directly; attribution is by matching.
* A trade's timestamp equals the L3 *item* timestamp of the reduction it caused, truncated to
  the microsecond (1524 of 1525 trades on hour 14; 0 on the wrong book side). The per-event
  `timestamp` is not usable: for deletes it is often the order's original time. Multi-level
  sweeps sometimes stamp later prints 1 µs after the item, hence the default `after_ns`.
* Within one (symbol, book side, price, µs) key, trades and reductions line up one-to-one in
  FIFO order (1118 of 1130 keys on hour 14).

Attribution consumes trade volume once, in L3 stream order, across EVERY reduction that could
have been an execution (a quantity reduction at the touch, the same test QueueTracker uses),
not only the ones that reach a simulated order; otherwise a cancel could borrow volume that
belongs to a real fill. Each reduction is labeled once (never per order) as slices:

    TRADE_CONFIRMED  covered by trades on the maker side at the same price stamped in the item's µs
    TRADE_PLAUSIBLE  covered by such trades stamped within the tolerance window but not the same µs
    TRADE_ABSENT     not covered, while the trade feed is healthy: treated as a cancel
    L3 label         not covered and the feed is unhealthy there (no coverage, trade_id gap,
                     unusable or conflicting print): L3_MODIFY_DOWN / L3_DELETE_AMBIGUOUS

Attributor is that matcher, and the only one: attribute_trades (the simulator's pass) and the event
log (toxicflow.kraken.eventlog) both call it, so a reduction gets the same label in both.

Trades are loaded once (TradeIndex) and never reach a strategy, so no future information can
enter a decision (§6.5.5).
"""

import bisect
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

from toxicflow.kraken.book import PairInfo

from .config import SimConfig
from .execution import l3_evidence
from .models import Evidence, EvidencePart, Mechanism, Side
from toxicflow.validity import L3, TRADES, TradeFeedTracker, Validity

from .reader import KIND_META, KIND_TRUNCATED, RecordingReader, StreamRecord, book_items
from .sim_book import BookEvent, SimL3Book
from .timeutil import parse_rfc3339_ns

US = 1_000


@dataclass(frozen=True, slots=True)
class MatchTolerance:
    """Where a trade may be stamped relative to the reduction's item time truncated to the µs.

    Defaults are measured, not guessed: same µs for 99% of trades, +1 µs for later prints of a
    multi-level sweep, none earlier. `before_ns`/`after_ns` widen the window; only an exact µs
    match is ever TRADE_CONFIRMED.
    """

    before_ns: int = 0
    after_ns: int = 1 * US

    def __post_init__(self):
        for name in ("before_ns", "after_ns"):
            v = getattr(self, name)
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                raise ValueError(f"{name} must be an int >= 0, got {v!r}")


DEFAULT_TOLERANCE = MatchTolerance()


@dataclass(frozen=True, slots=True)
class Trade:
    """One trade print, observed fields only."""

    symbol: str
    taker_side: Side | None  # Kraken `side` is the taker's; None when missing or not buy/sell
    price: Decimal
    qty: Decimal
    trade_id: int | None
    ts_ns: int  # exchange timestamp (µs precision on the wire)
    ord_type: str | None
    ref: tuple[int, int]  # (StreamRecord.seq, index in the message) in the public stream
    recv_ns: int = 0  # local receive time of its message

    @property
    def maker_book_side(self) -> str | None:
        """Book side of the resting order it executed against (derived from the taker side)."""
        if self.taker_side is None:
            return None
        return "bids" if self.taker_side is Side.SELL else "asks"


@dataclass
class TradeIndex:
    """All trades for the simulated symbols, sorted per symbol, plus where the feed is healthy.

    Feed health is the `trades` feed of toxicflow.validity (no other rule here): a symbol is healthy
    over a window when the window lies inside one valid trade-feed interval, i.e. a stretch of the
    public stream with no gap, reconnect or truncation, and no trade_id jump, unusable print or
    conflicting duplicate.
    """

    trades: dict[str, list[Trade]]
    feed: Validity  # holds the trades-feed intervals
    diag: Counter
    tolerance: MatchTolerance = DEFAULT_TOLERANCE

    @classmethod
    def from_files(cls, files: Sequence[Path], symbols: Iterable[str], gap_ns: int | None = None,
                   tolerance: MatchTolerance = DEFAULT_TOLERANCE) -> "TradeIndex":
        kw = {} if gap_ns is None else {"gap_ns": gap_ns}
        return cls.from_records(RecordingReader(files=files, stream="public", **kw), symbols, tolerance)

    @classmethod
    def from_records(cls, records: Iterable[StreamRecord], symbols: Iterable[str],
                     tolerance: MatchTolerance = DEFAULT_TOLERANCE) -> "TradeIndex":
        tracker = TradeFeedTracker(symbols)
        trades: dict[str, list[Trade]] = defaultdict(list)
        for rec in records:
            for p in tracker.feed_record(rec):
                side = {"buy": Side.BUY, "sell": Side.SELL}.get(p.taker_side)
                trades[p.symbol].append(Trade(p.symbol, side, p.price, p.qty, p.trade_id, p.ts_ns, p.ord_type,
                                              (p.seq, p.index), p.recv_ns))
        feed = Validity.from_trackers([tracker])
        for ts_list in trades.values():
            ts_list.sort(key=lambda t: (t.ts_ns, t.trade_id is None, t.trade_id or 0, t.ref))
        return cls(dict(trades), feed, Counter(tracker.diag), tolerance)

    def healthy(self, symbol: str, item_ts_ns: int) -> bool:
        """Can the absence of a matching trade at this item time be trusted?"""
        us = item_ts_ns // US * US
        return self.feed.covers(TRADES, symbol, us - self.tolerance.before_ns, us + self.tolerance.after_ns)


# --- attribution ------------------------------------------------------------------------------------------


def is_plausible_execution(ev: BookEvent) -> bool:
    """A quantity reduction at the touch: the only kind of event that can be an execution
    (the same structural test as QueueTracker._reach, without the per-order part)."""
    if ev.dropped_by_truncation or ev.kind not in ("modify", "delete"):
        return False
    if ev.kind == "modify" and (ev.requeued or ev.price_after != ev.price_before):
        return False
    if ev.reduction <= 0:
        return False
    best = ev.best_bid_before if ev.side == "bids" else ev.best_ask_before
    return ev.price_before == best


@dataclass(frozen=True, slots=True)
class AttributedReduction:
    order_id: str  # the historical (maker) order, observed in L3
    kind: str
    side: str
    price: Decimal
    volume: Decimal
    parts: tuple[EvidencePart, ...]


@dataclass
class TradeAttribution:
    """Labels for every plausible execution in the trusted L3 stream, keyed by (seq, event_index)."""

    by_ref: dict[tuple[int, int], AttributedReduction]
    trade_used: dict[tuple[str, tuple[int, int]], Decimal]  # (symbol, trade ref) -> volume attributed
    stats: dict = field(default_factory=dict)
    tolerance: MatchTolerance = DEFAULT_TOLERANCE

    def parts_for(self, ref: tuple, ev: BookEvent, volume: Decimal, mechanism: Mechanism) -> tuple[EvidencePart, ...]:
        """Evidence slices for a reach. CROSS_ARRIVAL never has a historical print (the arriving order
        rested), so it keeps its L3 label."""
        if mechanism is Mechanism.CROSS_ARRIVAL:
            return (EvidencePart(volume, Evidence.L3_CROSS_ARRIVAL),)
        rec = self.by_ref.get(ref)
        if rec is None or rec.order_id != ev.order_id or rec.volume != volume:
            raise ValueError(f"no attribution for reach {ref} ({ev.kind} {ev.order_id}): the attribution "
                             "pass must read the same L3 files with the engine's symbols and gap_ns")
        return rec.parts


class _Pools:
    """Remaining (unattributed) volume of every trade, looked up by maker side, price and time."""

    def __init__(self, index: TradeIndex):
        self.index = index
        self.keys: dict[tuple[str, str, Decimal], list[int]] = {}
        self.items: dict[tuple[str, str, Decimal], list[Trade]] = defaultdict(list)
        self.left: dict[tuple[str, tuple[int, int]], Decimal] = {}
        for sym, ts in index.trades.items():
            for t in ts:
                if t.maker_book_side is None:
                    continue
                self.items[(sym, t.maker_book_side, t.price)].append(t)
                self.left[(sym, t.ref)] = t.qty
        for k, v in self.items.items():
            self.keys[k] = [t.ts_ns for t in v]

    def window(self, symbol: str, side: str, price: Decimal, lo: int, hi: int) -> list[Trade]:
        key = (symbol, side, price)
        times = self.keys.get(key)
        if not times:
            return []
        lst = self.items[key]
        return [t for t in lst[bisect.bisect_left(times, lo):bisect.bisect_right(times, hi)]
                if self.left[(symbol, t.ref)] > 0]


class Attributor:
    """The one fill/cancel matcher (DECISIONS.md D29). Feed it every plausible execution of the trusted
    L3 stream, in stream order; each call consumes trade volume once and returns the reduction's slices.

    A trade explains a reduction when it hit the same book side at the same price and is stamped in the
    reduction's ITEM microsecond (TRADE_CONFIRMED) or inside the tolerance after it (TRADE_PLAUSIBLE).
    The per-order `timestamp` is never used: for deletes it is often the order's original time (§4.1).
    Used by attribute_trades (the simulator) and by the event log, so both label every reduction alike.
    """

    def __init__(self, index: TradeIndex):
        self.index = index
        self.tol = index.tolerance
        self.pools = _Pools(index)
        self.links: dict[tuple[str, tuple[int, int]], list] = defaultdict(list)  # trade -> keys that used it

    def attribute(self, ev: BookEvent, sym: str, item_ts: int | None, key=None) -> tuple[EvidencePart, ...]:
        """Slices of `ev.reduction` (ev must pass is_plausible_execution). `key`, if given, is recorded
        against every trade the reduction consumes (see `links`)."""
        volume = ev.reduction
        fallback = l3_evidence(Mechanism.LEVEL, ev.kind)  # MODIFY_DOWN or DELETE_AMBIGUOUS
        if item_ts is None:
            return (EvidencePart(volume, fallback),)
        us = item_ts // US * US
        tol, pools = self.tol, self.pools
        exact_qty, exact_ids, near_qty, near_ids = Decimal(0), [], Decimal(0), []
        remaining = volume
        for t in pools.window(sym, ev.side, ev.price_before, us - tol.before_ns, us + tol.after_ns):
            k = (sym, t.ref)
            take = min(remaining, pools.left[k])
            pools.left[k] -= take
            remaining -= take
            if key is not None:
                self.links[k].append(key)
            if t.ts_ns == us:
                exact_qty += take
                exact_ids.append(t.trade_id)
            else:
                near_qty += take
                near_ids.append(t.trade_id)
            if remaining == 0:
                break
        parts = []
        if exact_qty:
            parts.append(EvidencePart(exact_qty, Evidence.TRADE_CONFIRMED,
                                      tuple(i for i in exact_ids if i is not None)))
        if near_qty:
            parts.append(EvidencePart(near_qty, Evidence.TRADE_PLAUSIBLE,
                                      tuple(i for i in near_ids if i is not None)))
        if remaining:
            parts.append(EvidencePart(remaining, Evidence.TRADE_ABSENT if self.index.healthy(sym, item_ts) else fallback))
        return tuple(parts)

    def used(self) -> dict[tuple[str, tuple[int, int]], Decimal]:
        """(symbol, trade ref) -> volume attributed so far."""
        left = self.pools.left
        return {(sym, t.ref): t.qty - left[(sym, t.ref)]
                for sym, ts in self.index.trades.items() for t in ts if (sym, t.ref) in left}


def attribute_trades(cfg: SimConfig, index: TradeIndex, files: Sequence[Path] | None = None,
                     records: Iterable[StreamRecord] | None = None,
                     validity: Validity | None = None) -> TradeAttribution:
    """One pass over the L3 recording: label every plausible execution in a trusted item (one that
    lies inside a valid L3 interval of the validity table, built from the same records if not given)."""
    if (files is None) == (records is None):
        raise ValueError("give exactly one of files or records")
    if records is None:  # exactly what HistoricalReplayEngine.run reads, so seq (and refs) agree
        records = RecordingReader(files=files, symbols=cfg.symbols, gap_ns=cfg.gap_ns)
    if validity is None:
        records = list(records)
        validity = Validity.build(l3_records=records, symbols=cfg.symbols)
    attributor = Attributor(index)
    books: dict[str, SimL3Book] = {}
    meta: dict | None = None
    by_ref: dict[tuple[int, int], AttributedReduction] = {}
    red_count: Counter = Counter()
    red_qty: dict = defaultdict(Decimal)
    l3_span: dict[str, list[int]] = {}
    for rec in records:
        if rec.kind == KIND_META:  # a rotation keeps the books; a precision or depth change cannot
            if meta is not None and (meta.get("pairs") != rec.payload.get("pairs")
                                     or meta.get("depth") != rec.payload.get("depth")):
                books.clear()
            meta = rec.payload
            continue
        if rec.kind == KIND_TRUNCATED:
            books.clear()
            continue
        for msg_type, item in book_items(rec):
            sym = item.get("symbol")
            if sym not in cfg.symbols:
                continue
            book = books.get(sym)
            if book is None:
                if meta is None or sym not in meta.get("pairs", {}):
                    continue
                p = meta["pairs"][sym]
                book = books[sym] = SimL3Book(PairInfo(sym, p["price_precision"], p["qty_precision"]), meta["depth"])
            ok = book.apply(msg_type, item, position=rec)
            if msg_type != "update" or validity.item_interval(L3, sym, rec.pos) is None:
                continue  # only events of a trusted item count (R8, I7)
            if ok is not True:  # the table and the book disagree: a bug, never a data condition
                raise RuntimeError(f"{sym} item at {rec.file.name}:{rec.line_no} is trusted but its checksum is {ok!r}")
            try:
                item_ts = parse_rfc3339_ns(item.get("timestamp"))
            except ValueError:
                item_ts = None
            if item_ts is not None:
                span = l3_span.setdefault(sym, [item_ts, item_ts])
                span[0], span[1] = min(span[0], item_ts), max(span[1], item_ts)
            for ev in book.last_events:
                if not is_plausible_execution(ev):
                    continue
                parts = attributor.attribute(ev, sym, item_ts)
                by_ref[(rec.seq, ev.event_index)] = AttributedReduction(
                    ev.order_id, ev.kind, ev.side, ev.price_before, ev.reduction, parts)
                for part in parts:
                    red_count[(sym, ev.kind, part.evidence.name)] += 1
                    red_qty[(sym, ev.kind, part.evidence.name)] += part.qty
    used = attributor.used()
    stats = _stats(index, attributor.pools, used, red_count, red_qty, l3_span)
    return TradeAttribution(by_ref, used, stats, index.tolerance)


def _stats(index, pools, used, red_count, red_qty, l3_span) -> dict:
    """Attribution accounting: every trade and every plausible execution lands in exactly one row."""
    trades: Counter = Counter()
    vol: dict = defaultdict(Decimal)
    for sym, ts in index.trades.items():
        span = l3_span.get(sym)
        for t in ts:
            if t.maker_book_side is None:
                cls = "INVALID_SIDE"
            elif span is None or not span[0] <= t.ts_ns <= span[1]:
                cls = "OUTSIDE_L3"
            else:
                u = used.get((sym, t.ref), Decimal(0))
                cls = "MATCHED" if u == t.qty else "UNMATCHED" if u == 0 else "PARTIAL"
            trades[(sym, cls)] += 1
            vol[(sym, cls)] += t.qty
            vol[(sym, "UNATTRIBUTED_QTY")] += t.qty - used.get((sym, t.ref), Decimal(0))
    return {
        "trade_feed": dict(index.diag),
        "trades": {f"{s}|{c}": n for (s, c), n in sorted(trades.items())},
        "trade_qty": {f"{s}|{c}": q for (s, c), q in sorted(vol.items())},
        "reductions": {f"{s}|{k}|{e}": n for (s, k, e), n in sorted(red_count.items())},
        "reduction_qty": {f"{s}|{k}|{e}": q for (s, k, e), q in sorted(red_qty.items())},
    }
