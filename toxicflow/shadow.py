"""Shadow-order validation (M6): track REAL orders with the simulator's QueueTracker and compare its predictions
with what the event log says happened to them.

Selection: every add in a trusted item that the event log labels `new` (fresh ID, fresh timestamp, not a depth
re-entry, not a re-add) and that joined the touch (level rank 1 after the add), not filled inside its own message.
A QueueTracker is placed exactly where the order stands after its message (QueueTracker for a real order: the orders
ahead of it, in priority order) and fed every later event of its symbol at zero latency. Tracking ends when the order
is filled, deleted, amended or re-queued, when its level leaves the depth, or when its valid interval ends.

Compared, per order:
  fills      the tracker's candidates whose reduction the shared matcher labels `fill` (the trades-confirmed
             fills a queue-aware simulation would book) against the order's own fill-labeled reductions:
             first-fill time and filled quantity
  qty_ahead  tracker.ahead_qty against the true quantity ahead of the order (its level in the book), after every
             item that touched its level
  L2 only    three estimators that see only the level's total size and the trade prints at its price, with
             cancels taken from the front, the back, or pro rata: their first-fill time and filled quantity

The same Attributor as the event log labels every plausible execution in stream order, so labels are the event
log's labels (D29).
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from decimal import Decimal

from toxicflow.conventions import MS, US
from toxicflow.execsim.models import Evidence, Mechanism, Side
from toxicflow.execsim.queue_tracker import QueueTracker
from toxicflow.execsim.reader import KIND_META, KIND_MSG
from toxicflow.execsim.sim_book import BookEvent, SimL3Book
from toxicflow.execsim.trades import Attributor, TradeIndex, is_plausible_execution
from toxicflow.kraken.book import PairInfo
from toxicflow.kraken.eventlog import READD_WINDOW_NS, REENTRY_AGE_NS, parse_ts_ns
from toxicflow.validity import L3, Validity

ZERO = Decimal(0)
_FILLED = (Evidence.TRADE_CONFIRMED, Evidence.TRADE_PLAUSIBLE)
L2_RULES = ("front", "back", "prorata")


@dataclass
class _L2:
    """An L2-only queue estimate: sees the level's total size and the prints at the price, nothing else."""

    ahead: Decimal
    filled: Decimal = ZERO
    first_fill_ts: int | None = None


@dataclass
class Shadow:
    order_id: str
    symbol: str
    side: Side
    price: Decimal
    qty: Decimal
    add_ts: int
    add_pos: int
    interval: int
    tracker: QueueTracker
    initial_ahead: Decimal
    level_qty: Decimal  # level total after the add (L2 view), our order included
    l2: dict = field(default_factory=dict)
    remaining: Decimal = ZERO  # the real order's remaining size
    true_filled: Decimal = ZERO
    true_first_fill_ts: int | None = None
    true_fill_pos: int | None = None
    pred_filled: Decimal = ZERO
    pred_first_fill_ts: int | None = None
    pred_fill_pos: int | None = None
    checks: int = 0
    divergences: list = field(default_factory=list)  # (ts, pos, tracker ahead, true ahead)
    end_ts: int | None = None
    end_reason: str | None = None


class ShadowRunner:
    def __init__(self, trades: TradeIndex, validity: Validity, symbols=None):
        self.trades = trades
        self.validity = validity
        self.attributor = Attributor(trades)
        self.symbols = None if symbols is None else set(symbols)
        self.meta = None
        self.books: dict[str, SimL3Book] = {}
        self.deleted: dict[str, dict] = defaultdict(dict)
        self.truncated: dict[str, set] = defaultdict(set)
        self.active: dict[str, dict[str, Shadow]] = defaultdict(dict)  # symbol -> order id -> shadow
        # symbol -> (book side, price) -> order id -> shadow. A real order rests in the book, so only events at
        # its own side and price can move its queue or reach it (anything else would cross the book).
        self.levels: dict[str, dict[tuple, dict[str, Shadow]]] = defaultdict(lambda: defaultdict(dict))
        self.done: list[Shadow] = []
        self.stats: Counter = Counter()
        self._prints = {}  # (symbol, book side, price) -> (sorted ts list, trades)
        for sym, ts in trades.trades.items():
            for t in ts:
                if t.maker_book_side is not None:
                    self._prints.setdefault((sym, t.maker_book_side, t.price), []).append(t)

    # -- stream ----------------------------------------------------------------------------------------

    def feed(self, rec) -> None:
        if rec.kind == KIND_META:
            if self.meta is not None and (self.meta["pairs"] != rec.payload["pairs"]
                                          or self.meta["depth"] != rec.payload["depth"]):
                for sym in list(self.active):
                    self._end_all(sym, None, "book_reset")
                self.books.clear()
            self.meta = rec.payload
            return
        if rec.kind != KIND_MSG:
            return
        msg = rec.payload
        msg_type = msg.get("type")
        if msg.get("channel") != "level3" or msg_type not in ("snapshot", "update"):
            return
        for item in msg["data"]:
            sym = item.get("symbol")
            if self.symbols is not None and sym not in self.symbols:
                continue
            book = self.books.get(sym)
            if book is None:
                p = self.meta["pairs"][sym]
                book = self.books[sym] = SimL3Book(PairInfo(sym, int(p["price_precision"]), int(p["qty_precision"])),
                                                   int(self.meta["depth"]))
            iv = self.validity.item_interval(L3, sym, rec.pos)
            result = book.apply(msg_type, item, position=rec)
            item_ts = parse_ts_ns(item.get("timestamp"))
            active = self.active[sym]
            if active and (iv is None or any(s.interval != iv for s in active.values())):
                # untrusted data or a new interval. A snapshot inside the interval is a continuous resync (D4):
                # it equals the running book, so the trackers carry on.
                self._end_all(sym, item_ts, "interval_end")
            if iv is None or msg_type != "update" or result is not True:
                for oid in book.last_info.dropped_orders if book.last_info else ():
                    self.truncated[sym].add(oid)
                continue
            self._item(sym, book, rec, item_ts, iv)

    def _item(self, sym: str, book: SimL3Book, rec, item_ts: int, iv: int) -> None:
        active = self.active[sym]
        touched = set()  # (book side, price) levels this item changed
        labels = {}
        for ev in book.last_events:
            if is_plausible_execution(ev):
                parts = self.attributor.attribute(ev, sym, item_ts)
                labels[ev.event_index] = sum((p.qty for p in parts if p.evidence in _FILLED), ZERO)
            for px in (ev.price_before, ev.price_after, ev.price):
                if px is not None:
                    touched.add((ev.side, px))
        new_adds = []
        levels = self.levels[sym]
        ended = False
        for ev in book.last_events:
            covered = labels.get(ev.event_index, ZERO)
            prices = {px for px in (ev.price_before, ev.price_after, ev.price) if px is not None}
            for px in prices:
                for s in list(levels.get((ev.side, px), {}).values()):
                    if s.end_reason is not None:
                        continue
                    for reach in s.tracker.on_events((ev,), item_ts):
                        if reach.mechanism is not Mechanism.CROSS_ARRIVAL and covered > 0:
                            self._predict(s, min(covered, reach.volume), item_ts, rec.pos)
                    if ev.order_id == s.order_id:
                        self._own(s, ev, covered, item_ts, rec.pos)
                    ended |= s.end_reason is not None
            if ev.kind == "add":
                new_adds.append(ev)
            elif ev.kind == "delete" and ev.qty_before is not None:
                self.deleted[sym][ev.order_id] = item_ts
        # L2-only estimators and the qty_ahead check, after the whole item (what an L2 subscriber sees). The
        # estimators also see the item in which the real order ended (its last fill or its cancel).
        for key in touched:
            for s in list(levels.get(key, {}).values()):
                if s.end_reason is None or s.end_ts == item_ts:
                    self._l2_step(s, book, sym, item_ts, rec.pos)
                    if s.end_reason is None:
                        self._check_ahead(s, book, item_ts, rec.pos)
        truncated = book.last_info.truncated
        if truncated:  # a real order's level can only leave the depth through truncation
            for s in list(active.values()):
                if s.end_reason is None:
                    s.tracker.on_truncation(truncated)
                if s.end_reason is None and (s.tracker.invalidated is not None
                                             or not book.level_visible(s.side.book_side, s.price)):
                    self._end(s, item_ts, "out_of_depth")
                    ended = True
        for oid in book.last_info.dropped_orders:
            self.truncated[sym].add(oid)
        for ev in new_adds:
            self._maybe_start(sym, book, ev, item_ts, rec, iv)
            self.truncated[sym].discard(ev.order_id)
            self.deleted[sym].pop(ev.order_id, None)
        if ended:
            for oid in [o for o, s in active.items() if s.end_reason is not None]:
                self._retire(sym, active.pop(oid))

    def _retire(self, sym: str, s: Shadow) -> None:
        self.done.append(s)
        lvl = self.levels[sym].get((s.side.book_side, s.price))
        if lvl is not None:
            lvl.pop(s.order_id, None)
            if not lvl:
                del self.levels[sym][(s.side.book_side, s.price)]

    # -- one shadow ------------------------------------------------------------------------------------

    def _maybe_start(self, sym, book: SimL3Book, ev: BookEvent, item_ts, rec, iv) -> None:
        self.stats["adds"] += 1
        if ev.qty_before is not None or ev.dropped_by_truncation or ev.qty_after is None:
            return
        order_ts = parse_ts_ns(ev.event_timestamp)
        if order_ts is None or item_ts - order_ts >= REENTRY_AGE_NS:
            return
        if ev.order_id in self.truncated[sym]:
            return
        if item_ts - self.deleted[sym].get(ev.order_id, -10**30) <= READD_WINDOW_NS:
            return
        self.stats["new_adds"] += 1
        if book.level_rank(ev.side, ev.price) != 1 or ev.order_id not in book.orders:
            return
        side = Side.BUY if ev.side == "bids" else Side.SELL
        level = book.level_orders(ev.side, ev.price)
        ids = [oid for oid, _ in level]
        k = ids.index(ev.order_id)
        if level[k][1] != ev.qty:  # already reduced inside its own message: its start is not observable
            self.stats["excluded_changed_in_own_message"] += 1
            return
        self.stats["shadows"] += 1
        tracker = QueueTracker(side, ev.price, level[:k])
        ahead = tracker.ahead_qty
        total = sum((q for _, q in level), ZERO)
        s = Shadow(ev.order_id, sym, side, ev.price, ev.qty, item_ts, rec.pos, iv, tracker, ahead, total,
                   remaining=ev.qty)
        s.l2 = {r: _L2(ahead) for r in L2_RULES}
        self.active[sym][ev.order_id] = s
        self.levels[sym][(ev.side, ev.price)][ev.order_id] = s

    def _own(self, s: Shadow, ev: BookEvent, covered: Decimal, ts: int, pos: int) -> None:
        """An event of the real order itself."""
        if ev.kind == "delete" or ev.qty_after is None:
            if covered > 0:
                self._true_fill(s, covered, ts, pos)
            self._end(s, ts, "filled" if covered > 0 and covered >= s.remaining else
                      ("deleted_after_fill" if s.true_filled > 0 else "canceled"))
        elif ev.price_after != s.price or ev.requeued:
            self._end(s, ts, "amended")
        elif ev.qty_after < (ev.qty_before or ZERO):
            if covered > 0:
                self._true_fill(s, covered, ts, pos)
            else:
                self._end(s, ts, "reduced_by_cancel")
            s.remaining = ev.qty_after

    def _true_fill(self, s: Shadow, qty: Decimal, ts: int, pos: int) -> None:
        s.true_filled += qty
        if s.true_first_fill_ts is None:
            s.true_first_fill_ts, s.true_fill_pos = ts, pos

    def _predict(self, s: Shadow, qty: Decimal, ts: int, pos: int) -> None:
        add = min(qty, s.qty - s.pred_filled)
        if add <= 0:
            return
        s.pred_filled += add
        if s.pred_first_fill_ts is None:
            s.pred_first_fill_ts, s.pred_fill_pos = ts, pos

    def _true_ahead(self, s: Shadow, book: SimL3Book) -> Decimal | None:
        ahead = ZERO
        for oid, q in book.level_orders(s.side.book_side, s.price):
            if oid == s.order_id:
                return ahead
            ahead += q
        return None

    def _check_ahead(self, s: Shadow, book: SimL3Book, ts: int, pos: int) -> None:
        true = self._true_ahead(s, book)
        if true is None or s.tracker.invalidated is not None:
            return
        s.checks += 1
        if s.tracker.ahead_qty != true:
            s.divergences.append((ts, pos, s.tracker.ahead_qty, true))

    def _l2_step(self, s: Shadow, book: SimL3Book, sym: str, ts: int, pos: int) -> None:
        """Level total and prints at our price in this item's µs (and +1 µs) -> each estimator."""
        level = book.level_qty(s.side.book_side, s.price)
        us = ts // US * US
        printed = sum((t.qty for t in self._prints.get((sym, s.side.book_side, s.price), ())
                       if us <= t.ts_ns <= us + US), ZERO)
        decrease = s.level_qty - level
        cancels = max(decrease - printed, ZERO)
        mine = s.qty  # the estimators model our order as never cancelled while tracked
        for rule, est in s.l2.items():
            take = min(printed, est.ahead)
            est.ahead -= take
            rest = printed - take
            if rest > 0 and est.filled < s.qty:
                add = min(rest, s.qty - est.filled)
                est.filled += add
                if est.first_fill_ts is None:
                    est.first_fill_ts = ts
            if cancels > 0 and est.ahead > 0:
                if rule == "front":
                    est.ahead = max(est.ahead - cancels, ZERO)
                elif rule == "prorata":
                    others = max(s.level_qty - printed - mine, ZERO)
                    if others > 0:
                        est.ahead = max(est.ahead - cancels * est.ahead / others, ZERO)
        s.level_qty = level

    def _end(self, s: Shadow, ts, reason: str) -> None:
        if s.end_reason is None:
            s.end_ts, s.end_reason = ts, reason

    def _end_all(self, sym: str, ts, reason: str) -> None:
        for s in self.active[sym].values():
            self._end(s, ts, reason)
        self.done.extend(self.active[sym].values())
        self.active[sym].clear()
        self.levels[sym].clear()

    def finish(self) -> list[Shadow]:
        for sym in list(self.active):
            self._end_all(sym, None, "end_of_data")
        return self.done


def outcome(s: Shadow) -> str:
    """Bucket: filled (completely), partial (some fill, then cancelled or still resting), canceled, resting."""
    if s.true_filled >= s.qty:
        return "filled"
    if s.true_filled > 0:
        return "partial"
    if s.end_reason in ("canceled", "reduced_by_cancel", "amended"):
        return "canceled"
    return "resting"
