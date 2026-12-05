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

Two prediction modes (the truth is the same in both: the order's own reductions with the matcher's labels):

  default    the tracker is fed every event at its level, the real order's own included, and a candidate counts
             with the matcher's label for that event. Once nothing is ahead, the real order's own fill-labeled
             reduction IS the predicted fill, so first-fill time agrees by construction: this checks the queue
             bookkeeping (qty_ahead), not fill prediction.
  blind      the tracker never sees the tracked order's own events, and the matcher is not used for predictions.
             The order is filled from the raw trade prints on our maker side and the queue ahead alone. Each item
             takes the prints stamped in its own µs: at our price, the visible reduction of the queue ahead
             absorbs them first, and once nothing is ahead the rest reach the order; any print through our price
             (a worse price for the maker) fills what is left. Prints are consumed only as far as they are
             absorbed. Prints stamped one µs after an item (later prints of a sweep, the matcher's measured
             window) go to that item when no item of the next µs has claimed them. The order's own events only
             end the observation window (fill, cancel, amend).

`CancelsBehindAdvance` is a deliberately wrong tracker for the negative control.
"""

from __future__ import annotations

import bisect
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
_AMBIGUOUS = (Evidence.L3_MODIFY_DOWN, Evidence.L3_DELETE_AMBIGUOUS)  # trade feed unhealthy: fill or cancel unknown


class CancelsBehindAdvance(QueueTracker):
    """NEGATIVE CONTROL ONLY, deliberately wrong: a reduction behind us at our price (an order that joined after
    us shrinking or leaving, which cannot move us) is taken off the front of the queue ahead as if it were ahead."""

    def on_event(self, ev: BookEvent, item_ts_ns: int | None = None):
        if (self.invalidated is None and self.ahead_ids and ev.order_id not in self.ahead_ids
                and ev.side == self.side.book_side and ev.kind in ("modify", "delete") and ev.qty_before is not None
                and ev.price_before == self.price and not ev.dropped_by_truncation and ev.reduction > 0):
            left = ev.reduction
            for oid in list(self.ahead_ids):
                take = min(left, self.ahead_ids[oid])
                if take == self.ahead_ids[oid]:
                    self._leave(oid)
                else:
                    self.ahead_ids[oid] -= take
                    self.advanced_qty += take
                left -= take
                if left <= 0:
                    break
            self.diag["control_advanced"] += 1
        return super().on_event(ev, item_ts_ns)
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
    true_fills: list = field(default_factory=list)  # (ts, pos, qty)
    pred_fills: list = field(default_factory=list)  # (ts, pos, qty)
    ambiguous: bool = False  # an own reduction the matcher could not label (trade feed unhealthy)
    ahead_mark: Decimal = ZERO  # blind: queue ahead at the start of the current item
    print_left: dict = field(default_factory=dict)  # blind: trade ref -> volume not yet absorbed for this order
    last_item: tuple | None = None  # blind: (ts, pos, at front, ahead reduction left to absorb) of the last item
    unexplained_prints: int = 0  # blind: items with prints at our price while orders were still ahead
    checks: int = 0
    divergences: list = field(default_factory=list)  # (ts, pos, tracker ahead, true ahead)
    end_ts: int | None = None
    end_reason: str | None = None


class ShadowRunner:
    def __init__(self, trades: TradeIndex, validity: Validity, symbols=None, blind: bool = False,
                 tracker_cls: type[QueueTracker] = QueueTracker):
        self.blind = blind
        self.tracker_cls = tracker_cls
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
        self._by_side: dict[tuple, tuple[list, list]] = {}  # (symbol, maker book side) -> (ts list, trades)
        for sym, ts in trades.trades.items():
            for t in ts:
                if t.maker_book_side is not None:
                    self._prints.setdefault((sym, t.maker_book_side, t.price), []).append(t)
                    self._by_side.setdefault((sym, t.maker_book_side), ([], []))[1].append(t)
        for times, lst in self._by_side.values():
            times.extend(t.ts_ns for t in lst)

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
        labels, ambiguous = {}, set()
        if self.blind:
            for s in active.values():
                s.ahead_mark = s.tracker.ahead_qty
        for ev in book.last_events:
            if is_plausible_execution(ev):
                parts = self.attributor.attribute(ev, sym, item_ts)
                labels[ev.event_index] = sum((p.qty for p in parts if p.evidence in _FILLED), ZERO)
                if any(p.evidence in _AMBIGUOUS for p in parts):
                    ambiguous.add(ev.event_index)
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
                    own = ev.order_id == s.order_id
                    if not (self.blind and own):
                        for reach in s.tracker.on_events((ev,), item_ts):
                            if not self.blind and reach.mechanism is not Mechanism.CROSS_ARRIVAL and covered > 0:
                                self._predict(s, min(covered, reach.volume), item_ts, rec.pos)
                    if own:
                        s.ambiguous |= ev.event_index in ambiguous
                        self._own(s, ev, covered, item_ts, rec.pos)
                    ended |= s.end_reason is not None
            if ev.kind == "add":
                new_adds.append(ev)
            elif ev.kind == "delete" and ev.qty_before is not None:
                self.deleted[sym][ev.order_id] = item_ts
        if self.blind and active:
            self._blind_step(sym, active, item_ts, rec.pos)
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

    def _blind_step(self, sym: str, active: dict, item_ts: int, pos: int) -> None:
        """Fills inferred from the trade prints and the queue ahead only (module docstring)."""
        us = item_ts // US * US
        for s in active.values():
            if s.end_reason is not None and s.end_ts != item_ts:
                continue
            if s.last_item is not None and s.last_item[0] // US * US + US < us:
                self._blind_spill(sym, s)
            gone = max(s.ahead_mark - s.tracker.ahead_qty, ZERO)
            left = self._blind_absorb(sym, s, us, gone, s.tracker.at_front, item_ts, pos)
            s.last_item = (item_ts, pos, s.tracker.at_front, left)
            if s.end_reason is not None:  # observation ends here: settle the next µs now
                self._blind_spill(sym, s)

    def _blind_spill(self, sym: str, s: Shadow) -> None:
        ts, pos, front, left = s.last_item
        self._blind_absorb(sym, s, ts // US * US + US, left, front, ts, pos)
        s.last_item = None

    def _blind_absorb(self, sym: str, s: Shadow, us: int, gone: Decimal, front: bool, ts: int, pos: int) -> Decimal:
        """Prints stamped in µs `us` at or through our price: the queue ahead's reduction `gone` absorbs those at
        our price first; if nothing is ahead, the rest reach us. Returns the reduction left unabsorbed."""
        times, lst = self._by_side.get((sym, s.side.book_side), ((), ()))
        at, through = [], False
        for t in lst[bisect.bisect_left(times, us):bisect.bisect_left(times, us + US)]:
            left = s.print_left.get(t.ref, t.qty)
            if left <= 0:
                continue
            if t.price == s.price:
                at.append(t)
            elif s.side.better(s.price, t.price):
                through = True
        need_ahead = gone
        mine = s.qty - s.pred_filled if front else ZERO
        got = ZERO
        for t in at:
            left = s.print_left.get(t.ref, t.qty)
            take = min(left, need_ahead)
            need_ahead -= take
            left -= take
            take = min(left, mine - got)
            got += take
            s.print_left[t.ref] = left - take
        if at and not front and any(s.print_left.get(t.ref, t.qty) > 0 for t in at):
            s.unexplained_prints += 1
        if front and through:
            got = mine
        if got > 0:
            self._predict(s, got, ts, pos)
        return need_ahead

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
            self.stats["excluded_not_a_new_order"] += 1  # re-add of a known ID, truncation artefact, or no qty
            return
        order_ts = parse_ts_ns(ev.event_timestamp)
        if order_ts is None or item_ts - order_ts >= REENTRY_AGE_NS:
            self.stats["excluded_old_timestamp"] += 1  # depth re-entry of an older order (D2)
            return
        if ev.order_id in self.truncated[sym]:
            self.stats["excluded_returned_from_truncation"] += 1
            return
        if item_ts - self.deleted[sym].get(ev.order_id, -10**30) <= READD_WINDOW_NS:
            self.stats["excluded_readd_after_delete"] += 1
            return
        self.stats["new_adds"] += 1
        if book.level_rank(ev.side, ev.price) != 1 or ev.order_id not in book.orders:
            self.stats["excluded_not_at_the_touch"] += 1
            return
        side = Side.BUY if ev.side == "bids" else Side.SELL
        level = book.level_orders(ev.side, ev.price)
        ids = [oid for oid, _ in level]
        k = ids.index(ev.order_id)
        if level[k][1] != ev.qty:  # already reduced inside its own message: its start is not observable
            self.stats["excluded_changed_in_own_message"] += 1
            return
        self.stats["shadows"] += 1
        tracker = self.tracker_cls(side, ev.price, level[:k])
        ahead = tracker.ahead_qty
        total = sum((q for _, q in level), ZERO)
        s = Shadow(ev.order_id, sym, side, ev.price, ev.qty, item_ts, rec.pos, iv, tracker, ahead, total,
                   remaining=ev.qty)
        s.l2 = {r: _L2(ahead) for r in L2_RULES}
        if self.blind:
            # prints stamped in the add's µs (or the next) may be executions from before the order existed: they
            # are never counted for it (a fill in the same µs as the add is therefore missed, never invented)
            us = item_ts // US * US
            times, lst = self._by_side.get((sym, ev.side), ((), ()))
            early = lst[bisect.bisect_left(times, us):bisect.bisect_right(times, us + US)]
            s.print_left.update((t.ref, ZERO) for t in early)
            self.stats["blind_prints_set_aside_orders"] += any(t.price == ev.price for t in early)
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
        s.true_fills.append((ts, pos, qty))
        s.true_filled += qty
        if s.true_first_fill_ts is None:
            s.true_first_fill_ts, s.true_fill_pos = ts, pos

    def _predict(self, s: Shadow, qty: Decimal, ts: int, pos: int) -> None:
        add = min(qty, s.qty - s.pred_filled)
        if add <= 0:
            return
        s.pred_filled += add
        s.pred_fills.append((ts, pos, add))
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
