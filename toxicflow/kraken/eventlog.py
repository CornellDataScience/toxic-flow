"""Event log: every L3 order event and every trade, linked to each other.

One pass over the L3 recordings turns each level3 message into one row per
order event, with the book state around it. Validity is read from the table of
toxicflow.validity (an item is valid iff its message lies inside a valid L3
interval), and trade-feed health from the same table's `trades` feed. Trades from the public
stream are loaded first and matched to L3 reductions, so each reduction gets a
label and each trade lists the L3 events it explains.

Labels (column `action`):
  snapshot      order listed in a snapshot (rows of one snapshot share msg_id;
                a consumer resets its book when a new snapshot msg_id starts)
  new           add of a fresh order
  reentry       add of an old order: a level came back into the subscribed depth
                (Kraken re-sends its orders as adds, with their original
                timestamps). Not a market action.
  refill        the order got more visible size without being new: a modify that
                raises qty (book.py sends it to the back of the queue), or an add
                of an order ID that was deleted shortly before
  fill          delete at the touch, fully covered by trade prints
  partial_fill  modify down at the touch, fully covered by trade prints
  cancel        delete / modify down that cannot be a fill (not at the touch), or
                at the touch with a healthy trade feed and no matching trade
  amend         modify that moves the order to another price
  unknown       reduction at the touch while the trade feed has a hole, trades
                cover only part of it, unknown order ID, unchanged modify, or the
                book was not synced / failed its checksum

`evidence` says which rule fired. Rows with valid=0 come from items outside a
valid interval; their state is not trusted and they never consume trades.

Matching (from the queue design doc, sec. 6.5): a trade can explain a reduction
when it hit the same side (taker buy -> asks, taker sell -> bids), at the same
price, within +-match_window of the event's own timestamp. Closest trades are
used first and each trade's quantity is consumed once. Only reductions of an
order that was at the best price just before the event are candidates.
"""

import bisect
import gzip
import heapq
import json
import re
from collections import OrderedDict, deque
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

from toxicflow.conventions import GAP_S, S, book_side, maker_sign_of_taker, side_name
from toxicflow.conventions import parse_ts_ns as _parse_ts_ns

from toxicflow.execsim.reader import KIND_META, KIND_MSG, StreamRecord
from toxicflow.validity import L3, TRADES, Validity

from .book import L3Book, PairInfo
from .ws import loads

ZERO = Decimal(0)
SIDE = {name: side_name(name) for name in ("bids", "asks")}
MAKER_SIDE = {t: book_side(maker_sign_of_taker(t)) for t in ("buy", "sell")}  # taker -> book side it hits

EVENT_COLUMNS = [
    "event_id", "msg_id", "symbol", "recv_ns", "item_ts_ns", "event_ts_ns", "side", "event_type",
    "order_id", "price", "qty", "prev_price", "prev_qty", "qty_delta", "queue_pos", "qty_ahead",
    "level_rank", "best_bid", "best_ask", "action", "evidence", "matched_qty", "trade_ids",
    "match_dt_ns", "valid",
]
TRADE_COLUMNS = [
    "trade_id", "symbol", "recv_ns", "ts_ns", "taker_side", "maker_side", "price", "qty",
    "ord_type", "matched_qty", "event_ids", "l3_valid",
]


# -- helpers -----------------------------------------------------------------

def parse_ts_ns(ts) -> int | None:
    """'2026-10-18T02:06:55.103101894Z' -> integer ns since the epoch; None for None, ints pass through."""
    if ts is None:
        return None
    if isinstance(ts, int):
        return ts
    return _parse_ts_ns(ts)


def dec(x) -> str:
    """Decimal -> plain string (never 1E-8), '' for None."""
    return "" if x is None else format(x, "f")


def opt(x) -> str:
    return "" if x is None else str(x)


# -- book with per-event state -----------------------------------------------

@dataclass(slots=True)
class BookEvent:
    side: str  # "bids" / "asks"
    kind: str  # snapshot / add / modify / delete
    order_id: str
    price: Decimal | None
    qty: Decimal | None
    event_ts: str | None
    prev_price: Decimal | None = None  # order state just before the event (None: order unknown)
    prev_qty: Decimal | None = None
    at_touch: bool = False  # order was at the best price of its side just before the event
    best_bid: Decimal | None = None  # just before the event
    best_ask: Decimal | None = None
    queue_pos: int | None = None  # 0 = front. After the event for add/modify, before it for delete.
    qty_ahead: Decimal | None = None
    level_rank: int | None = None  # 0 = best price level


class EventL3Book(L3Book):
    """L3Book that records each event with the order's state around it.

    Events are applied one at a time through L3Book's own update logic, so the
    book evolves exactly as L3Book does (same queue rules, same checksums).
    After apply(): `events` holds this item's events, `last_result` the result.
    """

    def reset(self) -> None:
        super().reset()
        self.events: list[BookEvent] = []
        self.last_result: bool | None = None

    def apply(self, msg_type: str, item: dict) -> bool | None:
        self.events = []
        self.last_result = super().apply(msg_type, item)
        return self.last_result

    def _load_snapshot(self, item: dict) -> None:
        for name in ("bids", "asks"):
            for o in item.get(name, ()):
                self._add(name, o["order_id"], o["limit_price"], o["order_qty"])
                e = BookEvent(name, "snapshot", o["order_id"], o["limit_price"], o["order_qty"], o.get("timestamp"))
                e.queue_pos, e.qty_ahead, e.level_rank = self._position(name, o["limit_price"], o["order_id"])
                self.events.append(e)

    def _apply_update(self, item: dict) -> None:
        for name in ("bids", "asks"):
            for ev in item.get(name, ()):
                e = self._before(name, ev)
                super()._apply_update({name: [ev]})  # one event through L3Book's own logic
                if e.kind != "delete":
                    loc = self.orders.get(e.order_id)
                    if loc is not None:
                        e.queue_pos, e.qty_ahead, e.level_rank = self._position(*loc, e.order_id)
                self.events.append(e)

    def _before(self, name: str, ev: dict) -> BookEvent:
        oid = ev["order_id"]
        e = BookEvent(name, ev["event"], oid, ev.get("limit_price"), ev.get("order_qty"), ev.get("timestamp"),
                      best_bid=self.best_bid(), best_ask=self.best_ask())
        loc = self.orders.get(oid)
        if loc is not None:
            side_name, price = loc
            side = self.side(side_name)
            e.prev_price, e.prev_qty = price, side[price][oid]
            e.at_touch = side_name == name and side.peekitem(0)[0] == price
            if e.kind == "delete":
                e.queue_pos, e.qty_ahead, e.level_rank = self._position(side_name, price, oid)
        return e

    def _position(self, name: str, price: Decimal, oid: str) -> tuple[int, Decimal, int]:
        side = self.side(name)
        pos, ahead = 0, ZERO
        for o, q in side[price].items():
            if o == oid:
                break
            pos += 1
            ahead += q
        return pos, ahead, side.index(price)


# -- trades ------------------------------------------------------------------

@dataclass(slots=True)
class Trade:
    trade_id: int
    symbol: str
    recv_ns: int
    ts_ns: int
    taker_side: str
    price: Decimal
    qty: Decimal
    ord_type: str
    matched: Decimal = ZERO
    event_ids: list = field(default_factory=list)

    @property
    def remaining(self) -> Decimal:
        return self.qty - self.matched


_RECV = re.compile(r'^\{"recv_ns":\s*(\d+)')


def read_public(paths: Iterable[Path]) -> Iterator[tuple[int, dict | None]]:
    """Yield (recv_ns, trade message or None) for every line of public recordings.

    Only lines that mention "trade" are JSON-parsed; the L2 book lines are skipped
    cheaply but still give a receive time, which is what feed coverage needs.
    """
    for path in paths:
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            try:
                for line in fh:
                    m = _RECV.match(line)
                    if not m:
                        continue
                    msg = None
                    if '"trade"' in line:
                        rec = loads(line)
                        msg = rec.get("msg")
                        if not msg or msg.get("channel") != "trade":
                            msg = None
                    yield int(m.group(1)), msg
            except (EOFError, json.JSONDecodeError, UnicodeDecodeError):
                continue  # truncated tail: keep what was read, go to the next file


class TradeIndex:
    """All trades, indexed by (symbol, book side hit, price), plus trade-feed health.

    Health is the `trades` feed of toxicflow.validity: t is healthy when it lies inside a valid
    trade-feed interval (stream live, trade_ids contiguous, no unusable or conflicting print).
    """

    def __init__(self, records: Iterable[tuple[int, dict | None]], feed: Validity):
        seen: dict[tuple[str, int], Trade] = {}
        for recv_ns, msg in records:
            if msg is None or msg.get("type") not in ("update", "snapshot"):
                continue
            for t in msg.get("data", ()):
                key = (t["symbol"], int(t["trade_id"]))
                if key not in seen:
                    seen[key] = Trade(int(t["trade_id"]), t["symbol"], recv_ns, parse_ts_ns(t["timestamp"]),
                                      t["side"], t["price"], t["qty"], t.get("ord_type", ""))
        self.trades = sorted(seen.values(), key=lambda t: (t.symbol, t.ts_ns, t.trade_id))
        self.feed = feed
        self._index: dict[tuple, tuple[list[int], list[Trade]]] = {}
        for t in self.trades:  # already in ts order within a symbol
            k = (t.symbol, MAKER_SIDE[t.taker_side], t.price)
            ts_list, tr = self._index.setdefault(k, ([], []))
            ts_list.append(t.ts_ns)
            tr.append(t)

    @classmethod
    def from_files(cls, paths: Iterable[Path], feed: Validity | None = None, gap_s: float = GAP_S) -> "TradeIndex":
        paths = list(paths)
        if feed is None:
            feed = Validity.from_files(public_files=paths, gap_ns=int(gap_s * S))
        return cls(read_public(paths), feed)

    def healthy(self, symbol: str, ts_ns: int) -> bool:
        return self.feed.covers(TRADES, symbol, ts_ns)

    def candidates(self, symbol: str, side: str, price: Decimal, ts_ns: int, window_ns: int) -> list[Trade]:
        """Unconsumed trades that hit `side` at `price` within the window, closest first."""
        ts_list, tr = self._index.get((symbol, side, price), ((), ()))
        lo = bisect.bisect_left(ts_list, ts_ns - window_ns)
        hi = bisect.bisect_right(ts_list, ts_ns + window_ns)
        found = [t for t in tr[lo:hi] if t.remaining > 0]
        found.sort(key=lambda t: (abs(t.ts_ns - ts_ns), t.trade_id))
        return found


# -- builder -----------------------------------------------------------------

@dataclass(slots=True, eq=False)
class _Pending:
    """A reduction at the touch waiting for its trade match to be decided."""
    row: list
    sym: str
    side: str
    price: Decimal
    anchor: int
    removed: Decimal
    fill: str
    done: bool = False


class EventLogBuilder:
    """Feed L3 records in order; each event row goes to `emit` (a list in EVENT_COLUMNS order).

    Rows are emitted in stream order. A reduction at the touch is held until the
    exchange clock is 2 x match_window past it, so every event that could compete
    for the same trades has been seen; a trade then goes to the event closest to it
    in time, not to whichever event happened to come first.
    """

    def __init__(self, trades: TradeIndex, emit: Callable[[list], None], validity: Validity,
                 match_window_ms: float = 100, reentry_age_ms: float = 100, refill_window_s: float = 60):
        self.trades = trades
        self.emit = emit
        self.window_ns = int(match_window_ms * 1e6)
        self.reentry_ns = int(reentry_age_ms * 1e6)
        self.refill_ns = int(refill_window_s * S)
        self.validity = validity
        self.meta: dict | None = None
        self.books: dict[str, EventL3Book] = {}
        self.msg_id = -1
        self.event_id = 0
        self._deleted: dict[str, OrderedDict] = {}  # symbol -> order_id -> ts of its delete
        self.match_dts: dict[str, list[int]] = {}  # symbol -> trade ts - event ts of each matched trade
        self._rows: deque = deque()  # rows in stream order: list (final) or _Pending
        self._due: list = []  # heap of (anchor + 2 * window, event_id, _Pending)
        self._waiting: dict[tuple, list[_Pending]] = {}  # (sym, side, price) -> unresolved reductions
        self._clock: int | None = None

    def feed(self, rec: StreamRecord) -> None:
        """One record of the L3 stream (RecordingReader order). Gap and truncation markers need no
        handling here: the validity table already ends the intervals they break."""
        self.msg_id += 1
        if rec.kind == KIND_META:
            if self.meta is not None and (self.meta.get("pairs") != rec.payload.get("pairs")
                                          or self.meta.get("depth") != rec.payload.get("depth")):
                self.books.clear()
            self.meta = rec.payload
            return
        msg = rec.payload
        if rec.kind != KIND_MSG or msg.get("channel") != "level3" or msg.get("type") not in ("snapshot", "update"):
            return
        if self.meta is None:
            raise ValueError("level3 message before any meta line; can't get pair precision")
        pos = rec.pos
        for item in msg["data"]:
            sym = item["symbol"]
            book = self.books.get(sym)
            if book is None:
                p = self.meta["pairs"][sym]
                book = self.books[sym] = EventL3Book(PairInfo(sym, p["price_precision"], p["qty_precision"]),
                                                     self.meta["depth"])
            book.apply(msg["type"], item)
            valid = self.validity.item_interval(L3, sym, pos) is not None
            self._on_item(rec.recv_ns, msg["type"], item, book, valid)

    def finish(self) -> None:
        self._resolve(None)

    def _on_item(self, recv_ns: int, msg_type: str, item: dict, book: EventL3Book, valid: bool) -> None:
        sym = item["symbol"]
        item_ts = parse_ts_ns(item.get("timestamp"))
        if book.last_result is None:  # update before any snapshot: the book could not apply it
            for name in ("bids", "asks"):
                for ev in item.get(name, ()):
                    e = BookEvent(name, ev["event"], ev["order_id"], ev.get("limit_price"), ev.get("order_qty"),
                                  ev.get("timestamp"))
                    self._write(sym, recv_ns, item_ts, e, ("unknown", "unsynced"), False)
        else:
            for e in book.events:
                self._write(sym, recv_ns, item_ts, e, self._classify(sym, item_ts, e, valid), valid)
        if item_ts is not None:
            self._clock = item_ts if self._clock is None else max(self._clock, item_ts)
            self._resolve(self._clock)

    def _classify(self, sym, item_ts, e: BookEvent, valid: bool):
        """-> (action, evidence), or a _Pending (row filled in later) for a reduction at the touch."""
        if e.kind == "snapshot":
            return "snapshot", "snapshot"
        deleted = self._deleted.setdefault(sym, OrderedDict())
        if item_ts is not None:
            while deleted and next(iter(deleted.values())) < item_ts - self.refill_ns:
                deleted.popitem(last=False)
        event_ts = parse_ts_ns(e.event_ts)

        if e.kind == "add":
            if e.prev_price is not None or e.order_id in deleted:
                return "refill", "readd"
            if event_ts is not None and item_ts is not None and item_ts - event_ts >= self.reentry_ns:
                return "reentry", "old_timestamp"
            return "new", "fresh"

        if e.kind == "delete":
            deleted[e.order_id] = item_ts if item_ts is not None else 0
        if e.prev_qty is None:
            return "unknown", "unknown_order"
        if e.kind == "modify":
            if e.price != e.prev_price:
                return "amend", "price_change"
            if e.qty > e.prev_qty:
                return "refill", "qty_up"
            if e.qty == e.prev_qty:
                return "unknown", "qty_unchanged"
            removed, fill = e.prev_qty - e.qty, "partial_fill"
        else:
            removed, fill = e.prev_qty, "fill"

        if not e.at_touch:
            return "cancel", "not_at_touch"
        if not valid:
            return "unknown", "book_invalid"
        anchor = event_ts if event_ts is not None else item_ts
        if anchor is None:
            return "unknown", "no_timestamp"
        return _Pending([], sym, e.side, e.prev_price, anchor, removed, fill)

    def _match(self, p: _Pending) -> None:
        """Decide one held reduction. A trade is skipped if another unresolved reduction is closer to it."""
        rivals = [q for q in self._waiting.get((p.sym, p.side, p.price), ()) if q is not p]
        cands = [t for t in self.trades.candidates(p.sym, p.side, p.price, p.anchor, self.window_ns)
                 if not any(abs(t.ts_ns - q.anchor) < abs(t.ts_ns - p.anchor) for q in rivals)]
        avail = sum((t.remaining for t in cands), ZERO)
        r = p.row
        if avail >= p.removed:
            used, need = [], p.removed
            for t in cands:
                take = min(need, t.remaining)
                t.matched += take
                t.event_ids.append(r[0])
                used.append(t)
                self.match_dts.setdefault(p.sym, []).append(t.ts_ns - p.anchor)
                need -= take
                if need == 0:
                    break
            r[19:24] = [p.fill, "trade_match", dec(p.removed), ";".join(str(t.trade_id) for t in used),
                        str(used[0].ts_ns - p.anchor)]
        elif avail > 0:
            r[19:21] = ["unknown", "trades_partial"]
        elif self.trades.healthy(p.sym, p.anchor):
            r[19:21] = ["cancel", "no_trade"]
        else:
            r[19:21] = ["unknown", "no_trade_coverage"]
        p.done = True

    def _resolve(self, clock: int | None) -> None:
        """Decide every held reduction whose window has closed (all of them when clock is None), then flush rows."""
        while self._due and (clock is None or self._due[0][0] < clock):
            _, _, p = heapq.heappop(self._due)
            self._match(p)
            self._waiting[(p.sym, p.side, p.price)].remove(p)
        while self._rows and (isinstance(self._rows[0], list) or self._rows[0].done):
            r = self._rows.popleft()
            self.emit(r if isinstance(r, list) else r.row)

    def _write(self, sym, recv_ns, item_ts, e: BookEvent, cls, valid: bool) -> None:
        if e.kind == "add" or e.kind == "snapshot":
            delta = e.qty
        elif e.kind == "delete":
            delta = None if e.prev_qty is None else -e.prev_qty
        elif e.prev_qty is None or e.price != e.prev_price:
            delta = e.qty
        else:
            delta = e.qty - e.prev_qty
        action, evidence = ("", "") if isinstance(cls, _Pending) else cls
        row = [
            self.event_id, self.msg_id, sym, recv_ns, opt(item_ts), opt(parse_ts_ns(e.event_ts)), SIDE[e.side],
            e.kind, e.order_id, dec(e.price), dec(e.qty), dec(e.prev_price), dec(e.prev_qty), dec(delta),
            opt(e.queue_pos), dec(e.qty_ahead), opt(e.level_rank), dec(e.best_bid), dec(e.best_ask),
            action, evidence, "", "", "", int(valid),
        ]
        if isinstance(cls, _Pending):
            cls.row = row
            self._rows.append(cls)
            heapq.heappush(self._due, (cls.anchor + 2 * self.window_ns, self.event_id, cls))
            self._waiting.setdefault((sym, cls.side, cls.price), []).append(cls)
        else:
            self._rows.append(row)
        self.event_id += 1

    # -- trades table ----------------------------------------------------------

    def trade_rows(self) -> Iterator[list]:
        """Every trade, with what it matched and whether the L3 book was valid at its exchange time."""
        for t in sorted(self.trades.trades, key=lambda t: (t.ts_ns, t.symbol, t.trade_id)):
            l3_valid = self.validity.interval_at(L3, t.symbol, t.ts_ns) is not None
            yield [t.trade_id, t.symbol, t.recv_ns, t.ts_ns, t.taker_side, SIDE[MAKER_SIDE[t.taker_side]],
                   dec(t.price), dec(t.qty), t.ord_type, dec(t.matched), ";".join(map(str, t.event_ids)),
                   int(l3_valid)]
