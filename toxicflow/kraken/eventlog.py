"""Event log (pipeline stage `eventlog`): every L3 order event and every trade, linked to each other.

One pass over the L3 recordings, in stream order, through SimL3Book (the simulator's book, so both see
the same queue rules and checksums). Validity comes from toxicflow.validity: a row is valid iff its
message lies inside a valid L3 interval (D2, D3). Reductions are labeled by
toxicflow.execsim.trades.Attributor, the one fill/cancel matcher (D29): a trade explains a reduction
when it hit the same book side at the same price, stamped in the reduction's ITEM microsecond (or the
measured +1 µs of a sweep's later prints). The per-order `timestamp` is kept as `order_ts_ns` for
reference only (D1, review §4.1).

Outputs (write_outputs):

events.parquet       one row per order event, snapshot orders included, sorted by
                     (msg_id, symbol, in_msg_idx), which is stream order
  msg_id             the message's position (toxicflow.execsim.reader.msg_pos: hour*1e9 + line);
                     ties the row to the validity table's start_pos / end_pos
  in_msg_idx         index of the event in its item (bids first, then asks, as sent)
  exchange_ts_ns     the item's timestamp: the clock of every analysis (D1)
  order_ts_ns        the event's own `timestamp` field (often the order's original time)
  recv_ns            local receive time of the message
  msg_type, event    snapshot | update; snapshot | add | modify | delete
  side               +1 bid, -1 ask
  price_ticks, qty_lots, price, qty         the event's values (ints exact; floats for convenience)
  prev_price_ticks, prev_qty_lots           the order before the event (null: ID not on the book)
  qty_delta_lots     visible size change of the order (null when the order was unknown)
  queue_pos, qty_ahead_lots, level_rank     0-based place in its level, quantity ahead of it, and
                     1-based rank of its level (1 = touch); after the event for snapshot/add/modify,
                     before it for delete; null when not on the book
  best_bid_ticks, best_ask_ticks            just before the event
  at_touch           the order was at the best price of its side just before the event
  action             see LABELS below
  is_refill          the add is a depth re-entry (`reentry`): not a market action
  delete_kind        fill | cancel | unknown, for deletes
  reduction_kind     fill | cancel | unknown, for quantity-reducing modifies (`modify_down`)
  evidence           which rule fired
  matched_qty_lots, trade_ids               trade volume the reduction consumed, and those trades
  valid              the item lies inside a valid L3 interval

trades.parquet       one row per trade print (first sighting), sorted by (symbol, exchange_ts_ns, trade_id)
  taker_side / maker_side +1/-1, matched_qty_lots, event_msg_ids / event_in_msg_idx (the reductions
  that consumed it), l3_valid (inside a valid L3 interval at its exchange time), feed_valid (inside a
  valid trade-feed interval), hidden_liquidity = matched_qty < qty (null when not l3_valid)

top_of_book.parquet  best bid/ask, their sizes, mid, spread in ticks and microprice
                     (bid*ask_size + ask*bid_size) / (bid_size + ask_size), one row each time any of
                     them (or `valid`) changes, after the item is applied; sorted by (msg_id, symbol)

summary.json         reconciliation checks (row counts vs raw events, fill-labeled volume vs trade
                     volume per price, unknown and hidden-liquidity shares, with warnings above 3%)
                     and the reentry evidence

LABELS (`action`):
  snapshot       order listed in a snapshot (a consumer resets its book at a snapshot msg_id)
  new            add of a fresh order
  reentry        a level came back into the subscribed depth and Kraken re-sent its orders as adds
                 (is_refill). Rule (D30, from the 12 h evidence): an add that lands at the deepest
                 level of its side, whose ID was dropped by depth truncation earlier, or whose own
                 timestamp is >= 100 ms older than its item
  add_old_ts     add with an old own timestamp that does not fit the reentry rule
  readd          add of an ID that was deleted within 60 s, or dropped by truncation, not at the deepest level
  duplicate_add  add of an ID already on the book
  size_up        modify that raises qty at the same price (loses its place)
  amend          modify that moves the order to another price
  modify_same    modify that changes nothing visible
  modify_down    modify that lowers qty at the same price: a reduction (reduction_kind)
  delete         delete (delete_kind)
  unknown_order  modify of an ID not on the book
  unsynced       event while the book had no snapshot to apply it to

Reduction kinds (delete_kind / reduction_kind), with `evidence`:
  fill     trade_confirmed / trade_plausible: trades cover the whole reduction
  cancel   no_trade: at the touch, no trade, trade feed healthy; not_at_touch: cannot be an execution
  unknown  trades_partial, no_trade_coverage (feed hole), book_invalid, unknown_order,
           dropped_by_truncation
"""

from __future__ import annotations

import json
from collections import Counter, OrderedDict, defaultdict
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

import pyarrow as pa

from toxicflow.bookquery.units import decimal_to_ticks
from toxicflow.conventions import ASK, BID, MS, S, US
from toxicflow.conventions import parse_ts_ns as _parse_ts_ns
from toxicflow.execsim.models import Evidence
from toxicflow.execsim.reader import KIND_META, KIND_MSG, StreamRecord
from toxicflow.execsim.sim_book import BookEvent, SimL3Book
from toxicflow.execsim.trades import Attributor, TradeIndex, is_plausible_execution
from toxicflow.kraken.book import PairInfo
from toxicflow.parquet_io import ChunkedWriter, content_hash, write_table
from toxicflow.validity import L3, TRADES, Validity

EVENTS_FILE = "events.parquet"
TRADES_FILE = "trades.parquet"
TOB_FILE = "top_of_book.parquet"
SUMMARY_FILE = "summary.json"

REENTRY_AGE_NS = 100 * MS
READD_WINDOW_NS = 60 * S
WARN_SHARE = 0.03
FLUSH_ROWS = 200_000

SIDE_CODE = {"bids": BID, "asks": ASK}
_FILLED = (Evidence.TRADE_CONFIRMED, Evidence.TRADE_PLAUSIBLE)

EVENT_SCHEMA = pa.schema([
    ("symbol", pa.string()), ("msg_id", pa.int64()), ("in_msg_idx", pa.int32()),
    ("exchange_ts_ns", pa.int64()), ("order_ts_ns", pa.int64()), ("recv_ns", pa.int64()),
    ("msg_type", pa.string()), ("event", pa.string()), ("order_id", pa.string()), ("side", pa.int8()),
    ("price_ticks", pa.int64()), ("qty_lots", pa.int64()), ("price", pa.float64()), ("qty", pa.float64()),
    ("prev_price_ticks", pa.int64()), ("prev_qty_lots", pa.int64()), ("qty_delta_lots", pa.int64()),
    ("queue_pos", pa.int32()), ("qty_ahead_lots", pa.int64()), ("level_rank", pa.int32()),
    ("best_bid_ticks", pa.int64()), ("best_ask_ticks", pa.int64()), ("at_touch", pa.bool_()),
    ("action", pa.string()), ("is_refill", pa.bool_()), ("delete_kind", pa.string()),
    ("reduction_kind", pa.string()), ("evidence", pa.string()), ("matched_qty_lots", pa.int64()),
    ("trade_ids", pa.list_(pa.int64())), ("valid", pa.bool_()),
])
TRADE_SCHEMA = pa.schema([
    ("symbol", pa.string()), ("trade_id", pa.int64()), ("exchange_ts_ns", pa.int64()), ("recv_ns", pa.int64()),
    ("taker_side", pa.int8()), ("maker_side", pa.int8()), ("price_ticks", pa.int64()), ("qty_lots", pa.int64()),
    ("price", pa.float64()), ("qty", pa.float64()), ("ord_type", pa.string()), ("matched_qty_lots", pa.int64()),
    ("event_msg_ids", pa.list_(pa.int64())), ("event_in_msg_idx", pa.list_(pa.int32())),
    ("l3_valid", pa.bool_()), ("feed_valid", pa.bool_()), ("hidden_liquidity", pa.bool_()),
])
TOB_SCHEMA = pa.schema([
    ("symbol", pa.string()), ("msg_id", pa.int64()), ("exchange_ts_ns", pa.int64()), ("recv_ns", pa.int64()),
    ("bid_ticks", pa.int64()), ("ask_ticks", pa.int64()), ("bid_size_lots", pa.int64()),
    ("ask_size_lots", pa.int64()), ("bid", pa.float64()), ("ask", pa.float64()), ("bid_size", pa.float64()),
    ("ask_size", pa.float64()), ("mid", pa.float64()), ("spread_ticks", pa.int64()),
    ("microprice", pa.float64()), ("valid", pa.bool_()),
])


def parse_ts_ns(ts) -> int | None:
    """Item/event timestamp -> ns; None for a missing or unparseable one (such items are never valid)."""
    if ts is None:
        return None
    if isinstance(ts, int):
        return ts
    try:
        return _parse_ts_ns(ts)
    except ValueError:
        return None


class _Sink:
    """Columns of one table, flushed in chunks to a Parquet file (or kept in memory when path is None)."""

    def __init__(self, schema: pa.Schema, path: Path | None, sort_keys: list[str]):
        self.schema = schema
        self.sort = [(k, "ascending") for k in sort_keys]
        self.cols: dict[str, list] = {f.name: [] for f in schema}
        self.n = 0
        self.writer = ChunkedWriter(path, schema) if path is not None else None
        self.chunks: list[pa.Table] = []

    def add(self, row: tuple) -> None:
        for col, v in zip(self.cols.values(), row):
            col.append(v)
        self.n += 1

    def flush(self) -> None:
        if not self.n:
            return
        table = pa.table({f.name: pa.array(self.cols[f.name], type=f.type) for f in self.schema},
                         schema=self.schema).sort_by(self.sort)
        if self.writer is not None:
            self.writer.write(table)
        else:
            self.chunks.append(table)
        self.cols = {f.name: [] for f in self.schema}
        self.n = 0

    def close(self) -> pa.Table | None:
        self.flush()
        if self.writer is not None:
            self.writer.close()
            return None
        return pa.concat_tables(self.chunks) if self.chunks else self.schema.empty_table()


@dataclass
class _Symbol:
    book: SimL3Book
    pair: PairInfo
    deleted: OrderedDict = field(default_factory=OrderedDict)  # oid -> item ts of its delete (READD window)
    truncated: set = field(default_factory=set)  # IDs dropped by depth truncation and not re-added since
    last_tob: tuple | None = None
    stats: Counter = field(default_factory=Counter)
    near_misses: set = field(default_factory=set)  # (side, price, µs) of reductions just behind the touch


class EventLogBuilder:
    """Feed L3 records in stream order (RecordingReader), then finish(); see the module docstring.

    out_dir=None keeps the tables in memory (tests): finish() returns them.
    """

    def __init__(self, trades: TradeIndex, validity: Validity, out_dir: Path | str | None = None,
                 symbols=None):
        self.trades = trades
        self.validity = validity
        self.attributor = Attributor(trades)
        self.symbols = None if symbols is None else set(symbols)
        self.out_dir = None if out_dir is None else Path(out_dir)
        tmp = (lambda name: self.out_dir / name) if self.out_dir is not None else (lambda name: None)
        self.events = _Sink(EVENT_SCHEMA, tmp(EVENTS_FILE), ["msg_id", "symbol", "in_msg_idx"])
        self.tob = _Sink(TOB_SCHEMA, tmp(TOB_FILE), ["msg_id", "symbol"])
        self.meta: dict | None = None
        self.syms: dict[str, _Symbol] = {}
        self.stats: dict[str, Counter] = defaultdict(Counter)  # survives book resets on a depth change

    # -- stream ------------------------------------------------------------------------------------

    def feed(self, rec: StreamRecord) -> None:
        if rec.kind == KIND_META:
            if self.meta is not None and (self.meta.get("pairs") != rec.payload.get("pairs")
                                          or self.meta.get("depth") != rec.payload.get("depth")):
                self.syms.clear()
            self.meta = rec.payload
            return
        if rec.kind != KIND_MSG:
            return  # gap / truncation markers: the validity table already ends the intervals they break
        msg = rec.payload
        msg_type = msg.get("type")
        if msg.get("channel") != "level3" or msg_type not in ("snapshot", "update"):
            return
        if self.meta is None:
            raise ValueError("level3 message before any meta line; can't get pair precision")
        for item in msg["data"]:
            sym = item.get("symbol")
            if self.symbols is not None and sym not in self.symbols:
                continue
            st = self._state(sym)
            valid = self.validity.item_interval(L3, sym, rec.pos) is not None
            result = st.book.apply(msg_type, item, position=rec)
            if valid and result is not True:  # the table and this book disagree: a bug, not data
                raise RuntimeError(f"{sym} item at {rec.file.name}:{rec.line_no} is trusted but its checksum "
                                   f"is {result!r}")
            item_ts = parse_ts_ns(item.get("timestamp"))
            stats = self.stats[sym]
            stats["items"] += 1
            stats["items_valid"] += valid
            raw = len(item.get("bids", ())) + len(item.get("asks", ()))
            stats[f"raw_events_{msg_type}"] += raw
            before = self.events.n
            if msg_type == "snapshot":
                self._snapshot_rows(st, sym, rec, item, item_ts, valid)
            elif result is None:
                self._unsynced_rows(st, sym, rec, item, item_ts)
            else:
                for ev in st.book.last_events:
                    self._event_row(st, sym, rec, ev, item_ts, valid)
            stats["rows"] += self.events.n - before
            stats["raw_events_not_applied"] += raw - (self.events.n - before)
            for oid in st.book.last_info.dropped_orders:
                st.truncated.add(oid)
            stats["orders_dropped_by_truncation"] += len(st.book.last_info.dropped_orders)
            self._top_of_book(st, sym, rec, item_ts, valid)
        if self.events.n >= FLUSH_ROWS:  # only between messages, so a chunk never splits a message
            self.events.flush()
            self.tob.flush()

    def _state(self, sym: str) -> _Symbol:
        st = self.syms.get(sym)
        if st is None:
            p = self.meta["pairs"][sym]
            pair = PairInfo(sym, int(p["price_precision"]), int(p["qty_precision"]))
            st = self.syms[sym] = _Symbol(SimL3Book(pair, int(self.meta["depth"])), pair)
        return st

    # -- rows --------------------------------------------------------------------------------------

    def _px(self, st: _Symbol, v: Decimal | None) -> int | None:
        return None if v is None else decimal_to_ticks(v, st.pair.price_precision)

    def _q(self, st: _Symbol, v: Decimal | None) -> int | None:
        return None if v is None else decimal_to_ticks(v, st.pair.qty_precision)

    def _snapshot_rows(self, st, sym, rec, item, item_ts, valid) -> None:
        where = {}
        for name in ("bids", "asks"):
            for rank, (_, level) in enumerate(st.book.side(name).items(), start=1):
                ahead = Decimal(0)
                for pos, (oid, q) in enumerate(level.items()):
                    where[oid] = (pos, ahead, rank)
                    ahead += q
        bb, ba = self._px(st, st.book.best_bid()), self._px(st, st.book.best_ask())
        idx = 0
        for name in ("bids", "asks"):
            for o in item.get(name, ()):
                pos, ahead, rank = where.get(o["order_id"], (None, None, None))
                price, qty = o["limit_price"], o["order_qty"]
                self.events.add((
                    sym, rec.pos, idx, item_ts, parse_ts_ns(o.get("timestamp")), rec.recv_ns, "snapshot", "snapshot",
                    o["order_id"], SIDE_CODE[name], self._px(st, price), self._q(st, qty), float(price), float(qty),
                    None, None, self._q(st, qty), pos, self._q(st, ahead), rank, bb, ba, rank == 1,
                    "snapshot", False, None, None, "snapshot", None, None, valid,
                ))
                idx += 1
                st.truncated.discard(o["order_id"])

    def _unsynced_rows(self, st, sym, rec, item, item_ts) -> None:
        idx = 0
        for name in ("bids", "asks"):
            for ev in item.get(name, ()):
                price, qty = ev.get("limit_price"), ev.get("order_qty")
                self.events.add((
                    sym, rec.pos, idx, item_ts, parse_ts_ns(ev.get("timestamp")), rec.recv_ns, "update",
                    ev.get("event"), ev.get("order_id"), SIDE_CODE[name], self._px(st, price), self._q(st, qty),
                    None if price is None else float(price), None if qty is None else float(qty),
                    None, None, None, None, None, None, None, None, None,
                    "unsynced", False, "unknown" if ev.get("event") == "delete" else None, None, "unsynced",
                    None, None, False,
                ))
                idx += 1

    def _event_row(self, st: _Symbol, sym: str, rec: StreamRecord, ev: BookEvent, item_ts, valid: bool) -> None:
        order_ts = parse_ts_ns(ev.event_timestamp)
        known = ev.qty_before is not None
        best = ev.best_bid_before if ev.side == "bids" else ev.best_ask_before
        at_touch = known and ev.price_before == best
        if ev.kind == "delete":
            pos, ahead, rank = ev.queue_index_before, ev.qty_ahead_before, ev.level_rank_before
            delta = -ev.qty_before if known else None
        else:
            pos, ahead, rank = ev.queue_index_after, ev.qty_ahead_after, ev.level_rank_after
            delta = ev.qty if ev.kind == "add" else (ev.qty - ev.qty_before if known else None)

        is_refill = False
        delete_kind = reduction_kind = matched = tids = None
        if ev.kind == "add":
            action, evidence = self._add_label(st, ev, item_ts, order_ts, known)
            is_refill = action == "reentry"
            st.truncated.discard(ev.order_id)
            st.deleted.pop(ev.order_id, None)
        elif ev.kind == "modify" and not known:
            action, evidence = "unknown_order", "unknown_order"
        elif ev.kind == "modify" and ev.price != ev.price_before:
            action, evidence = "amend", "price_change"
        elif ev.kind == "modify" and ev.qty > ev.qty_before:
            action, evidence = "size_up", "qty_up"
        elif ev.kind == "modify" and ev.qty == ev.qty_before:
            action, evidence = "modify_same", "qty_unchanged"
        else:  # delete, or modify down at the same price
            action = "delete" if ev.kind == "delete" else "modify_down"
            if ev.kind == "delete" and item_ts is not None:
                self._remember_delete(st, ev.order_id, item_ts)
            kind, evidence, matched, tids = self._reduction(st, sym, rec, ev, item_ts, valid, known)
            if ev.kind == "delete":
                delete_kind = kind
            else:
                reduction_kind = kind
        self.events.add((
            sym, rec.pos, ev.event_index, item_ts, order_ts, rec.recv_ns, "update", ev.kind, ev.order_id,
            SIDE_CODE[ev.side], self._px(st, ev.price), self._q(st, ev.qty), float(ev.price), float(ev.qty),
            self._px(st, ev.price_before), self._q(st, ev.qty_before), self._q(st, delta), pos, self._q(st, ahead),
            rank, self._px(st, ev.best_bid_before), self._px(st, ev.best_ask_before), at_touch,
            action, is_refill, delete_kind, reduction_kind, evidence, matched, tids, valid,
        ))

    def _add_label(self, st: _Symbol, ev: BookEvent, item_ts, order_ts, known: bool) -> tuple[str, str]:
        if known:
            return "duplicate_add", "id_on_book"
        deepest = ev.level_rank_after is not None and ev.level_rank_after == ev.levels_after
        old = order_ts is not None and item_ts is not None and item_ts - order_ts >= REENTRY_AGE_NS
        was_truncated = ev.order_id in st.truncated
        if deepest and was_truncated:
            return "reentry", "truncated_id_at_deepest"
        if deepest and old:
            return "reentry", "old_ts_at_deepest"
        if old:
            return "add_old_ts", "old_ts_not_deepest"
        if was_truncated:
            return "readd", "truncated_id_not_deepest"
        if ev.order_id in st.deleted:
            return "readd", "recently_deleted"
        return "new", "fresh"

    def _remember_delete(self, st: _Symbol, oid: str, item_ts: int) -> None:
        d = st.deleted
        d[oid] = item_ts
        d.move_to_end(oid)
        while d and next(iter(d.values())) < item_ts - READD_WINDOW_NS:
            d.popitem(last=False)

    def _reduction(self, st, sym, rec, ev: BookEvent, item_ts, valid: bool, known: bool):
        """-> (kind, evidence, matched lots, trade ids) for a delete or a modify down."""
        if not known:
            return "unknown", "unknown_order", None, None
        if not valid:
            return "unknown", "book_invalid", None, None
        if not is_plausible_execution(ev):
            if ev.dropped_by_truncation:
                return "unknown", "dropped_by_truncation", None, None
            if ev.level_rank_before is not None and ev.level_rank_before <= 3 and item_ts is not None:
                st.near_misses.add((ev.side, ev.price_before, item_ts // US * US))
            return "cancel", "not_at_touch", None, None
        parts = self.attributor.attribute(ev, sym, item_ts, key=(rec.pos, ev.event_index))
        covered = sum((p.qty for p in parts if p.evidence in _FILLED), Decimal(0))
        tids = [i for p in parts for i in p.trade_ids] or None
        matched = self._q(st, covered) if covered else None
        if covered == ev.reduction:
            exact = all(p.evidence is Evidence.TRADE_CONFIRMED for p in parts)
            return "fill", "trade_confirmed" if exact else "trade_plausible", matched, tids
        if covered:
            return "unknown", "trades_partial", matched, tids
        if any(p.evidence is Evidence.TRADE_ABSENT for p in parts):
            return "cancel", "no_trade", None, None
        return "unknown", "no_trade_coverage", None, None

    def _top_of_book(self, st: _Symbol, sym: str, rec: StreamRecord, item_ts, valid: bool) -> None:
        book = st.book
        bid, ask = book.best_bid(), book.best_ask()
        bs = book.touch_qty("bids") if bid is not None else None
        az = book.touch_qty("asks") if ask is not None else None
        key = (bid, ask, bs, az, valid)
        if key == st.last_tob:
            return
        st.last_tob = key
        mid = spread = micro = None
        if bid is not None and ask is not None:
            mid = float((bid + ask) / 2)
            spread = self._px(st, ask - bid)
            micro = float((bid * az + ask * bs) / (bs + az))
        self.tob.add((
            sym, rec.pos, item_ts, rec.recv_ns, self._px(st, bid), self._px(st, ask), self._q(st, bs),
            self._q(st, az), None if bid is None else float(bid), None if ask is None else float(ask),
            None if bs is None else float(bs), None if az is None else float(az), mid, spread, micro, valid,
        ))

    # -- finish ------------------------------------------------------------------------------------

    def trades_table(self) -> pa.Table:
        used = self.attributor.used()
        links = self.attributor.links
        rows = []
        for sym in sorted(self.trades.trades):
            pair = self._pair(sym)
            for t in sorted(self.trades.trades[sym], key=lambda t: (t.ts_ns, t.trade_id is None, t.trade_id or 0,
                                                                     t.ref)):
                k = (sym, t.ref)
                m = used.get(k, Decimal(0))
                l3_valid = self.validity.interval_at(L3, sym, t.ts_ns) is not None
                taker = None if t.taker_side is None else (BID if t.taker_side.value == "buy" else ASK)
                ks = links.get(k, ())
                rows.append((
                    sym, t.trade_id, t.ts_ns, t.recv_ns, taker, None if taker is None else -taker,
                    decimal_to_ticks(t.price, pair.price_precision) if pair else None,
                    decimal_to_ticks(t.qty, pair.qty_precision) if pair else None, float(t.price), float(t.qty),
                    t.ord_type, decimal_to_ticks(m, pair.qty_precision) if pair else None,
                    [a for a, _ in ks], [b for _, b in ks], l3_valid,
                    self.validity.covers(TRADES, sym, t.ts_ns), (m < t.qty) if l3_valid else None,
                ))
        cols = list(zip(*rows)) if rows else [[] for _ in TRADE_SCHEMA]
        return pa.table({f.name: pa.array(list(c), type=f.type) for f, c in zip(TRADE_SCHEMA, cols)},
                        schema=TRADE_SCHEMA)

    def _pair(self, sym: str) -> PairInfo | None:
        st = self.syms.get(sym)
        if st is not None:
            return st.pair
        p = (self.meta or {}).get("pairs", {}).get(sym)
        return None if p is None else PairInfo(sym, int(p["price_precision"]), int(p["qty_precision"]))

    def finish(self) -> dict:
        """Flush everything. Returns {"events", "trades", "top_of_book": table or path, "summary": dict}."""
        events = self.events.close()
        tob = self.tob.close()
        trades = self.trades_table()
        out = {"events": events, "top_of_book": tob, "trades": trades}
        if self.out_dir is not None:
            write_table(trades, self.out_dir / TRADES_FILE)
            out["events"] = self.out_dir / EVENTS_FILE
            out["top_of_book"] = self.out_dir / TOB_FILE
        out["summary"] = summarize(events if events is not None else self.out_dir / EVENTS_FILE, trades, self)
        meta = self.meta or {}
        out["summary"]["meta"] = {"depth": meta.get("depth"), "pairs": {
            s: meta.get("pairs", {}).get(s) for s in sorted(self.stats) if s in meta.get("pairs", {})}}
        out["summary"]["content_hash"] = {"events": content_hash(events if events is not None else out["events"]),
                                          "trades": content_hash(trades),
                                          "top_of_book": content_hash(tob if tob is not None else out["top_of_book"])}
        if self.out_dir is not None:
            (self.out_dir / SUMMARY_FILE).write_text(json.dumps(out["summary"], indent=2, sort_keys=True) + "\n",
                                                     encoding="utf-8")
        return out


def _read(path: Path, columns=None, filters=None) -> pa.Table:
    """Read columns; strings come back dictionary-encoded (pandas categoricals: small for 10M rows)."""
    import pyarrow.parquet as pq
    strings = [f.name for f in EVENT_SCHEMA if f.type == pa.string() and (columns is None or f.name in columns)]
    return pq.read_table(path, columns=columns, read_dictionary=strings, filters=filters)


# -- reconciliation ----------------------------------------------------------------------------------------

_SUMMARY_COLUMNS = ["symbol", "event", "action", "is_refill", "delete_kind", "reduction_kind", "evidence",
                    "side", "prev_price_ticks", "prev_qty_lots", "qty_delta_lots", "matched_qty_lots", "valid",
                    "at_touch", "queue_pos"]


def _share(n, d):
    return None if not d else n / d


def _symbol_rows(events: pa.Table | Path, sym: str):
    """(row count, valid rows as pandas) of one symbol: from a table, or read from the file with filters so
    that only one symbol's valid rows are ever in memory."""
    if isinstance(events, pa.Table):
        ev = events.select(_SUMMARY_COLUMNS).to_pandas()
        e = ev[ev["symbol"] == sym]
        n, v = len(e), e[e["valid"]]
    else:
        n = _read(events, ["symbol"]).column(0).to_pandas().eq(sym).sum()
        v = _read(events, _SUMMARY_COLUMNS, filters=[("symbol", "==", sym), ("valid", "==", True)]).to_pandas()
    for c in ("event", "action", "delete_kind", "reduction_kind", "evidence"):
        v[c] = v[c].astype("category")
    return int(n), v


def summarize(events: pa.Table | Path, trades: pa.Table, builder: EventLogBuilder | None = None) -> dict:
    """Reconciliation checks; `warnings` lists every share above WARN_SHARE (3%). `events` is the table or
    the path of events.parquet."""
    tr = trades.to_pandas()
    if isinstance(events, pa.Table):
        syms = set(events.column("symbol").to_pylist())
    else:
        syms = set(_read(events, ["symbol"]).column(0).to_pandas().unique())
    out: dict = {"symbols": {}, "warnings": []}
    for sym in sorted(syms | set(tr["symbol"])):
        n_rows, v = _symbol_rows(events, sym)
        t = tr[tr["symbol"] == sym]
        s: dict = {}
        st = builder.stats.get(sym, Counter()) if builder is not None else Counter()
        s["rows"] = {"events": n_rows, "valid": int(len(v)), **{k: int(n) for k, n in sorted(st.items())}}
        if builder is not None:
            s["rows"]["rows_equal_raw_events"] = bool(
                st["rows"] == st["raw_events_snapshot"] + st["raw_events_update"] - st["raw_events_not_applied"])
        s["actions_valid"] = {k: int(n) for k, n in v["action"].value_counts().sort_index().items() if n}
        s["add_evidence_valid"] = {k: int(n) for k, n in
                                   v[v["event"] == "add"]["evidence"].value_counts().sort_index().items() if n}
        red = v[v["action"].isin(["delete", "modify_down"])].copy()
        red["kind"] = red["delete_kind"].astype(object).fillna(red["reduction_kind"].astype(object))
        red["lots"] = -red["qty_delta_lots"].fillna(0)
        s["reductions_valid"] = _kinds(red)
        touch = red[red["at_touch"].fillna(False).astype(bool)]
        s["reductions_valid_at_touch"] = _kinds(touch)
        s["reduction_evidence_valid"] = {f"{a}|{b}": int(n) for (a, b), n in
                                         red.groupby(["action", "evidence"], observed=True).size().sort_index().items()}
        fills = red[red["kind"] == "fill"]
        # FIFO check: an execution reaches the front order first, so a fill should have nothing ahead of it
        s["fills_not_at_front"] = int((fills["queue_pos"].fillna(0) > 0).sum())
        unk = s["reductions_valid"]["share_count"].get("unknown", 0.0)
        if unk > WARN_SHARE:
            out["warnings"].append(f"{sym}: unknown share of valid reductions {unk:.2%} > {WARN_SHARE:.0%}")

        tv = t[t["l3_valid"]]
        hidden = tv["hidden_liquidity"].astype(bool)
        s["trades"] = {
            "n": int(len(t)), "l3_valid": int(len(tv)), "feed_valid": int(t["feed_valid"].sum()),
            "hidden_liquidity": int(hidden.sum()), "hidden_share": _share(int(hidden.sum()), len(tv)),
            "volume_lots": int(tv["qty_lots"].sum()), "matched_lots": int(tv["matched_qty_lots"].sum()),
            "unmatched_volume_share": _share(int((tv["qty_lots"] - tv["matched_qty_lots"]).sum()),
                                             int(tv["qty_lots"].sum())),
        }
        hs = s["trades"]["hidden_share"] or 0.0
        if hs > WARN_SHARE:
            out["warnings"].append(f"{sym}: hidden-liquidity share of trades {hs:.2%} > {WARN_SHARE:.0%}")
        if builder is not None and sym in builder.syms:
            nm = builder.syms[sym].near_misses
            miss = tv[(tv["matched_qty_lots"] < tv["qty_lots"])]
            pp = builder.syms[sym].pair.price_precision
            n = sum((("bids" if ms == BID else "asks"), Decimal(px).scaleb(-pp), ts // US * US) in nm
                    for ms, px, ts in zip(miss["maker_side"], miss["price_ticks"], miss["exchange_ts_ns"]))
            s["trades"]["unmatched_with_reduction_behind_touch_same_us"] = int(n)

        # per price: fill-labeled volume vs trade volume (valid L3 time)
        fills = fills.groupby(["side", "prev_price_ticks"])["matched_qty_lots"].sum()
        tvol = tv.groupby(["maker_side", "price_ticks"])["qty_lots"].sum()
        tvol.index = tvol.index.set_names(["side", "prev_price_ticks"])
        both = tvol.to_frame("trade").join(fills.to_frame("fill"), how="outer").fillna(0)
        s["per_price"] = {
            "prices_with_trades": int((both["trade"] > 0).sum()),
            "prices_fully_explained": int(((both["trade"] > 0) & (both["fill"] >= both["trade"])).sum()),
            "prices_with_fill_above_trade": int((both["fill"] > both["trade"]).sum()),
            "fill_lots": int(both["fill"].sum()), "trade_lots": int(both["trade"].sum()),
            "fill_over_trade": _share(float(both["fill"].sum()), float(both["trade"].sum())),
        }
        # every lot a reduction consumed is a lot of some trade, and vice versa
        s["matched_lots_events_equal_trades"] = bool(
            int(v["matched_qty_lots"].fillna(0).sum()) == int(t["matched_qty_lots"].fillna(0).sum()))
        out["symbols"][sym] = s
        del v
    return out


def _kinds(red) -> dict:
    n = len(red)
    lots = float(red["lots"].sum())
    by_n = red["kind"].value_counts()
    by_l = red.groupby("kind")["lots"].sum()
    return {
        "n": int(n),
        "count": {k: int(c) for k, c in by_n.sort_index().items()},
        "share_count": {k: c / n for k, c in by_n.sort_index().items()} if n else {},
        "share_qty": {k: float(q) / lots for k, q in by_l.sort_index().items()} if lots else {},
    }


def build(l3_records, trades: TradeIndex, validity: Validity, out_dir: Path | str | None = None,
          symbols=None) -> dict:
    """Run the builder over a stream of L3 records; returns finish()'s dict."""
    b = EventLogBuilder(trades, validity, out_dir, symbols)
    for rec in l3_records:
        b.feed(rec)
    return b.finish()
