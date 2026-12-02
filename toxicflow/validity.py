"""The one implementation of data validity (DECISIONS.md D1 to D4).

For each feed and symbol it answers: over which stretches of exchange time can the recorded data
be trusted? Every consumer (the event log, BookQuery, the execsim replay, trade attribution, the
markout code) reads the table built here; none of them decides validity itself.

Feeds
    l3      the level3 order book (data/raw/l3), checked against Kraken's CRC32 after every item
    l2      the aggregated `book` channel (data/raw/public), checked the same way
    trades  the `trade` channel (data/raw/public): complete while the stream is live and the
            trade_ids are contiguous

Book feeds (l3, l2)
    An interval opens only at a snapshot whose checksum matches (D3). Nothing resumes without one.
    It ends (end_reason) at:
        checksum_fail   an update fails its checksum. The interval ends 1 ns before the bad item,
                        so no as-of query ever sees its effects.
        gap             the stream (any message, heartbeats included) went silent for more than
                        conventions.GAP_S by receive time. Ends at the last trusted item.
        reconnect       a status message with a new connection_id. Ends at the last trusted item.
        truncated       the file's tail is corrupt; the rest of it is skipped.
        ts_backwards    an item's exchange time is earlier than the previous trusted item's.
        resync_break    a fresh snapshot differs from the running book (D4, below).
        file_boundary   the same, for the first snapshot after an hourly file rotation.
        session_change  a meta line changed the symbol's precision or depth.
        bad_timestamp   an item without a parseable exchange timestamp.
        end_of_data
    start_reason is the end_reason of the interval before it (start_of_data for the first).

Resyncs (D4)
    A snapshot that arrives while an interval is open is compared, before it is applied, with the
    running book. Every level the snapshot lists, on both sides, must equal the book's best levels
    exactly: prices, and for L3 the order IDs, sizes and queue order. A snapshot listing fewer
    levels than the subscribed depth must also match the book's level count. Equal: the interval
    continues (a continuous resync). Otherwise the interval ends at min(last trusted item,
    snapshot - 1 ns), and a new one starts at the snapshot (a breaking resync).

File boundaries
    The recorder rotates files every hour on the same connection and resubscribes only the book
    channels (scripts/record.py rotate_files -> stream.resync()). Updates keep arriving in the new
    file until its fresh snapshot (checked on the 2026-10-18 capture). A meta line is therefore not
    a break by itself. The boundary is seamless when there is no silence over the gap threshold, no
    reconnect, and the first snapshot after it passes D4.

Trade feed
    One stretch per run of the public stream between breaks (gap, reconnect, truncated). A file
    boundary is not a break, because the trade channel stays subscribed across rotations. Holes are
    cut out of the stretch around prints whose completeness cannot be verified:
        trade_id_gap        a jump in trade_id: the hole spans the two prints
        bad_print           unusable price/qty, or a side that is not buy/sell
        missing_trade_id    a print without a trade_id
        conflicting_print   two prints with one trade_id that disagree (the hole covers both)
    A hole [a, b] is closed: the pieces around it end at a - 1 and start at b + 1.

Times and positions (columns of valid_intervals.parquet)
    start_ns, end_ns            exchange ns, inclusive: t is valid iff start_ns <= t <= end_ns
    start_recv_ns, end_recv_ns  receive time of the first and last trusted message
    start_pos, end_pos          reader.msg_pos of the first and last trusted message. A book item is
                                trusted iff its message position lies in [start_pos, end_pos] of an
                                interval of its feed and symbol. No trusted item is later than end_ns.
    items                       trusted book items (book feeds) or prints (trades) inside
    resyncs                     continuous resyncs inside (book feeds)
"""

import json
from collections import Counter, deque
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace
from decimal import Decimal, InvalidOperation
from itertools import islice
from pathlib import Path

import numpy as np
import pandas as pd

from toxicflow.conventions import GAP_NS, S, parse_ts_ns
from toxicflow.execsim.reader import KIND_GAP, KIND_META, KIND_MSG, KIND_TRUNCATED, RecordingReader, StreamRecord
from toxicflow.kraken.book import L2Book, L3Book, PairInfo
from toxicflow.provenance import stable_hash

L3, L2, TRADES = "l3", "l2", "trades"
FEEDS = (L3, L2, TRADES)
STREAM_OF = {L3: "l3", L2: "public", TRADES: "public"}
CHANNEL_OF = {L3: "level3", L2: "book"}

START_OF_DATA = "start_of_data"
CHECKSUM_FAIL = "checksum_fail"
GAP = "gap"
RECONNECT = "reconnect"
TRUNCATED = "truncated"
TS_BACKWARDS = "ts_backwards"
RESYNC_BREAK = "resync_break"
FILE_BOUNDARY = "file_boundary"
SESSION_CHANGE = "session_change"
BAD_TIMESTAMP = "bad_timestamp"
END_OF_DATA = "end_of_data"
TRADE_ID_GAP = "trade_id_gap"
BAD_PRINT = "bad_print"
MISSING_TRADE_ID = "missing_trade_id"
CONFLICTING_PRINT = "conflicting_print"

COLUMNS = ["symbol", "feed", "start_ns", "end_ns", "start_reason", "end_reason", "start_recv_ns", "end_recv_ns",
           "start_pos", "end_pos", "items", "resyncs"]
_INT_COLUMNS = ["start_ns", "end_ns", "start_recv_ns", "end_recv_ns", "start_pos", "end_pos", "items", "resyncs"]
TABLE_FILE = "valid_intervals.parquet"
COVERAGE_FILE = "coverage.json"
LONG_INTERVAL_NS = 120 * S  # "intervals >= 2 minutes" in the coverage summary
_HISTORY = 4096  # trusted items remembered per open interval, to roll its end back (see _close)


@dataclass(frozen=True, slots=True)
class Interval:
    symbol: str
    feed: str
    start_ns: int
    end_ns: int
    start_reason: str
    end_reason: str
    start_recv_ns: int
    end_recv_ns: int
    start_pos: int
    end_pos: int
    items: int
    resyncs: int
    resync_ns: tuple[int, ...] = ()  # exchange times of the continuous resyncs (not in the table)
    end_diff_rank: int | None = None  # breaking resync: best level rank where the snapshot differed

    @property
    def duration_ns(self) -> int:
        return self.end_ns - self.start_ns

    def row(self) -> tuple:
        return tuple(getattr(self, c) for c in COLUMNS)


# --- book feeds ------------------------------------------------------------------------------------------


def _snapshot_levels(item: dict, name: str, feed: str) -> dict:
    """price -> level content as listed by a snapshot, in listing order (best first)."""
    levels: dict = {}
    if feed == L3:
        for o in item.get(name, ()):
            levels.setdefault(o["limit_price"], []).append((o["order_id"], o["order_qty"]))
    else:
        for lvl in item.get(name, ()):
            levels[lvl["price"]] = lvl["qty"]
    return levels


def snapshot_difference(book, item: dict, feed: str) -> tuple[int, bool] | None:
    """D4: compare the running book, just before a snapshot is applied, with the snapshot.

    None if they are equal on every level the snapshot lists, on both sides: same prices, and for L3
    the same order IDs, sizes and queue order (a snapshot listing fewer levels than the subscribed
    depth shows the whole book, so the book must not have more). Otherwise (rank, queue_only): the
    rank (1 = best) of the best level that differs, and whether every difference is only the order
    of the same orders inside a level."""
    first, queue_only = None, True
    for name in ("bids", "asks"):
        snap = _snapshot_levels(item, name, feed)
        side = book.side(name)
        n = len(snap) if len(snap) >= book.depth else max(len(snap), len(side))
        mine = list(islice(side.items(), n))
        theirs = list(snap.items())
        for rank in range(1, n + 1):
            a = mine[rank - 1] if rank <= len(mine) else None
            b = theirs[rank - 1] if rank <= len(theirs) else None
            if a is not None and feed == L3:
                a = (a[0], list(a[1].items()))
            if a == b:
                continue
            if first is None or rank < first:
                first = rank
            if a is None or b is None or a[0] != b[0] or feed != L3 or sorted(a[1]) != sorted(b[1]):
                queue_only = False
            break
    return None if first is None else (first, queue_only)


def l3_matches_snapshot(book: L3Book, item: dict) -> bool:
    return snapshot_difference(book, item, L3) is None


def l2_matches_snapshot(book: L2Book, item: dict) -> bool:
    return snapshot_difference(book, item, L2) is None


class _Run:
    """An open interval: its start and the most recent trusted items."""

    __slots__ = ("start", "start_reason", "items", "resyncs", "recent")

    def __init__(self, ts: int, recv: int, pos: int, reason: str):
        self.start = (ts, recv, pos)
        self.start_reason = reason
        self.items = 0
        self.resyncs: list[int] = []
        self.recent: deque = deque(maxlen=_HISTORY)
        self.add(ts, recv, pos)

    def add(self, ts: int, recv: int, pos: int) -> None:
        self.recent.append((ts, recv, pos))
        self.items += 1

    @property
    def last_ts(self) -> int:
        return self.recent[-1][0]


@dataclass
class _Symbol:
    book: object = None
    run: _Run | None = None
    pending: str = START_OF_DATA  # why the last interval ended: the next one's start_reason
    since_boundary: bool = False  # a meta line passed since this symbol's last snapshot
    desync_at: int | None = None  # exchange time of the checksum failure that is still unrepaired
    first_ts: int | None = None
    last_ts: int | None = None
    stats: Counter = field(default_factory=Counter)
    desyncs_ns: list = field(default_factory=list)
    closed: tuple | None = None  # (index in intervals, its trusted-item history) of the last interval
    longest_quiet_ns: int = 0  # longest exchange-time stretch between trusted items inside an interval


class _StreamStats:
    """Receive-clock facts about one recorded stream: gaps, reconnects, rotations."""

    def __init__(self):
        self.counts: Counter = Counter()
        self.gaps: list[tuple[int, int]] = []  # (recv_ns before the silence, silence ns), above the threshold
        self.longest_silence_ns = 0
        self.longest_silence_at: int | None = None
        self.first_recv: int | None = None
        self.last_recv: int | None = None
        self.conn = None

    def message(self, recv_ns: int) -> None:
        if self.last_recv is not None and recv_ns - self.last_recv > self.longest_silence_ns:
            self.longest_silence_ns, self.longest_silence_at = recv_ns - self.last_recv, self.last_recv
        if self.first_recv is None:
            self.first_recv = recv_ns
        self.last_recv = recv_ns

    def reconnected(self, msg: dict) -> bool:
        """True if this status message names a new connection."""
        data = msg.get("data")
        conn = data[0].get("connection_id") if isinstance(data, list) and data and isinstance(data[0], dict) else None
        if conn is None:
            return False
        new = self.conn is not None and conn != self.conn
        self.conn = conn
        if new:
            self.counts["reconnects"] += 1
        return new

    def summary(self) -> dict:
        return {
            "sessions": self.counts["sessions"],
            "gaps": len(self.gaps),
            "gap_s": [round(g / S, 3) for _, g in self.gaps],
            "longest_silence_s": self.longest_silence_ns / S,
            "longest_silence_at_recv_ns": self.longest_silence_at,
            "reconnects": self.counts["reconnects"],
            "truncated_files": self.counts["truncated"],
            "span_recv_s": None if self.first_recv is None else (self.last_recv - self.first_recv) / S,
        }


class BookFeedTracker:
    """Validity of one book feed (l3 or l2). Feed StreamRecords of its stream in order, then finish()."""

    def __init__(self, feed: str, symbols: Iterable[str] | None = None, stream: _StreamStats | None = None):
        if feed not in CHANNEL_OF:
            raise ValueError(f"not a book feed: {feed!r}")
        self.feed = feed
        self.channel = CHANNEL_OF[feed]
        self.book_cls = L3Book if feed == L3 else L2Book
        self.symbols = frozenset(symbols) if symbols else None
        self.stream = stream or _StreamStats()
        self.meta: dict | None = None
        self.syms: dict[str, _Symbol] = {}
        self.intervals: list[Interval] = []
        self._finished = False

    # -- records ---------------------------------------------------------------------------------------

    def feed_record(self, rec: StreamRecord, own_stream: bool = True) -> None:
        """`own_stream=False` when another tracker on the same stream already counts its stream facts."""
        kind = rec.kind
        if kind == KIND_MSG:
            msg = rec.payload
            channel = msg.get("channel")
            if own_stream:
                self.stream.message(rec.recv_ns)
            if channel == "status":
                if own_stream and self.stream.reconnected(msg):
                    self._break_all(RECONNECT)  # otherwise the stream's owner calls reconnect()
            elif channel == self.channel and msg.get("type") in ("snapshot", "update"):
                self._message(rec)
        elif kind == KIND_META:
            if own_stream:
                self.stream.counts["sessions"] += 1
            self._meta(rec.payload)
        elif kind == KIND_GAP:
            if own_stream:
                self.stream.gaps.append((rec.payload["prev_recv_ns"], rec.payload["gap_ns"]))
            self._break_all(GAP)
        elif kind == KIND_TRUNCATED:
            if own_stream:
                self.stream.counts["truncated"] += 1
            self._break_all(TRUNCATED)

    def reconnect(self) -> None:
        """For a caller that shares the stream object and saw the reconnect first."""
        self._break_all(RECONNECT)

    def _meta(self, meta: dict) -> None:
        stream = meta.get("stream")
        if stream not in (None, STREAM_OF[self.feed]):
            raise ValueError(f"expected a {STREAM_OF[self.feed]} recording for feed {self.feed}, got stream={stream!r}")
        old, self.meta = self.meta, meta
        for sym, st in self.syms.items():
            changed = old is not None and (old.get("pairs", {}).get(sym) != meta.get("pairs", {}).get(sym)
                                           or old.get("depth") != meta.get("depth"))
            if changed:
                if st.run is not None:
                    self._close(sym, st, SESSION_CHANGE, st.run.last_ts)
                st.book = None
            else:
                st.since_boundary = True

    def _message(self, rec: StreamRecord) -> None:
        if self.meta is None:
            raise ValueError(f"{self.channel} message before any meta line; pair precision is unknown")
        msg = rec.payload
        msg_type = msg["type"]
        pos = rec.pos
        for item in msg["data"]:
            sym = item.get("symbol")
            if self.symbols is None or sym in self.symbols:
                self._item(sym, msg_type, item, rec.recv_ns, pos)

    def _item(self, sym: str, msg_type: str, item: dict, recv: int, pos: int) -> None:
        st = self.syms.get(sym)
        if st is None:
            st = self.syms[sym] = _Symbol()
        try:
            ts = parse_ts_ns(item.get("timestamp"))
        except ValueError:
            st.stats["bad_timestamp"] += 1
            if st.run is not None:
                self._close(sym, st, BAD_TIMESTAMP, st.run.last_ts)
            st.book = None
            return
        if st.first_ts is None:
            st.first_ts = ts
        st.last_ts = ts if st.last_ts is None else max(st.last_ts, ts)
        book = st.book
        if book is None:
            p = self.meta.get("pairs", {}).get(sym)
            if p is None:
                st.stats["no_pair_info"] += 1
                return
            book = st.book = self.book_cls(PairInfo(sym, p["price_precision"], p["qty_precision"]),
                                           self.meta["depth"])
        run = st.run
        if msg_type == "snapshot":
            st.stats["snapshots"] += 1
            boundary, st.since_boundary = st.since_boundary, False
            if run is not None:
                diff = snapshot_difference(book, item, self.feed)  # before the snapshot replaces the book
                ok = book.apply("snapshot", item)
                self._checksum(st, ok)
                if diff is None and ok and ts >= run.last_ts:
                    run.add(ts, recv, pos)
                    run.resyncs.append(ts)
                    st.stats["resync_continuous_at_file_boundary" if boundary else "resync_continuous"] += 1
                    return
                reason = (CHECKSUM_FAIL if not ok else TS_BACKWARDS if ts < run.last_ts
                          else FILE_BOUNDARY if boundary else RESYNC_BREAK)
                st.stats[f"resync_breaking|{reason}"] += 1
                if diff is not None:
                    st.stats[f"resync_diff_rank|{_rank_bucket(diff[0])}"] += 1
                    st.stats["resync_breaking_only_queue_order"] += diff[1]
                self._close(sym, st, reason, min(run.last_ts, ts - 1), keep_book=True,
                            diff_rank=None if diff is None else diff[0])
            else:
                ok = book.apply("snapshot", item)
                self._checksum(st, ok)
            if ok:
                self._open(st, ts, recv, pos)
            else:
                st.book = None
                if st.desync_at is None:
                    st.desync_at = ts
            return

        st.stats["updates"] += 1
        if run is None:
            st.stats["skipped_unsynced"] += 1
            return
        last = run.last_ts
        if ts < last:
            st.stats["ts_backwards"] += 1
            self._close(sym, st, TS_BACKWARDS, last)
            return
        ok = book.apply("update", item)
        self._checksum(st, ok)
        if ok:
            if ts - last > st.longest_quiet_ns:
                st.longest_quiet_ns = ts - last
            run.add(ts, recv, pos)
        else:
            st.desync_at = ts
            self._close(sym, st, CHECKSUM_FAIL, ts - 1)

    @staticmethod
    def _checksum(st: _Symbol, ok) -> None:
        st.stats["checksum_ok" if ok else "checksum_fail"] += 1

    # -- intervals -------------------------------------------------------------------------------------

    def _open(self, st: _Symbol, ts: int, recv: int, pos: int) -> None:
        if st.closed is not None and self.intervals[st.closed[0]] is not None \
                and ts <= self.intervals[st.closed[0]].end_ns:
            self._trim(st, ts - 1)  # a snapshot stamped inside the last interval: intervals never overlap
        st.closed = None
        st.run = _Run(ts, recv, pos, st.pending)
        if st.desync_at is not None:
            st.desyncs_ns.append(ts - st.desync_at)
            st.desync_at = None

    def _close(self, sym: str, st: _Symbol, reason: str, end_ns: int, keep_book: bool = False,
               diff_rank: int | None = None) -> None:
        """End the open interval at exchange time end_ns. Trusted items later than end_ns (possible
        only when several items share a timestamp) are rolled back out of it, so positions and times
        agree; if nothing trusted is left, no interval is recorded."""
        run, st.run, st.pending = st.run, None, reason
        if not keep_book:
            st.book = None
        recent, popped = run.recent, 0
        while recent and recent[-1][0] > end_ns:
            recent.pop()
            popped += 1
        if not recent or end_ns < run.start[0]:
            st.stats["empty_intervals"] += 1
            return
        _, end_recv, end_pos = recent[-1]
        resyncs = tuple(r for r in run.resyncs if r <= end_ns)
        st.closed = (len(self.intervals), recent)
        self.intervals.append(Interval(sym, self.feed, run.start[0], end_ns, run.start_reason, reason, run.start[1],
                                       end_recv, run.start[2], end_pos, run.items - popped, len(resyncs), resyncs,
                                       diff_rank))

    def _trim(self, st: _Symbol, end_ns: int) -> None:
        """Move the end of the last closed interval back to end_ns, rolling its trusted items back
        the same way _close does; drop it if nothing trusted is left."""
        i, recent = st.closed
        iv = self.intervals[i]
        popped = 0
        while recent and recent[-1][0] > end_ns:
            recent.pop()
            popped += 1
        st.stats["trimmed_intervals"] += 1
        if not recent or end_ns < iv.start_ns:
            self.intervals[i] = None
            st.stats["empty_intervals"] += 1
            return
        resyncs = tuple(r for r in iv.resync_ns if r <= end_ns)
        self.intervals[i] = replace(iv, end_ns=end_ns, end_recv_ns=recent[-1][1], end_pos=recent[-1][2],
                                    items=iv.items - popped, resyncs=len(resyncs), resync_ns=resyncs)

    def _break_all(self, reason: str) -> None:
        for sym, st in self.syms.items():
            if st.run is not None:
                self._close(sym, st, reason, st.run.last_ts)
            st.book = None
            st.since_boundary = False

    def finish(self) -> list[Interval]:
        if not self._finished:
            self._finished = True
            for sym, st in self.syms.items():
                if st.run is not None:
                    self._close(sym, st, END_OF_DATA, st.run.last_ts)
            self.intervals = [iv for iv in self.intervals if iv is not None]
        return self.intervals


def _rank_bucket(rank: int) -> str:
    return "1" if rank == 1 else "2-10" if rank <= 10 else "11+"


# --- trade feed ------------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TradePrint:
    """One usable, first-seen trade print (duplicates and unusable prints are not returned)."""

    symbol: str
    ts_ns: int
    recv_ns: int
    seq: int  # StreamRecord.seq of its message
    index: int  # index of the print in its message
    trade_id: int | None
    taker_side: str | None  # "buy" | "sell"; None when missing or anything else
    price: Decimal
    qty: Decimal
    ord_type: str | None


def parse_trade_item(item: dict) -> tuple[Decimal, Decimal, str | None, int | None] | None:
    """(price, qty, taker side or None, trade_id or None) of a trade print; None if price or qty
    is unusable. The one definition of a usable print."""
    try:
        price, qty = Decimal(str(item["price"])), Decimal(str(item["qty"]))
    except (KeyError, InvalidOperation, ValueError, TypeError):
        return None
    if not (price.is_finite() and qty.is_finite() and price > 0 and qty > 0):
        return None
    side = item.get("side") if item.get("side") in ("buy", "sell") else None
    tid = item.get("trade_id")
    tid = tid if isinstance(tid, int) and not isinstance(tid, bool) else None
    return price, qty, side, tid


class TradeFeedTracker:
    """Validity of the trade feed. Feed public-stream StreamRecords in order, then finish()."""

    def __init__(self, symbols: Iterable[str] | None = None, stream: _StreamStats | None = None):
        self.symbols = frozenset(symbols) if symbols else None
        self.stream = stream or _StreamStats()
        self.diag: Counter = Counter()
        self.segments: list[tuple] = []  # (lo, hi, lo_recv, hi_recv, lo_pos, hi_pos, start_reason, end_reason)
        self._seg: list | None = None
        self._pending = START_OF_DATA
        self._seen: dict[tuple[str, int], tuple] = {}  # (symbol, trade_id) -> (side, price, qty, ts, recv, pos)
        self._ids: dict[str, list[tuple[int, int, int, int]]] = {}  # symbol -> (trade_id, ts, recv, pos)
        self._holes: dict[str, list[tuple]] = {}  # symbol -> (lo, hi, lo_recv, hi_recv, lo_pos, hi_pos, reason)
        self._print_ts: dict[str, list[int]] = {}
        self.intervals: list[Interval] = []
        self._finished = False

    def feed_record(self, rec: StreamRecord, own_stream: bool = True) -> list[TradePrint]:
        kind = rec.kind
        if kind == KIND_MSG:
            msg = rec.payload
            channel = msg.get("channel")
            if own_stream:
                self.stream.message(rec.recv_ns)
            if channel == "status":
                if own_stream and self.stream.reconnected(msg):
                    self._close_segment(RECONNECT)
                return []
            if channel in ("trade", "book") and isinstance(msg.get("data"), list):
                return self._message(rec, channel)
        elif kind == KIND_META:
            if own_stream:
                self.stream.counts["sessions"] += 1
        elif kind == KIND_GAP:
            if own_stream:
                self.stream.gaps.append((rec.payload["prev_recv_ns"], rec.payload["gap_ns"]))
            self._close_segment(GAP)
        elif kind == KIND_TRUNCATED:
            if own_stream:
                self.stream.counts["truncated"] += 1
            self._close_segment(TRUNCATED)
        return []

    def reconnect(self) -> None:
        """For a caller that shares the stream object and saw the reconnect first."""
        self._close_segment(RECONNECT)

    def _message(self, rec: StreamRecord, channel: str) -> list[TradePrint]:
        out = []
        pos = rec.pos
        for i, item in enumerate(rec.payload["data"]):
            if not isinstance(item, dict):
                continue
            try:
                ts = parse_ts_ns(item.get("timestamp"))
            except ValueError:
                self.diag["bad_timestamp"] += 1
                continue
            self._extend(ts, rec.recv_ns, pos)
            sym = item.get("symbol")
            if channel != "trade" or (self.symbols is not None and sym not in self.symbols):
                continue
            p = self._print(sym, item, ts, rec, i, pos)
            if p is not None:
                out.append(p)
        return out

    def _print(self, sym, item, ts, rec, i, pos) -> TradePrint | None:
        hole = (ts, ts, rec.recv_ns, rec.recv_ns, pos, pos)
        holes = self._holes.setdefault(sym, [])
        self._print_ts.setdefault(sym, [])
        parsed = parse_trade_item(item)
        if parsed is None:
            self.diag["unusable_trade"] += 1
            holes.append((*hole, BAD_PRINT))
            return None
        price, qty, side, tid = parsed
        if side is None:
            self.diag["invalid_side"] += 1
            holes.append((*hole, BAD_PRINT))  # it hit one side or the other: unknowable which
        if tid is None:
            self.diag["missing_trade_id"] += 1
            holes.append((*hole, MISSING_TRADE_ID))  # continuity cannot be verified around it
        else:
            key = (sym, tid)
            seen = self._seen.get(key)
            if seen is not None:
                if seen[:4] == (side, price, qty, ts):
                    self.diag["duplicate_trade_id"] += 1
                else:
                    self.diag["conflicting_trade_id"] += 1
                    holes.append((seen[3], seen[3], seen[4], seen[4], seen[5], seen[5], CONFLICTING_PRINT))
                    holes.append((*hole, CONFLICTING_PRINT))
                return None
            self._seen[key] = (side, price, qty, ts, rec.recv_ns, pos)
            self._ids.setdefault(sym, []).append((tid, ts, rec.recv_ns, pos))
        self.diag["trades"] += 1
        self._print_ts[sym].append(ts)
        return TradePrint(sym, ts, rec.recv_ns, rec.seq, i, tid, side, price, qty, item.get("ord_type"))

    def _extend(self, ts: int, recv: int, pos: int) -> None:
        seg = self._seg
        if seg is None:
            self._seg = [ts, ts, recv, recv, pos, pos]
            return
        if ts < seg[0]:
            seg[0] = ts
        if ts > seg[1]:
            seg[1] = ts
        seg[3], seg[5] = recv, pos

    def _close_segment(self, reason: str) -> None:
        if self._seg is not None:
            self.segments.append((*self._seg, self._pending, reason))
            self._seg = None
        self._pending = reason

    def finish(self) -> list[Interval]:
        if self._finished:
            return self.intervals
        self._finished = True
        self._close_segment(END_OF_DATA)
        for sym, ids in self._ids.items():
            ids.sort()
            for a, b in zip(ids, ids[1:]):
                if b[0] != a[0] + 1:
                    self.diag["trade_id_gaps"] += 1
                    lo, hi = (a, b) if a[1] <= b[1] else (b, a)
                    self._holes[sym].append((lo[1], hi[1], lo[2], hi[2], lo[3], hi[3], TRADE_ID_GAP))
                if b[1] < a[1]:
                    self.diag["ts_regressions"] += 1
        symbols = sorted(self.symbols if self.symbols is not None else self._print_ts)
        for sym in symbols:
            holes = _merge_holes(self._holes.get(sym, []))
            times = sorted(self._print_ts.get(sym, []))
            for seg in self.segments:
                self.intervals += _cut(sym, seg, holes, times)
        return self.intervals


def _merge_holes(holes: list[tuple]) -> list[tuple]:
    out: list[list] = []
    for h in sorted(holes):
        if out and h[0] <= out[-1][1]:
            if h[1] > out[-1][1]:
                out[-1][1], out[-1][3], out[-1][5], out[-1][7] = h[1], h[3], h[5], h[6]
        else:
            out.append([h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[6]])  # ..., end reason, start reason
    return [tuple(h) for h in out]


def _cut(sym: str, seg: tuple, holes: list[tuple], times: list[int]) -> list[Interval]:
    lo, hi, lo_recv, hi_recv, lo_pos, hi_pos, start_reason, end_reason = seg
    pieces = []
    cur = (lo, lo_recv, lo_pos, start_reason)
    for h_lo, h_hi, h_lo_recv, h_hi_recv, h_lo_pos, h_hi_pos, h_end_reason, h_start_reason in holes:
        if h_hi < cur[0] or h_lo > hi:
            continue
        pieces.append((cur, (h_lo - 1, h_lo_recv, h_lo_pos - 1, h_end_reason)))
        cur = (h_hi + 1, h_hi_recv, h_hi_pos + 1, h_start_reason)
    pieces.append((cur, (hi, hi_recv, hi_pos, end_reason)))
    out = []
    for (s, s_recv, s_pos, s_reason), (e, e_recv, e_pos, e_reason) in pieces:
        if e < s:
            continue
        n = int(np.searchsorted(times, e, "right") - np.searchsorted(times, s, "left"))
        out.append(Interval(sym, TRADES, s, e, s_reason, e_reason, s_recv, e_recv, s_pos, e_pos, n, 0))
    return out


# --- the table ---------------------------------------------------------------------------------------------


class Validity:
    """The validity table (one row per interval) plus its coverage summary.

    Build it from recordings (build / from_files) or load it (read). Consumers ask:
        item_interval(feed, symbol, pos)   interval index holding a message position, or None
        interval_at(feed, symbol, ts)      interval index holding exchange time ts, or None
        covers(feed, symbol, lo, hi)       is [lo, hi] inside a single interval?
        intervals(feed, symbol)            the rows, as a DataFrame
    Interval indexes count from 0 within one (feed, symbol), in time order.
    """

    def __init__(self, table: pd.DataFrame | Iterable[Interval], coverage: dict | None = None):
        if not isinstance(table, pd.DataFrame):
            table = pd.DataFrame([iv.row() for iv in table], columns=COLUMNS)
        missing = set(COLUMNS) - set(table.columns)
        if missing:
            raise ValueError(f"validity table lacks columns {sorted(missing)}")
        table = table[COLUMNS].astype({c: "int64" for c in _INT_COLUMNS}).astype(
            {c: "object" for c in ("symbol", "feed", "start_reason", "end_reason")})
        self.table = table.sort_values(["feed", "symbol", "start_ns", "start_pos"], kind="stable").reset_index(drop=True)
        self.coverage = coverage or {}
        self._index: dict[tuple[str, str], tuple] = {}
        for (feed, sym), g in self.table.groupby(["feed", "symbol"], sort=True):
            starts, ends = g["start_ns"].to_numpy(), g["end_ns"].to_numpy()
            if np.any(ends < starts) or np.any(starts[1:] <= ends[:-1]):
                raise ValueError(f"{feed} {sym}: intervals must be non-empty and non-overlapping")
            self._index[(feed, sym)] = (starts.tolist(), ends.tolist(), g["start_pos"].tolist(),
                                        g["end_pos"].tolist())

    # -- building ------------------------------------------------------------------------------------------

    @classmethod
    def build(cls, l3_records: Iterable[StreamRecord] = (), public_records: Iterable[StreamRecord] = (),
              symbols: Iterable[str] | None = None) -> "Validity":
        l3 = BookFeedTracker(L3, symbols)
        for rec in l3_records:
            l3.feed_record(rec)
        pub_stream = _StreamStats()
        l2 = BookFeedTracker(L2, symbols, pub_stream)
        tr = TradeFeedTracker(symbols, pub_stream)
        for rec in public_records:
            if rec.kind == KIND_MSG and rec.payload.get("channel") == "status":
                pub_stream.message(rec.recv_ns)
                if pub_stream.reconnected(rec.payload):
                    l2.reconnect()
                    tr.reconnect()
                continue
            tr.feed_record(rec)  # owns the shared stream stats
            l2.feed_record(rec, own_stream=False)
        return cls.from_trackers([l3, l2, tr])

    @classmethod
    def from_trackers(cls, trackers: Sequence) -> "Validity":
        intervals, coverage = [], {"feeds": {}, "streams": {}}
        for t in trackers:
            ivs = t.finish()
            intervals += ivs
            feed = t.feed if isinstance(t, BookFeedTracker) else TRADES
            if not ivs and not (isinstance(t, BookFeedTracker) and t.syms) and not getattr(t, "diag", None):
                continue
            coverage["feeds"][feed] = _feed_coverage(t, ivs)
            coverage["streams"][STREAM_OF[feed]] = t.stream.summary()
        return cls(intervals, coverage)

    @classmethod
    def from_files(cls, l3_files: Sequence[Path] = (), public_files: Sequence[Path] = (),
                   symbols: Iterable[str] | None = None, gap_ns: int = GAP_NS) -> "Validity":
        symbols = list(symbols) if symbols is not None else None
        return cls.build(RecordingReader(files=l3_files, stream="l3", symbols=symbols, gap_ns=gap_ns),
                         RecordingReader(files=public_files, stream="public", symbols=symbols, gap_ns=gap_ns),
                         symbols)

    # -- io ------------------------------------------------------------------------------------------------

    def write(self, out_dir: Path | str) -> Path:
        """valid_intervals.parquet + coverage.json into out_dir; returns the table's path."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        out_dir = Path(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / TABLE_FILE
        pq.write_table(pa.Table.from_pandas(self.table, preserve_index=False), path, compression="zstd")
        (out_dir / COVERAGE_FILE).write_text(json.dumps(self.coverage, indent=2, sort_keys=True) + "\n",
                                             encoding="utf-8")
        return path

    @classmethod
    def read(cls, path: Path | str) -> "Validity":
        """From valid_intervals.parquet (or the directory holding it, with its coverage.json)."""
        path = Path(path)
        if path.is_dir():
            path = path / TABLE_FILE
        cov_path = path.parent / COVERAGE_FILE
        coverage = json.loads(cov_path.read_text(encoding="utf-8")) if cov_path.exists() else {}
        return cls(pd.read_parquet(path), coverage)

    def content_hash(self) -> str:
        """Identity of the table's content (determinism tests compare this, not file bytes)."""
        return stable_hash([list(r) for r in self.table.itertuples(index=False, name=None)])

    # -- queries -------------------------------------------------------------------------------------------

    def intervals(self, feed: str, symbol: str) -> pd.DataFrame:
        t = self.table
        return t[(t["feed"] == feed) & (t["symbol"] == symbol)].reset_index(drop=True)

    def symbols(self, feed: str) -> list[str]:
        return sorted(s for f, s in self._index if f == feed)

    def item_interval(self, feed: str, symbol: str, pos: int) -> int | None:
        idx = self._index.get((feed, symbol))
        if idx is None:
            return None
        j = _bisect_right(idx[2], pos) - 1
        return j if j >= 0 and pos <= idx[3][j] else None

    def interval_at(self, feed: str, symbol: str, ts: int) -> int | None:
        idx = self._index.get((feed, symbol))
        if idx is None:
            return None
        j = _bisect_right(idx[0], ts) - 1
        return j if j >= 0 and ts <= idx[1][j] else None

    def covers(self, feed: str, symbol: str, lo: int, hi: int | None = None) -> bool:
        j = self.interval_at(feed, symbol, lo)
        return j is not None and (hi is None or hi <= self._index[(feed, symbol)][1][j])

    def bounds(self, feed: str, symbol: str, j: int) -> tuple[int, int]:
        idx = self._index[(feed, symbol)]
        return idx[0][j], idx[1][j]

    def row(self, feed: str, symbol: str, j: int) -> dict:
        return self.intervals(feed, symbol).iloc[j].to_dict()

    def end_reason(self, feed: str, symbol: str, j: int) -> str:
        t = self.table
        return t[(t["feed"] == feed) & (t["symbol"] == symbol)]["end_reason"].iloc[j]


def _bisect_right(a: list, x) -> int:
    import bisect
    return bisect.bisect_right(a, x)


# --- coverage summary ---------------------------------------------------------------------------------------


def _quantiles(values_ns: list[int]) -> dict:
    if not values_ns:
        return {}
    v = np.asarray(values_ns, dtype=float) / S
    q = np.quantile(v, [0.1, 0.25, 0.5, 0.75, 0.9])
    return {"min": float(v.min()), "p10": float(q[0]), "p25": float(q[1]), "median": float(q[2]),
            "p75": float(q[3]), "p90": float(q[4]), "max": float(v.max()), "mean": float(v.mean())}


def _length_summary(ivs: list[Interval], span_ns: int | None) -> dict:
    lengths = [iv.duration_ns for iv in ivs]
    valid = sum(lengths)
    long_ = sum(x for x in lengths if x >= LONG_INTERVAL_NS)
    return {
        "intervals": len(ivs),
        "span_s": None if span_ns is None else span_ns / S,
        "valid_s": valid / S,
        "pct_valid": None if not span_ns else 100.0 * valid / span_ns,
        "length_s": _quantiles(lengths),
        "share_valid_in_intervals_ge_2min": None if not valid else long_ / valid,
        "end_reasons": dict(sorted(Counter(iv.end_reason for iv in ivs).items())),
    }


def _without_d4(ivs: list[Interval]) -> list[int]:
    """Interval lengths if every resync broke the interval (the pre-D4 rule), for comparison."""
    out = []
    for iv in ivs:
        cuts = [iv.start_ns, *iv.resync_ns, iv.end_ns]
        out += [b - a for a, b in zip(cuts, cuts[1:])]
    return out


def _top10_rule(ivs: list[Interval]) -> list[int]:
    """Interval lengths if a resync broke only when the snapshot differed inside the checksummed top 10
    levels (a looser variant of D4, reported for comparison; not used)."""
    out, start = [], None
    for iv, nxt in zip(ivs, [*ivs[1:], None]):
        start = iv.start_ns if start is None else start
        merge = (nxt is not None and iv.end_reason in (RESYNC_BREAK, FILE_BOUNDARY) and iv.end_diff_rank is not None
                 and iv.end_diff_rank > 10)
        if not merge:
            out.append(iv.end_ns - start)
            start = None
    return out


def _feed_coverage(t, ivs: list[Interval]) -> dict:
    by_sym: dict[str, list[Interval]] = {}
    for iv in ivs:
        by_sym.setdefault(iv.symbol, []).append(iv)
    out = {}
    if isinstance(t, BookFeedTracker):
        for sym in sorted(set(t.syms) | set(by_sym)):
            st = t.syms.get(sym, _Symbol())
            mine = by_sym.get(sym, [])
            span = None if st.first_ts is None else st.last_ts - st.first_ts
            c = st.stats
            checked = c["checksum_ok"] + c["checksum_fail"]
            breaking = {k.split("|", 1)[1]: n for k, n in c.items() if k.startswith("resync_breaking|")}
            no_d4 = _without_d4(mine)
            out[sym] = {
                **_length_summary(mine, span),
                "median_length_without_d4_s": _quantiles(no_d4).get("median"),
                "intervals_without_d4": len(no_d4),
                "snapshots": c["snapshots"],
                "updates": c["updates"],
                "checksum_ok": c["checksum_ok"],
                "checksum_fail": c["checksum_fail"],
                "checksum_pass_rate": None if not checked else c["checksum_ok"] / checked,
                "skipped_unsynced": c["skipped_unsynced"],
                "desyncs": len(st.desyncs_ns) + (st.desync_at is not None),
                "desync_s": _quantiles(st.desyncs_ns),
                "desync_unrepaired_at_end": st.desync_at is not None,
                "resyncs_continuous": c["resync_continuous"] + c["resync_continuous_at_file_boundary"],
                "resyncs_continuous_at_file_boundary": c["resync_continuous_at_file_boundary"],
                "resyncs_breaking": sum(breaking.values()),
                "resyncs_breaking_by_reason": dict(sorted(breaking.items())),
                "resyncs_breaking_only_queue_order": c["resync_breaking_only_queue_order"],
                "resyncs_breaking_by_first_diff_rank": {b: c[f"resync_diff_rank|{b}"] for b in ("1", "2-10", "11+")},
                "median_length_if_only_top10_breaks_s": _quantiles(_top10_rule(mine)).get("median"),
                "ts_backwards": c["ts_backwards"],
                "bad_timestamp": c["bad_timestamp"],
                "empty_intervals": c["empty_intervals"],
                "longest_quiet_in_interval_s": st.longest_quiet_ns / S,
            }
    else:
        for sym in sorted(by_sym):
            mine = by_sym[sym]
            span = mine[-1].end_ns - mine[0].start_ns if mine else None
            if t.segments:
                span = max(s[1] for s in t.segments) - min(s[0] for s in t.segments)
            out[sym] = {**_length_summary(mine, span), "prints": len(t._print_ts.get(sym, []))}
        out["diag"] = dict(sorted(t.diag.items()))
        out["segments"] = len(t.segments)
    return out


def format_coverage(coverage: dict) -> str:
    """The coverage summary as a printed table."""
    lines = []
    for stream, s in sorted(coverage.get("streams", {}).items()):
        lines.append(f"stream {stream}: sessions {s['sessions']}, gaps > threshold {s['gaps']}, "
                     f"longest silence {s['longest_silence_s']:.2f}s, reconnects {s['reconnects']}, "
                     f"truncated files {s['truncated_files']}")
    head = (f"{'feed':6} {'symbol':8} {'valid %':>8} {'valid h':>8} {'n':>5} {'median s':>9} {'no-D4 med':>9} "
            f"{'>=2min':>7} {'ck fail':>7} {'ck pass %':>10} {'resync c/b':>11} {'desyncs':>7}")
    lines += ["", head, "-" * len(head)]
    for feed in FEEDS:
        f = coverage.get("feeds", {}).get(feed)
        if not f:
            continue
        for sym, c in f.items():
            if sym in ("diag", "segments"):
                continue
            med = c["length_s"].get("median")
            share = c["share_valid_in_intervals_ge_2min"]
            rate = c.get("checksum_pass_rate")
            lines.append(
                f"{feed:6} {sym:8} {_fmt(c['pct_valid'], '.2f'):>8} {_fmt(c['valid_s'] / 3600, '.2f'):>8} "
                f"{c['intervals']:>5} {_fmt(med, '.1f'):>9} {_fmt(c.get('median_length_without_d4_s'), '.1f'):>9} "
                f"{_fmt(None if share is None else 100 * share, '.1f'):>7} {c.get('checksum_fail', ''):>7} "
                f"{_fmt(None if rate is None else 100 * rate, '.4f'):>10} "
                f"{str(c.get('resyncs_continuous', '')) + '/' + str(c.get('resyncs_breaking', '')) if feed != TRADES else '':>11} "
                f"{c.get('desyncs', ''):>7}")
        if feed == TRADES:
            lines.append(f"trades diag: {f.get('diag')}")
    return "\n".join(lines)


def _fmt(v, spec: str) -> str:
    return "-" if v is None else format(v, spec)
