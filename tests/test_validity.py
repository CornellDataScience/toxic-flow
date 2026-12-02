"""toxicflow.validity: one synthetic capture per break reason, D3, D4, the trade feed, determinism."""

from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

from toxicflow.conventions import S, parse_ts_ns
from toxicflow.execsim.reader import KIND_TRUNCATED, StreamRecord, msg_pos, records_from
from toxicflow.execsim.timeutil import format_ns
from toxicflow.kraken.book import L2Book, L3Book, PairInfo
from toxicflow.validity import (
    CHECKSUM_FAIL, END_OF_DATA, FILE_BOUNDARY, GAP, L2, L3, RECONNECT, RESYNC_BREAK, SESSION_CHANGE,
    START_OF_DATA, TRADES, TRUNCATED, TS_BACKWARDS, BookFeedTracker, TradeFeedTracker, Validity,
)

SYM = "BTC/USD"
T0 = parse_ts_ns("2026-10-18T02:00:00Z")
MS = 1_000_000
META = {"stream": "l3", "depth": 10, "pairs": {SYM: {"price_precision": 1, "qty_precision": 8}}}
PUB_META = {**META, "stream": "public"}


def D(x) -> Decimal:
    return Decimal(str(x))


class L3Tape:
    """Recorded L3 lines with real checksums, built by applying each item to a shadow book.
    Times are seconds after T0; the exchange clock equals the receive clock unless `ts` is given."""

    def __init__(self, depth: int = 10):
        self.shadow = L3Book(PairInfo(SYM, 1, 8), depth)
        self.lines: list[tuple[int, str, dict]] = []
        self.n = 0

    def meta(self, t, meta=META):
        self.lines.append((T0 + round(t * S), "meta", meta))

    def status(self, t, conn):
        self.lines.append((T0 + round(t * S), "msg", {"channel": "status", "type": "update",
                                                         "data": [{"connection_id": conn}]}))

    def heartbeat(self, t):
        self.lines.append((T0 + round(t * S), "msg", {"channel": "heartbeat"}))

    def _emit(self, t, msg_type, bids=(), asks=(), bad=False, ts=None, record=True):
        item = {"symbol": SYM, "bids": list(bids), "asks": list(asks), "checksum": 0,
                "timestamp": format_ns(T0 + round((t if ts is None else ts) * S))}
        self.shadow.apply(msg_type, dict(item))
        self.shadow.synced = True
        item["checksum"] = self.shadow.checksum() ^ (1 if bad else 0)
        if record:
            self.lines.append((T0 + round(t * S), "msg", {"channel": "level3", "type": msg_type, "data": [item]}))

    def first_snapshot(self, t):
        self.shadow.reset()
        self._emit(t, "snapshot", bids=[{"order_id": "B0", "limit_price": D("100.0"), "order_qty": D(1)}],
                   asks=[{"order_id": "A0", "limit_price": D("101.0"), "order_qty": D(1)}])

    def snapshot(self, t, ts=None, reverse_queue=False, bad=False):
        """A fresh snapshot of the shadow's current state (equal to the running book unless updates
        were dropped with record=False)."""
        sides = {}
        for name in ("bids", "asks"):
            sides[name] = [
                {"order_id": oid, "limit_price": price, "order_qty": qty}
                for price, level in self.shadow.side(name).items()
                for oid, qty in (reversed(level.items()) if reverse_queue else level.items())
            ]
        self.shadow.reset()
        self._emit(t, "snapshot", sides["bids"], sides["asks"], bad=bad, ts=ts)

    def add(self, t, price="99.0", bad=False, ts=None, record=True):
        self.n += 1
        ev = {"event": "add", "order_id": f"B{self.n}", "limit_price": D(price), "order_qty": D(1)}
        self._emit(t, "update", bids=[ev], bad=bad, ts=ts, record=record)

    def records(self, **kw):
        return list(records_from(self.lines, **kw))


def l3_validity(tape: L3Tape, **kw) -> Validity:
    return Validity.build(l3_records=tape.records(**kw))


def spans(v: Validity, feed=L3, sym=SYM):
    return [(r.start_ns - T0, r.end_ns - T0, r.start_reason, r.end_reason)
            for r in v.intervals(feed, sym).itertuples()]


def sec(x):
    return round(x * S)


def opened(t=1):
    tape = L3Tape()
    tape.meta(0)
    tape.status(0, conn=1)
    tape.first_snapshot(t)
    return tape


# --- book feeds: opening and break reasons -------------------------------------------------------------------


def test_clean_stream_is_one_interval():
    tape = opened(2)
    for i in range(3, 20):
        tape.add(i)
    v = l3_validity(tape)
    assert spans(v) == [(sec(2), sec(19), START_OF_DATA, END_OF_DATA)]
    row = v.intervals(L3, SYM).iloc[0]
    assert row["items"] == 18 and row["resyncs"] == 0
    cov = v.coverage["feeds"][L3][SYM]
    assert cov["checksum_fail"] == 0 and cov["checksum_pass_rate"] == 1.0 and cov["pct_valid"] == 100.0


def test_updates_before_the_first_snapshot_are_not_valid():
    tape = L3Tape()
    tape.meta(0)
    tape.shadow.reset()
    tape.shadow.synced = True
    tape.add(1)  # an update with no snapshot behind it
    tape.first_snapshot(2)
    v = l3_validity(tape)
    assert spans(v) == [(sec(2), sec(2), START_OF_DATA, END_OF_DATA)]
    assert v.coverage["feeds"][L3][SYM]["skipped_unsynced"] == 1


def test_checksum_failure_ends_one_ns_before_the_bad_item_until_next_snapshot():
    tape = opened(1)
    tape.add(2)
    tape.add(3, bad=True)  # desync
    tape.add(4)            # ignored: no snapshot since the failure
    tape.snapshot(5)       # resync
    tape.add(6)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(3) - 1, START_OF_DATA, CHECKSUM_FAIL),
                        (sec(5), sec(6), CHECKSUM_FAIL, END_OF_DATA)]
    cov = v.coverage["feeds"][L3][SYM]
    assert cov["desyncs"] == 1 and cov["desync_s"]["max"] == 2.0 and cov["skipped_unsynced"] == 1
    assert cov["checksum_fail"] == 1


def test_gap_followed_by_updates_without_a_snapshot_stays_invalid():  # D3
    tape = opened(1)
    tape.add(2)
    tape.add(20)  # 18 s of silence; the book still "matches", but nothing proves it
    tape.add(21)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(2), START_OF_DATA, GAP)]
    tape.snapshot(22)
    tape.add(23)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(2), START_OF_DATA, GAP), (sec(22), sec(23), GAP, END_OF_DATA)]
    assert v.coverage["streams"]["l3"]["gaps"] == 1 and v.coverage["streams"]["l3"]["longest_silence_s"] == 18.0


def test_heartbeats_keep_the_stream_alive_without_book_updates():
    tape = opened(1)
    for i in range(2, 30):
        tape.heartbeat(i)
    tape.add(30)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(30), START_OF_DATA, END_OF_DATA)]
    assert v.coverage["feeds"][L3][SYM]["longest_quiet_in_interval_s"] == 29.0


def test_reconnect_breaks_and_needs_a_snapshot():
    tape = opened(1)
    tape.add(2)
    tape.status(3, conn=2)  # new connection
    tape.add(4)             # not trusted: no snapshot on the new connection yet
    tape.snapshot(5)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(2), START_OF_DATA, RECONNECT), (sec(5), sec(5), RECONNECT, END_OF_DATA)]
    assert v.coverage["streams"]["l3"]["reconnects"] == 1


def test_reconnect_after_file_rotation_is_detected():
    """Rotation keeps the connection (no new status message); a later status with a new connection_id,
    in the next file, is still a reconnect (ported from the old IntervalTracker tests)."""
    tape = opened(1)
    tape.meta(2)  # rotation
    tape.snapshot(3)  # equal: the rotation is seamless
    tape.add(4)
    tape.status(6, conn=2)
    tape.snapshot(7)
    v = l3_validity(tape)
    assert [s[3] for s in spans(v)] == [RECONNECT, END_OF_DATA]
    assert v.coverage["streams"]["l3"]["reconnects"] == 1 and v.coverage["streams"]["l3"]["sessions"] == 2


def test_exchange_time_going_backwards_breaks():
    tape = opened(1)
    tape.add(2)
    tape.add(3, ts=1.5)  # earlier than the previous trusted item
    tape.add(4)
    tape.snapshot(5)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(2), START_OF_DATA, TS_BACKWARDS), (sec(5), sec(5), TS_BACKWARDS, END_OF_DATA)]
    assert v.coverage["feeds"][L3][SYM]["ts_backwards"] == 1


def test_truncated_file_breaks():
    tape = opened(1)
    tape.add(2)
    recs = tape.records()
    marker = StreamRecord(recs[-1].file, recs[-1].line_no + 1, recs[-1].seq + 1, recs[-1].recv_ns, KIND_TRUNCATED,
                          {"error": "EOFError", "lines_read": recs[-1].line_no})
    tracker = BookFeedTracker(L3)
    for r in [*recs, marker]:
        tracker.feed_record(r)
    v = Validity.from_trackers([tracker])
    assert spans(v) == [(sec(1), sec(2), START_OF_DATA, TRUNCATED)]


def test_session_change_breaks():
    tape = opened(1)
    tape.add(2)
    tape.meta(3, {**META, "depth": 25})
    tape.add(4)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(2), START_OF_DATA, SESSION_CHANGE)]


def test_equal_timestamp_checksum_failure_rolls_the_end_back():
    """A bad item stamped at the same exchange time as trusted items: as-of t would include it, so
    those items leave the interval too and positions agree with times."""
    tape = opened(1)
    tape.add(2)
    tape.add(3)
    tape.add(3.0000001, ts=3, bad=True)
    v = l3_validity(tape)
    row = v.intervals(L3, SYM).iloc[0]
    assert (row["end_ns"], row["end_reason"], row["items"]) == (T0 + sec(3) - 1, CHECKSUM_FAIL, 2)
    recs = tape.records()
    item_at_3 = [r for r in recs if r.recv_ns == T0 + sec(3)][0]
    item_at_2 = [r for r in recs if r.recv_ns == T0 + sec(2)][0]
    assert v.item_interval(L3, SYM, item_at_3.pos) is None and v.item_interval(L3, SYM, item_at_2.pos) == 0


# --- D4 resync continuity ---------------------------------------------------------------------------------------


def test_continuous_resync_keeps_the_interval():
    tape = opened(1)
    tape.add(2)
    tape.snapshot(3)  # equal to the running book
    tape.add(4)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(4), START_OF_DATA, END_OF_DATA)]
    assert v.intervals(L3, SYM).iloc[0].resyncs == 1
    cov = v.coverage["feeds"][L3][SYM]
    assert (cov["resyncs_continuous"], cov["resyncs_breaking"]) == (1, 0)
    assert cov["median_length_without_d4_s"] == 1.5  # the pre-D4 rule would cut [1, 3] and [3, 4]


def test_breaking_resync_ends_before_the_snapshot():
    tape = opened(1)
    tape.add(2)
    tape.add(2.5, price="98.0", record=False)  # lost between unsubscribe and the new snapshot
    tape.snapshot(3)
    tape.add(4)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(2), START_OF_DATA, RESYNC_BREAK), (sec(3), sec(4), RESYNC_BREAK, END_OF_DATA)]
    cov = v.coverage["feeds"][L3][SYM]
    assert (cov["resyncs_continuous"], cov["resyncs_breaking"]) == (0, 1)
    # the lost add was the third bid level: inside the checksummed top 10
    assert cov["resyncs_breaking_by_first_diff_rank"] == {"1": 0, "2-10": 1, "11+": 0}
    assert cov["resyncs_breaking_only_queue_order"] == 0


def test_queue_order_difference_breaks():
    tape = opened(1)
    tape.add(2, price="100.0")  # B1 joins B0's level
    tape.snapshot(3, reverse_queue=True)  # same orders and sizes, different priority
    v = l3_validity(tape)
    assert [s[3] for s in spans(v)] == [RESYNC_BREAK, END_OF_DATA]
    assert v.coverage["feeds"][L3][SYM]["resyncs_breaking_only_queue_order"] == 1


def test_thin_snapshot_must_match_the_book_depth():
    tape = opened(1)
    tape.add(2, price="98.0")
    tape.add(2.5, price="97.0")
    # a snapshot listing only the best two bid levels (fewer than the depth of 10): the book has a third
    full = {name: [(p, dict(lvl)) for p, lvl in tape.shadow.side(name).items()] for name in ("bids", "asks")}
    bids = [{"order_id": oid, "limit_price": p, "order_qty": q} for p, lvl in full["bids"][:2] for oid, q in lvl.items()]
    asks = [{"order_id": oid, "limit_price": p, "order_qty": q} for p, lvl in full["asks"] for oid, q in lvl.items()]
    tape.shadow.reset()
    tape._emit(3, "snapshot", bids, asks)
    v = l3_validity(tape)
    assert [s[3] for s in spans(v)] == [RESYNC_BREAK, END_OF_DATA]


def test_snapshot_stamped_inside_the_previous_interval_trims_it():
    """Intervals never overlap: a snapshot older than the end of the interval before it moves that end
    back to 1 ns before the snapshot, and its later items leave it."""
    tape = opened(1)
    tape.add(2)
    tape.add(3)
    tape.add(4, ts=2.2)  # exchange time goes backwards: the interval ends at 3 s
    tape.snapshot(5, ts=2.5)  # ... and the next snapshot is stamped before that
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(2.5) - 1, START_OF_DATA, TS_BACKWARDS),
                        (sec(2.5), sec(2.5), TS_BACKWARDS, END_OF_DATA)]
    assert v.intervals(L3, SYM).iloc[0]["items"] == 2
    item_at_3 = [r for r in tape.records() if r.recv_ns == T0 + sec(3)][0]
    assert v.item_interval(L3, SYM, item_at_3.pos) is None


def test_seamless_file_boundary():
    """Hourly rotation: meta, updates from the old subscription, then the fresh snapshot."""
    tape = opened(1)
    tape.add(2)
    tape.meta(3)
    tape.add(3.1)  # still trusted: same connection, checksum verified
    tape.snapshot(3.5)
    tape.add(4)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(4), START_OF_DATA, END_OF_DATA)]
    cov = v.coverage["feeds"][L3][SYM]
    assert (cov["resyncs_continuous"], cov["resyncs_continuous_at_file_boundary"]) == (1, 1)


def test_file_boundary_with_a_different_snapshot_breaks():
    tape = opened(1)
    tape.add(2)
    tape.meta(3)
    tape.add(3.1)
    tape.add(3.2, price="98.0", record=False)  # lost during the resubscription
    tape.snapshot(3.5)
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(3.1), START_OF_DATA, FILE_BOUNDARY),
                        (sec(3.5), sec(3.5), FILE_BOUNDARY, END_OF_DATA)]


def test_snapshot_stamped_before_the_last_item_breaks_without_overlap():
    tape = opened(1)
    tape.add(2)
    tape.add(3)
    tape.snapshot(4, ts=2.5)  # equal content, but older than an applied item
    v = l3_validity(tape)
    assert spans(v) == [(sec(1), sec(2.5) - 1, START_OF_DATA, TS_BACKWARDS),
                        (sec(2.5), sec(2.5), TS_BACKWARDS, END_OF_DATA)]


# --- L2 -------------------------------------------------------------------------------------------------------


class L2Tape:
    def __init__(self):
        self.shadow = L2Book(PairInfo(SYM, 1, 8), 10)
        self.lines = [(T0, "meta", PUB_META)]

    def _emit(self, t, msg_type, bids, asks, bad=False, record=True):
        item = {"symbol": SYM, "bids": bids, "asks": asks, "checksum": 0, "timestamp": format_ns(T0 + sec(t))}
        self.shadow.apply(msg_type, dict(item))
        self.shadow.synced = True
        item["checksum"] = self.shadow.checksum() ^ (1 if bad else 0)
        if record:
            self.lines.append((T0 + sec(t), "msg", {"channel": "book", "type": msg_type, "data": [item]}))

    def snapshot(self, t):
        levels = {n: [{"price": p, "qty": q} for p, q in self.shadow.side(n).items()] for n in ("bids", "asks")}
        if not levels["bids"]:
            levels = {"bids": [{"price": D("100.0"), "qty": D(1)}], "asks": [{"price": D("101.0"), "qty": D(2)}]}
        self.shadow.reset()
        self._emit(t, "snapshot", levels["bids"], levels["asks"])

    def level(self, t, price, qty, bad=False, record=True):
        self._emit(t, "update", [{"price": D(price), "qty": D(qty)}], [], bad=bad, record=record)


def test_l2_feed_checksums_and_resyncs():
    tape = L2Tape()
    tape.snapshot(1)
    tape.level(2, "99.0", 3)
    tape.snapshot(3)                  # continuous
    tape.level(4, "98.0", 1, bad=True)
    tape.snapshot(5)
    tape.level(6, "97.0", 1, record=False)
    tape.snapshot(7)                  # breaking
    v = Validity.build(public_records=records_from(tape.lines))
    assert spans(v, L2) == [(sec(1), sec(4) - 1, START_OF_DATA, CHECKSUM_FAIL),
                            (sec(5), sec(5), CHECKSUM_FAIL, RESYNC_BREAK),
                            (sec(7), sec(7), RESYNC_BREAK, END_OF_DATA)]
    cov = v.coverage["feeds"][L2][SYM]
    assert (cov["resyncs_continuous"], cov["resyncs_breaking"], cov["checksum_fail"]) == (1, 1, 1)


# --- trade feed -----------------------------------------------------------------------------------------------


def trade(t, tid, side="buy", price="100.0", qty="0.5", **extra):
    item = {"symbol": SYM, "side": side, "price": D(price), "qty": D(qty), "ord_type": "market", "trade_id": tid,
            "timestamp": format_ns(T0 + sec(t)), **extra}
    return (T0 + sec(t), "msg", {"channel": "trade", "type": "update", "data": [item]})


def heartbeats(a, b):
    return [(T0 + sec(t), "msg", {"channel": "heartbeat"}) for t in range(a, b)]


def book_tick(t):
    return (T0 + sec(t), "msg", {"channel": "book", "type": "update", "data": [
        {"symbol": SYM, "bids": [], "asks": [], "checksum": 0, "timestamp": format_ns(T0 + sec(t))}]})


def trade_validity(lines) -> Validity:
    lines = sorted(lines, key=lambda x: x[0])
    tracker = TradeFeedTracker([SYM])
    for r in records_from(lines):
        tracker.feed_record(r)
    return Validity.from_trackers([tracker])


def test_trade_feed_stretches_and_holes():
    lines = [(T0, "meta", PUB_META), book_tick(0), *heartbeats(1, 10), book_tick(10),
             trade(1, 1), trade(2, 2),
             trade(3, 4),                       # trade_id 3 is missing: hole [2 s, 3 s]
             trade(5, 5, side="sideways"),      # unusable side: point hole at 5 s
             trade(6, 6), trade(6.5, 6, qty="9"),  # conflicting duplicate: point holes at 6 s and 6.5 s
             trade(7, 7), trade(7, 7),          # exact duplicate: harmless
             (T0 + sec(8), "meta", PUB_META)]   # rotation: not a break for the trade feed
    v = trade_validity(lines)
    assert spans(v, TRADES) == [
        (0, sec(2) - 1, START_OF_DATA, "trade_id_gap"),
        (sec(3) + 1, sec(5) - 1, "trade_id_gap", "bad_print"),
        (sec(5) + 1, sec(6) - 1, "bad_print", "conflicting_print"),
        (sec(6) + 1, sec(6.5) - 1, "conflicting_print", "conflicting_print"),
        (sec(6.5) + 1, sec(10), "conflicting_print", END_OF_DATA),
    ]
    diag = v.coverage["feeds"][TRADES]["diag"]
    assert diag["trade_id_gaps"] == 1 and diag["conflicting_trade_id"] == 1 and diag["duplicate_trade_id"] == 1
    assert diag["invalid_side"] == 1
    assert v.covers(TRADES, SYM, sec(7) + T0, sec(9) + T0) and not v.covers(TRADES, SYM, T0 + sec(1), T0 + sec(4))


def test_trade_feed_breaks_on_silence_and_reconnect():
    lines = [(T0, "meta", PUB_META), book_tick(0), *heartbeats(1, 4), trade(3, 1),
             trade(20, 2),  # 17 s of silence before it
             (T0 + sec(21), "msg", {"channel": "status", "data": [{"connection_id": 1}]}),
             trade(22, 3),
             (T0 + sec(23), "msg", {"channel": "status", "data": [{"connection_id": 2}]}),
             trade(24, 4)]
    v = trade_validity(lines)
    assert [(s[2], s[3]) for s in spans(v, TRADES)] == [(START_OF_DATA, GAP), (GAP, RECONNECT),
                                                        (RECONNECT, END_OF_DATA)]


# --- the table ------------------------------------------------------------------------------------------------


def mixed_tape() -> L3Tape:
    tape = opened(1)
    tape.add(2)
    tape.snapshot(3)
    tape.add(4, bad=True)
    tape.snapshot(5)
    tape.add(6)
    tape.add(30)
    tape.snapshot(31)
    return tape


def test_build_is_deterministic_and_round_trips(tmp_path):
    a, b = l3_validity(mixed_tape()), l3_validity(mixed_tape())
    assert a.content_hash() == b.content_hash()
    a.write(tmp_path / "x")
    back = Validity.read(tmp_path / "x")
    assert back.content_hash() == a.content_hash() and back.coverage == a.coverage
    assert (tmp_path / "x" / "valid_intervals.parquet").exists() and (tmp_path / "x" / "coverage.json").exists()


def test_queries():
    v = l3_validity(mixed_tape())
    assert spans(v) == [(sec(1), sec(4) - 1, START_OF_DATA, CHECKSUM_FAIL), (sec(5), sec(6), CHECKSUM_FAIL, GAP),
                        (sec(31), sec(31), GAP, END_OF_DATA)]
    assert v.interval_at(L3, SYM, T0 + sec(3.5)) == 0 and v.interval_at(L3, SYM, T0 + sec(4.5)) is None
    assert v.interval_at(L3, SYM, T0 + sec(31)) == 2 and v.interval_at(L3, "ETH/USD", T0) is None
    assert v.covers(L3, SYM, T0 + sec(1), T0 + sec(3)) and not v.covers(L3, SYM, T0 + sec(1), T0 + sec(5.5))
    assert v.symbols(L3) == [SYM]


def test_overlapping_tables_are_rejected():
    tape = opened(1)
    tape.add(2)
    v = l3_validity(tape)
    bad = pd.concat([v.table, v.table], ignore_index=True)
    with pytest.raises(ValueError):
        Validity(bad)


def test_positions_are_global_and_ordered():
    assert msg_pos("l3_2026-10-18T03.jsonl.gz", 5) > msg_pos("l3_2026-10-18T02.jsonl.gz", 900_000)
    assert msg_pos(Path("x/public_2026-10-18T03.jsonl.gz"), 5) == msg_pos("l3_2026-10-18T03.jsonl.gz", 5)
    with pytest.raises(ValueError):
        msg_pos("notes.txt", 1)


# --- the 12-hour capture --------------------------------------------------------------------------------------

RAW = Path(__file__).resolve().parents[1] / "data" / "raw"


@pytest.fixture(scope="module")
def real_validity():
    l3, pub = sorted(RAW.glob("l3/*/*.jsonl.gz")), sorted(RAW.glob("public/*/*.jsonl.gz"))
    if not l3:
        pytest.skip("no recordings under data/raw")
    return Validity.from_files(l3, pub, symbols=["BTC/USD", "ETH/USD"])


@pytest.mark.realdata
def test_real_checksum_failures_match_the_review(real_validity):
    """REVIEW_REPORT.md counted 28 BTC / 17 ETH L3 checksum failures on the 12-hour capture."""
    l3 = real_validity.coverage["feeds"][L3]
    assert (l3["BTC/USD"]["checksum_fail"], l3["ETH/USD"]["checksum_fail"]) == (28, 17)


@pytest.mark.realdata
def test_real_table_is_consistent(real_validity):
    t = real_validity.table
    assert set(t["feed"]) == {L3, L2, TRADES}
    assert (t["end_ns"] >= t["start_ns"]).all() and (t["end_pos"] >= t["start_pos"]).all()
    for feed in (L3, L2):
        assert set(t[t["feed"] == feed]["start_reason"]) <= {START_OF_DATA, CHECKSUM_FAIL, GAP, RECONNECT, TRUNCATED,
                                                             TS_BACKWARDS, RESYNC_BREAK, FILE_BOUNDARY,
                                                             SESSION_CHANGE, "bad_timestamp"}
