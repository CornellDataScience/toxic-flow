"""Event log (toxicflow.kraken.eventlog): labels, the shared µs-exact matcher, Parquet tables."""

from decimal import Decimal

import pyarrow.parquet as pq
import pytest

from toxicflow.execsim.reader import records_from
from toxicflow.execsim.trades import TradeIndex
from toxicflow.kraken.book import L3Book, PairInfo
from toxicflow.kraken.eventlog import EVENTS_FILE, TOB_FILE, TRADES_FILE, build, parse_ts_ns
from toxicflow.parquet_io import content_hash
from toxicflow.validity import Validity

SYM = "BTC/USD"
S = 1_000_000_000
T0 = parse_ts_ns("2026-10-18T02:00:00Z")


def meta(depth=10, stream="l3"):
    return {"stream": stream, "depth": depth, "pairs": {SYM: {"price_precision": 1, "qty_precision": 8}}}


def ts(sec: float) -> str:
    ns = round(sec * S)
    return f"2026-10-18T02:{ns // S // 60:02d}:{ns // S % 60:02d}.{ns % S:09d}Z"


def o(oid, price, qty, event=None, at=None):
    d = {"order_id": oid, "limit_price": Decimal(price), "order_qty": Decimal(qty), "timestamp": at}
    return {**d, "event": event} if event else d


class Feed:
    """Recorded L3 records with real checksums, built by applying each item to a shadow L3Book."""

    def __init__(self, depth=10):
        self.shadow = L3Book(PairInfo(SYM, 1, 8), depth)
        self.records = [(T0 - S, "meta", meta(depth))]

    def item(self, sec, msg_type, bids=(), asks=(), bad=False):
        item = {"symbol": SYM, "bids": list(bids), "asks": list(asks), "checksum": 0, "timestamp": ts(sec)}
        self.shadow.apply(msg_type, dict(item))
        self.shadow.synced = True
        item["checksum"] = self.shadow.checksum() ^ (1 if bad else 0)
        self.records.append((T0 + round(sec * S), "msg", {"channel": "level3", "type": msg_type, "data": [item]}))

    def snapshot(self, sec, bids, asks):
        self.shadow.reset()
        self.item(sec, "snapshot", bids, asks)


def book_tick(sec):
    """An L2 book message: it shows the public stream live at that exchange time (trade-feed coverage)."""
    return {"channel": "book", "type": "update", "data": [{"symbol": SYM, "bids": [], "asks": [], "checksum": 0,
                                                         "timestamp": ts(sec)}]}


def public(trades, until_s=60):
    """A healthy public stream (a book message every second) plus trade messages:
    (sec, taker_side, price, qty, trade_id). Trade times are on the wire's µs grid."""
    recs = [(T0 + i * S, book_tick(i)) for i in range(0, until_s)]
    for sec, side, price, qty, tid in trades:
        recs.append((T0 + round(sec * S), {"channel": "trade", "type": "update", "data": [
            {"symbol": SYM, "side": side, "price": Decimal(price), "qty": Decimal(qty), "ord_type": "market",
             "trade_id": tid, "timestamp": ts(sec)}]}))
    return sorted(recs, key=lambda r: r[0])


def run(feed, trade_records, out_dir=None):
    """Validity (L3 + trade feed) from the same synthetic streams, then the event log."""
    l3 = list(records_from(feed.records))
    pub_lines = [(T0 - 3 * S, "meta", meta(stream="public"))] + [(recv, "msg", msg) for recv, msg in trade_records]
    validity = Validity.build(l3_records=l3, public_records=records_from(pub_lines))
    index = TradeIndex.from_records(records_from(pub_lines), [SYM])
    return build(l3, index, validity, out_dir)


def tables(feed, trade_records):
    res = run(feed, trade_records)
    return res["events"].to_pylist(), res["trades"].to_pylist(), res


def base_feed(depth=10):
    f = Feed(depth)
    f.snapshot(1, bids=[o("B1", "100.0", "1", at=ts(0.1)), o("B2", "100.0", "2", at=ts(0.2)),
                        o("B3", "99.0", "5", at=ts(0.3))],
               asks=[o("A1", "101.0", "3", at=ts(0.4))])
    return f


def updates(events):
    return [(e["order_id"], e["event"], e["action"], e["delete_kind"] or e["reduction_kind"], e["evidence"])
            for e in events if e["event"] != "snapshot"]


def test_old_order_timestamp_still_matches_its_trade():
    """§4.1 regression: Kraken stamps a delete with the order's ORIGINAL time; the trade carries the item
    time. The old matcher anchored on the order time (±100 ms) and called this fill a cancel."""
    f = base_feed()
    f.item(2.010, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1))])  # order ts 1.9 s before its item
    events, trades, _ = tables(f, public([(2.010, "sell", "100.0", "1", 7)]))
    (fill,) = [e for e in events if e["event"] == "delete"]
    assert (fill["action"], fill["delete_kind"], fill["evidence"]) == ("delete", "fill", "trade_confirmed")
    assert fill["exchange_ts_ns"] == T0 + 2_010_000_000 and fill["order_ts_ns"] == T0 + 100_000_000
    assert fill["trade_ids"] == [7] and fill["matched_qty_lots"] == 100_000_000
    assert (trades[0]["matched_qty_lots"], trades[0]["hidden_liquidity"]) == (100_000_000, False)
    assert (trades[0]["event_msg_ids"], trades[0]["event_in_msg_idx"]) == ([fill["msg_id"]], [0])


def test_fill_partial_fill_and_cancels():
    f = base_feed()
    f.item(2.010, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1))])     # traded
    f.item(2.020, "update", bids=[o("B2", "100.0", "1.5", "modify", ts(0.2))])   # 0.5 traded
    f.item(2.030, "update", bids=[o("B3", "99.0", "5", "delete", ts(0.3))])      # deep: cancel
    f.item(2.040, "update", asks=[o("A1", "101.0", "2", "modify", ts(0.4))])     # touch, no trade
    f.item(2.050, "update", bids=[o("B2", "100.0", "1.5", "delete", ts(0.2))])   # touch, no trade
    trades = public([(2.010, "sell", "100.0", "1", 7), (2.020, "sell", "100.0", "0.5", 8)])
    events, trade_rows, _ = tables(f, trades)
    assert updates(events) == [
        ("B1", "delete", "delete", "fill", "trade_confirmed"),
        ("B2", "modify", "modify_down", "fill", "trade_confirmed"),
        ("B3", "delete", "delete", "cancel", "not_at_touch"),
        ("A1", "modify", "modify_down", "cancel", "no_trade"),
        ("B2", "delete", "delete", "cancel", "no_trade"),
    ]
    partial = events[5]
    assert partial["trade_ids"] == [8] and partial["qty_delta_lots"] == -50_000_000 and partial["queue_pos"] == 0
    assert all(e["valid"] for e in events)
    assert [(t["trade_id"], t["maker_side"], t["matched_qty_lots"]) for t in trade_rows] == [
        (7, 1, 100_000_000), (8, 1, 50_000_000)]


def test_trade_stamped_outside_the_item_microsecond_does_not_match():
    """No time window: a print 11 ms after the delete is not its execution (the old ±100 ms rule matched it)."""
    f = base_feed()
    f.item(2.010, "update", bids=[o("B1", "100.0", "1", "delete", ts(2.010))])
    f.item(3, "update", asks=[o("A2", "102.0", "1", "add", ts(3))])  # keeps the L3 interval open past the print
    events, trade_rows, _ = tables(f, public([(2.021, "sell", "100.0", "1", 7)]))
    assert updates(events)[0] == ("B1", "delete", "delete", "cancel", "no_trade")
    assert trade_rows[0]["matched_qty_lots"] == 0 and trade_rows[0]["hidden_liquidity"] is True


def test_multi_order_sweep_in_one_message():
    """One sell takes B1 (whole) and part of B2, both at 100.0: one message, two prints."""
    f = base_feed()
    f.item(2.5, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1)), o("B2", "100.0", "1.5", "modify", ts(0.2))])
    events, trade_rows, _ = tables(f, public([(2.5, "sell", "100.0", "1", 10), (2.5, "sell", "100.0", "0.5", 11)]))
    assert updates(events) == [("B1", "delete", "delete", "fill", "trade_confirmed"),
                               ("B2", "modify", "modify_down", "fill", "trade_confirmed")]
    assert [e["trade_ids"] for e in events[-2:]] == [[10], [11]]
    assert [e["in_msg_idx"] for e in events[-2:]] == [0, 1] and events[-1]["msg_id"] == events[-2]["msg_id"]
    assert all(not t["hidden_liquidity"] for t in trade_rows)


def test_multi_level_sweep():
    """A sell sweeps 100.0 (B1, B2) and 99.0 (B3 partly); the later level's print is stamped 1 µs later."""
    f = base_feed()
    f.item(3, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1)), o("B2", "100.0", "2", "delete", ts(0.2)),
                              o("B3", "99.0", "4", "modify", ts(0.3))])
    trades = public([(3, "sell", "100.0", "1", 20), (3, "sell", "100.0", "2", 21), (3.000001, "sell", "99.0", "1", 22)])
    events, trade_rows, _ = tables(f, trades)
    assert updates(events) == [("B1", "delete", "delete", "fill", "trade_confirmed"),
                               ("B2", "delete", "delete", "fill", "trade_confirmed"),
                               ("B3", "modify", "modify_down", "fill", "trade_plausible")]
    b3 = events[-1]
    assert b3["at_touch"] and b3["best_bid_ticks"] == 990 and b3["level_rank"] == 1
    assert [t["matched_qty_lots"] for t in trade_rows] == [100_000_000, 200_000_000, 100_000_000]


def test_ambiguous_reductions_resolve_to_unknown():
    f = base_feed()
    f.item(2, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1))])   # trades cover half of it
    f.item(5, "update", asks=[o("A1", "101.0", "3", "delete", ts(0.4))])   # inside a trade_id hole (1 -> 5)
    trades = public([(2, "sell", "100.0", "0.5", 1), (8, "sell", "99.0", "1", 5)])
    events, trade_rows, res = tables(f, trades)
    assert updates(events) == [("B1", "delete", "delete", "unknown", "trades_partial"),
                               ("A1", "delete", "delete", "unknown", "no_trade_coverage")]
    assert events[4]["matched_qty_lots"] == 50_000_000
    summ = res["summary"]["symbols"][SYM]
    assert summ["reductions_valid"]["share_count"] == {"unknown": 1.0}
    assert any("unknown share" in w for w in res["summary"]["warnings"])


def test_no_trade_feed_means_unknown_not_cancel():
    f = base_feed()
    f.item(2, "update", bids=[o("B1", "100.0", "1", "delete", ts(2))])
    events, _, _ = tables(f, [])  # no public recording at all
    assert updates(events) == [("B1", "delete", "delete", "unknown", "no_trade_coverage")]


def test_structural_reentry_and_old_timestamp_adds():
    """Depth 3. A better bid pushes level 98.0 (B4) out of the depth; when the touch empties, Kraken
    re-sends B4 as an add with its original timestamp at the deepest level: a reentry. An unseen order with
    an old timestamp at the deepest level is a reentry too; one inside the book is add_old_ts."""
    f = Feed(depth=3)
    f.snapshot(1, bids=[o("B1", "100.0", "1", at=ts(0.5)), o("B3", "99.0", "1", at=ts(0.5)),
                        o("B4", "98.0", "1", at=ts(0.5))], asks=[o("A1", "101.0", "1", at=ts(0.5))])
    f.item(2, "update", bids=[o("B0", "100.5", "1", "add", ts(2))])            # B4's level leaves the depth
    f.item(3, "update", bids=[o("B0", "100.5", "1", "delete", ts(2)),          # touch cancelled ...
                              o("B4", "98.0", "1", "add", ts(0.5))])           # ... and B4 comes back
    f.item(4, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.5)),
                              o("B9", "97.0", "2", "add", ts(1.0))])           # never seen, old, deepest
    f.item(5, "update", bids=[o("B8", "99.5", "1", "add", ts(1.0))])           # old, inside the book
    f.item(6, "update", bids=[o("B7", "99.6", "1", "add", ts(6))])             # fresh
    events, _, res = tables(f, public([]))
    adds = [(e["order_id"], e["action"], e["is_refill"], e["evidence"], e["level_rank"])
            for e in events if e["event"] == "add"]
    assert adds == [
        ("B0", "new", False, "fresh", 1),
        ("B4", "reentry", True, "truncated_id_at_deepest", 3),
        ("B9", "reentry", True, "old_ts_at_deepest", 3),
        ("B8", "add_old_ts", False, "old_ts_not_deepest", 1),
        ("B7", "new", False, "fresh", 1),
    ]
    assert res["summary"]["symbols"][SYM]["rows"]["orders_dropped_by_truncation"] >= 1


def test_queue_state_on_snapshot_and_adds():
    f = base_feed()
    f.item(2, "update", bids=[o("B4", "100.0", "0.7", "add", ts(2))])
    f.item(3, "update", bids=[o("B1", "100.0", "4", "modify", ts(3))])  # qty up: back of the queue
    events, _, _ = tables(f, public([]))
    snap = [(e["order_id"], e["queue_pos"], e["qty_ahead_lots"], e["level_rank"], e["side"]) for e in events[:4]]
    assert snap == [("B1", 0, 0, 1, 1), ("B2", 1, 100_000_000, 1, 1), ("B3", 0, 0, 2, 1), ("A1", 0, 0, 1, -1)]
    add, up = events[4], events[5]
    assert (add["action"], add["queue_pos"], add["qty_ahead_lots"], add["best_bid_ticks"]) == ("new", 2, 300_000_000, 1000)
    assert (up["action"], up["queue_pos"], up["qty_ahead_lots"], up["prev_qty_lots"]) == ("size_up", 2, 270_000_000, 100_000_000)


def test_readd_and_amend():
    f = base_feed()
    f.item(2, "update", asks=[o("A1", "101.0", "3", "delete", ts(2))])
    f.item(3, "update", asks=[o("A1", "101.0", "3", "add", ts(3))])             # same ID back
    f.item(5, "update", bids=[o("B3", "98.5", "5", "modify", ts(5))])           # price moved
    events, _, _ = tables(f, public([]))
    assert [(u[0], u[2], u[4]) for u in updates(events)[1:]] == [
        ("A1", "readd", "recently_deleted"), ("B3", "amend", "price_change")]


def test_validity_unsynced_and_checksum_failure():
    f = Feed()
    f.item(0.5, "update", bids=[o("X", "100.0", "1", "add", ts(0.5))])  # before any snapshot
    f.records[-1][2]["data"][0]["checksum"] = 0
    f.shadow.reset()
    f.snapshot(1, bids=[o("B1", "100.0", "1")], asks=[o("A1", "101.0", "3")])
    f.item(2, "update", bids=[o("B1", "100.0", "1", "delete", ts(2))], bad=True)
    events, _, _ = tables(f, public([(2, "sell", "100.0", "1", 1)]))
    assert [(e["order_id"], e["action"], e["delete_kind"], e["evidence"], e["valid"]) for e in events] == [
        ("X", "unsynced", None, "unsynced", False),
        ("B1", "snapshot", None, "snapshot", True), ("A1", "snapshot", None, "snapshot", True),
        ("B1", "delete", "unknown", "book_invalid", False),  # failed checksum: never consumes trades
    ]


def test_earlier_cancel_does_not_steal_a_later_fill_trade():
    f = base_feed()
    f.item(2.000, "update", bids=[o("B1", "100.0", "1", "delete", ts(2.000))])  # cancel at the touch
    f.item(2.020, "update", bids=[o("B2", "100.0", "2", "delete", ts(2.020))])  # filled 20 ms later
    events, trade_rows, _ = tables(f, public([(2.020, "sell", "100.0", "2", 1)]))
    assert [u[3:] for u in updates(events)] == [("cancel", "no_trade"), ("fill", "trade_confirmed")]
    assert trade_rows[0]["event_msg_ids"] == [events[-1]["msg_id"]]


def test_top_of_book_rows_and_microprice():
    f = base_feed()
    f.item(2, "update", bids=[o("B3", "99.0", "4", "modify", ts(0.3))])  # deep: touch unchanged, no row
    f.item(3, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1))])  # touch size 3 -> 2
    res = run(f, public([]))
    tob = res["top_of_book"].to_pylist()
    assert len(tob) == 2
    first, second = tob
    assert (first["bid_ticks"], first["ask_ticks"], first["bid_size_lots"], first["ask_size_lots"]) == (
        1000, 1010, 300_000_000, 300_000_000)
    assert first["mid"] == 100.5 and first["spread_ticks"] == 10 and first["microprice"] == pytest.approx(100.5)
    assert second["bid_size_lots"] == 200_000_000
    assert second["microprice"] == pytest.approx((100.0 * 3 + 101.0 * 2) / 5)
    assert all(r["valid"] for r in tob)


def test_parquet_output_is_deterministic(tmp_path):
    f = base_feed()
    f.item(2.010, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1))])
    f.item(2.5, "update", asks=[o("A2", "102.0", "1", "add", ts(2.5))])
    trades = public([(2.010, "sell", "100.0", "1", 7)])
    a = run(f, trades, tmp_path / "a")
    b = run(f, trades, tmp_path / "b")
    for name in (EVENTS_FILE, TRADES_FILE, TOB_FILE):
        assert content_hash(tmp_path / "a" / name) == content_hash(tmp_path / "b" / name)
    assert a["summary"]["content_hash"] == b["summary"]["content_hash"]
    ev = pq.read_table(tmp_path / "a" / EVENTS_FILE)
    assert ev.num_rows == 6 and ev.schema.field("side").type.bit_width == 8
    assert content_hash(ev) == content_hash(run(f, trades)["events"])  # in-memory equals on-disk
    summ = a["summary"]["symbols"][SYM]
    assert summ["rows"]["rows_equal_raw_events"] and summ["matched_lots_events_equal_trades"]
    assert summ["per_price"]["prices_fully_explained"] == summ["per_price"]["prices_with_trades"] == 1


def test_event_book_matches_l3book():
    """The event log's book (SimL3Book) gives the same checksums and orders as L3Book."""
    from toxicflow.execsim.sim_book import SimL3Book
    f = base_feed()
    f.item(2, "update", bids=[o("B4", "100.0", "0.7", "add"), o("B1", "100.0", "3", "modify"),
                              o("B2", "100.0", "1", "modify"), o("B3", "99.5", "5", "modify")],
           asks=[o("A2", "101.0", "1", "add"), o("A1", "101.0", "0", "delete")])
    a, b = L3Book(PairInfo(SYM, 1, 8), 10), SimL3Book(PairInfo(SYM, 1, 8), 10)
    for _, kind, msg in f.records:
        if kind == "msg":
            for item in msg["data"]:
                assert a.apply(msg["type"], item) is True and b.apply(msg["type"], item) is True
    assert a.orders == b.orders and len(b.last_events) == 6
    # B4 joins behind B1 and B2; B1's size-up sends it to the back; B2's size-down keeps its place, now first
    assert [e.qty_ahead_after for e in b.last_events[:3]] == [Decimal("3"), Decimal("2.7"), Decimal("0")]


# --- one hour of the 12-hour capture ----------------------------------------------------------------------

@pytest.mark.realdata
def test_real_hour_reconciles_and_shares_the_simulators_matcher():
    """On one recorded hour: rows equal raw events, every consumed lot is on both sides, and the event log's
    fills are exactly the reductions attribute_trades (the simulator's pass) covers with trades."""
    from collections import defaultdict
    from pathlib import Path

    from toxicflow.execsim.config import SimConfig
    from toxicflow.execsim.reader import RecordingReader
    from toxicflow.execsim.trades import attribute_trades

    raw = Path(__file__).resolve().parents[1] / "data" / "raw"
    l3 = sorted(raw.glob("l3/*/l3_2026-10-18T03.jsonl.gz"))
    pub = sorted(raw.glob("public/*/public_2026-10-18T0[234].jsonl.gz"))
    if not l3 or len(pub) < 3:
        pytest.skip("hour 2026-10-18T03 not under data/raw")
    syms = ["BTC/USD", "ETH/USD"]
    validity = Validity.from_files(l3, pub, symbols=syms)
    index = TradeIndex.from_files(pub, syms)
    res = build(RecordingReader(files=l3, symbols=syms), index, validity)
    summary = res["summary"]
    assert not [w for w in summary["warnings"] if "unknown share" in w]
    for sym in syms:
        s = summary["symbols"][sym]
        assert s["rows"]["rows_equal_raw_events"] and s["matched_lots_events_equal_trades"]
        assert s["per_price"]["prices_with_fill_above_trade"] == 0

    cfg = SimConfig(symbols=tuple(syms), order_qty={s: Decimal("0.001") for s in syms}, horizon_ns=60 * S)
    att = attribute_trades(cfg, TradeIndex.from_files(pub, syms), files=l3, validity=validity)
    covered = defaultdict(int)  # (symbol, msg_id, in_msg_idx) of reductions fully covered by trades
    for ref, r in att.by_ref.items():
        if all(p.evidence.name in ("TRADE_CONFIRMED", "TRADE_PLAUSIBLE") for p in r.parts):
            covered[r.order_id] += 1
    ev = res["events"].to_pandas()
    fills = ev[(ev["delete_kind"] == "fill") | (ev["reduction_kind"] == "fill")]
    assert len(fills) == sum(covered.values())
    assert fills["order_id"].value_counts().to_dict() == dict(covered)
