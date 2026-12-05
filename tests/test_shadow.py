"""Shadow-order validation (M6, toxicflow.shadow): real orders tracked with the simulator's QueueTracker."""

import sys
from decimal import Decimal
from pathlib import Path

from test_eventlog import SYM, T0, Feed, base_feed, meta, o, public, ts

from toxicflow.execsim.reader import records_from
from toxicflow.execsim.trades import TradeIndex
from toxicflow.execsim.queue_tracker import QueueTracker
from toxicflow.shadow import CancelsBehindAdvance, ShadowRunner, outcome
from toxicflow.validity import Validity

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import shadow_validation  # noqa: E402

D = Decimal
S = 1_000_000_000


def shadows(feed: Feed, trades, **kw):
    trade_records = public(trades)
    l3 = list(records_from(feed.records))
    pub = [(feed.records[0][0] - 2 * S, "meta", meta(stream="public"))] + [(r, "msg", m) for r, m in trade_records]
    validity = Validity.build(l3_records=l3, public_records=records_from(pub))
    runner = ShadowRunner(TradeIndex.from_records(records_from(pub), [SYM]), validity, [SYM], **kw)
    for rec in l3:
        runner.feed(rec)
    return {s.order_id: s for s in runner.finish()}, runner


def fill_sequence():
    """S1 joins the 100.0 bid behind B1 (1) and B2 (2); B1 trades, B2 cancels half, then a sweep takes B2 and part
    of S1, and a last print takes the rest of S1."""
    f = base_feed()
    f.item(2, "update", bids=[o("S1", "100.0", "1", "add", ts(2))])
    f.item(3, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1))])
    f.item(4, "update", bids=[o("B2", "100.0", "1.5", "modify", ts(0.2))])
    f.item(5, "update", bids=[o("B2", "100.0", "1.5", "delete", ts(0.2)), o("S1", "100.0", "0.6", "modify", ts(2))])
    f.item(6, "update", bids=[o("S1", "100.0", "0.6", "delete", ts(2))])
    f.item(10, "update")
    trades = [(3, "sell", "100.0", "1", 1), (5, "sell", "100.0", "1.5", 2), (5, "sell", "100.0", "0.4", 3),
              (6, "sell", "100.0", "0.6", 4)]
    return f, trades


def test_tracker_predicts_the_real_orders_fills_and_queue():
    got, runner = shadows(*fill_sequence())
    s = got["S1"]
    assert s.initial_ahead == D(3) and outcome(s) == "filled" and s.end_reason == "filled"
    assert s.true_first_fill_ts == T0 + 5 * S and s.true_filled == D(1)
    assert (s.pred_first_fill_ts, s.pred_fill_pos, s.pred_filled) == (s.true_first_fill_ts, s.true_fill_pos, D(1))
    assert s.checks == 3 and s.divergences == []  # after the items at 3, 4 and 5
    # L2 only: the half cancel of B2 at 4 is ahead of us for "front" (fills at 5) and behind for "back" (fills at 6)
    front, back, prorata = s.l2["front"], s.l2["back"], s.l2["prorata"]
    assert (front.first_fill_ts, front.filled) == (s.true_first_fill_ts, D(1))
    # "back" still believes 0.1 is ahead when the last print (0.6) arrives, so it books only 0.5
    assert back.first_fill_ts == T0 + 6 * S and back.filled == D("0.5")
    assert prorata.first_fill_ts == front.first_fill_ts
    assert runner.stats["shadows"] == 1


def test_only_fresh_adds_that_join_the_touch_are_tracked():
    f = base_feed(depth=3)
    f.item(2, "update", bids=[o("R1", "99.0", "1", "add", ts(0.05))])  # old timestamp: a depth re-entry
    f.item(3, "update", bids=[o("N1", "99.0", "1", "add", ts(3))])  # fresh but behind the touch
    f.item(4, "update", bids=[o("N2", "100.0", "1", "add", ts(4))])  # fresh, joins the touch
    f.item(8, "update")
    got, runner = shadows(f, [])
    assert set(got) == {"N2"} and outcome(got["N2"]) == "resting" and got["N2"].end_reason == "end_of_data"
    assert runner.stats["adds"] == 3 and runner.stats["new_adds"] == 2


def fifo_violation():
    """S1 is alone at the front; S2 joins behind it and is filled while S1 is not (an execution out of FIFO
    order); then S1 is cancelled."""
    f = base_feed()
    f.item(2, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1)), o("B2", "100.0", "2", "delete", ts(0.2))])
    f.item(3, "update", bids=[o("S1", "100.0", "1", "add", ts(3))])
    f.item(4, "update", bids=[o("S2", "100.0", "1", "add", ts(4))])
    f.item(5, "update", bids=[o("S2", "100.0", "1", "delete", ts(4))])
    f.item(6, "update", bids=[o("S1", "100.0", "1", "delete", ts(3))])
    f.item(10, "update")
    return f, [(5, "sell", "100.0", "1", 1)]


def test_a_fill_out_of_fifo_order_is_a_disagreement_on_both_orders():
    got, _ = shadows(*fifo_violation())
    s1, s2 = got["S1"], got["S2"]
    assert outcome(s1) == "canceled" and s1.true_filled == 0 and s1.pred_filled == D(1)  # predicted, not real
    assert outcome(s2) == "filled" and s2.pred_first_fill_ts is None  # real, not predicted: S1 was ahead
    assert s2.divergences == []  # the queue itself was tracked right


def test_tracking_ends_with_the_valid_interval():
    f = base_feed()
    f.item(2, "update", bids=[o("S1", "100.0", "1", "add", ts(2))])
    f.item(3, "update", bids=[o("B3", "99.0", "4", "modify", ts(0.3))], bad=True)  # checksum fails
    f.item(10, "update")
    got, _ = shadows(f, [])
    assert got["S1"].end_reason == "interval_end" and outcome(got["S1"]) == "resting"


def test_report_gate_and_diagnoses():
    a, _ = shadows(*fill_sequence(), blind=True)
    b, _ = shadows(*fifo_violation(), blind=True)
    df = shadow_validation.rows([*a.values(), *b.values()])
    rep = shadow_validation.report(df)
    assert rep["gate"]["filled_orders"] == 2 and rep["gate"]["fill_time_agreement"] == 0.5
    assert rep["gate"]["false_fills"] == 1 and not rep["gate"]["pass"]
    diag = {d["order_id"]: d["diagnosis"] for d in rep["disagreements"]}
    assert set(diag) == {"S1", "S2"}
    assert "no print reached" in diag["S2"] and "was not filled" in diag["S1"]
    bars = rep["symbols"][SYM]["buckets"]
    assert (bars["filled"]["n"], bars["filled"]["fill_time_disagreements"], bars["filled"]["missed_fills"]) == (2, 1, 1)
    assert (bars["canceled"]["unfilled"], bars["canceled"]["false_fills_on_unfilled"]) == (1, 1)
    good = shadow_validation.rows(a.values())
    caught, _ = shadows(*cancel_behind(), blind=True, tracker_cls=CancelsBehindAdvance)
    ok = shadow_validation.report(good, control=shadow_validation.rows(caught.values()))
    assert ok["gate"]["pass"] and ok["gate"]["control_detected"] and ok["disagreements"] == []
    assert "Gate: **PASS**" in shadow_validation.markdown(ok)
    # a control that the test does not catch fails the gate: the test could not have detected an error
    blind_spot = shadow_validation.report(good, control=good)
    assert blind_spot["gate"]["control_detected"] is False and not blind_spot["gate"]["pass"]

class Recording(QueueTracker):
    """Remembers every event it is fed."""

    def on_event(self, ev, item_ts_ns=None):
        self.__dict__.setdefault("seen", []).append(ev.order_id)
        return super().on_event(ev, item_ts_ns)


def test_default_mode_feeds_the_order_its_own_events_and_blind_mode_does_not():
    f, trades = fill_sequence()
    default, _ = shadows(f, trades, tracker_cls=Recording)
    assert "S1" in default["S1"].tracker.seen  # its own fill-labeled reduction is the "predicted" fill
    blind, _ = shadows(*fill_sequence(), blind=True, tracker_cls=Recording)
    assert "S1" not in blind["S1"].tracker.seen and {"B1", "B2"} <= set(blind["S1"].tracker.seen)


def test_blind_mode_infers_the_fills_from_prints_and_the_queue_ahead():
    got, _ = shadows(*fill_sequence(), blind=True)
    s = got["S1"]
    # at 5 the prints (1.5 + 0.4) first take B2's 1.5, then 0.4 reaches S1; the last print (0.6) at 6 is S1's
    assert s.pred_fills == [(T0 + 5 * S, s.true_fill_pos, D("0.4")), (T0 + 6 * S, s.pred_fills[1][1], D("0.6"))]
    assert (s.pred_first_fill_ts, s.pred_filled) == (s.true_first_fill_ts, s.true_filled)
    assert s.divergences == []


def test_blind_mode_ignores_prints_from_before_the_order_existed():
    f = base_feed()
    f.item(2, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1)), o("B2", "100.0", "2", "delete", ts(0.2))])
    f.item(2, "update", bids=[o("S1", "100.0", "1", "add", ts(2))])  # same µs, after the sweep: alone at the front
    f.item(3, "update", bids=[o("S1", "100.0", "1", "delete", ts(2))])  # then cancelled
    f.item(10, "update")
    got, runner = shadows(f, [(2, "sell", "100.0", "3", 1)], blind=True)
    assert outcome(got["S1"]) == "canceled" and got["S1"].pred_fills == []
    assert runner.stats["blind_prints_set_aside_orders"] == 1


def cancel_behind():
    """S1 joins behind B1 (1) and B2 (2); S2 (3) joins behind S1 and cancels; B1 then trades (a print of 1) and S1 is
    cancelled. Nothing reached S1."""
    f = base_feed()
    f.item(2, "update", bids=[o("S1", "100.0", "1", "add", ts(2))])
    f.item(3, "update", bids=[o("S2", "100.0", "3", "add", ts(3))])
    f.item(4, "update", bids=[o("S2", "100.0", "3", "delete", ts(3))])
    f.item(5, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1))])
    f.item(6, "update", bids=[o("S1", "100.0", "1", "delete", ts(2))])
    f.item(10, "update")
    return f, [(5, "sell", "100.0", "1", 1)]


def test_negative_control_tracker_is_caught_by_fills_and_by_qty_ahead():
    for blind in (False, True):
        good, _ = shadows(*cancel_behind(), blind=blind)
        assert good["S1"].pred_fills == [] and good["S1"].divergences == []
    bad, _ = shadows(*cancel_behind(), blind=True, tracker_cls=CancelsBehindAdvance)
    s = bad["S1"]
    assert outcome(s) == "canceled" and s.pred_filled == D(1)  # a false fill: B1's print credited to S1
    assert s.divergences and s.divergences[0][2:] == (D(0), D(3))  # tracker 0 ahead, truth 3


def test_blind_mode_takes_a_sweeps_next_microsecond_print():
    """S1 behind B1 (1) and B2 (2); B2 cancels at 3. A print of 1 at 4 while B1 is still ahead (nothing visible
    shrinks) is not S1's. At 5 a sweep prints B1's 1 in the item's µs and S1's 1 one µs later; no item exists at the
    next µs, so S1's print goes to the item at 5, as the matcher's window does for the truth."""
    f = base_feed()
    f.item(2, "update", bids=[o("S1", "100.0", "1", "add", ts(2))])
    f.item(3, "update", bids=[o("B2", "100.0", "2", "delete", ts(0.2))])
    f.item(4, "update", asks=[o("A1", "101.0", "2", "modify", ts(0.4))])  # an item at 4 on the other side
    f.item(5, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1)), o("S1", "100.0", "1", "delete", ts(2))])
    f.item(10, "update")
    trades = [(4, "sell", "100.0", "1", 1), (5, "sell", "100.0", "1", 2), (5.000001, "sell", "100.0", "1", 3)]
    got, _ = shadows(f, trades, blind=True)
    s = got["S1"]
    assert s.true_first_fill_ts == T0 + 5 * S and s.true_filled == D(1)
    assert s.pred_fills == [(T0 + 5 * S, s.true_fill_pos, D(1))]
    assert s.unexplained_prints == 1
