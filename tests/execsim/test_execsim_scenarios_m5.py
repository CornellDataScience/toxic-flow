"""M5 scenarios the review found untested (§3.4): depth re-entries next to our level, a print at our price with no
visible resting level, and a crossing arrival while we are alone at our price under the D10 rules."""

from decimal import Decimal

from execsim_helpers import order
from test_execsim_queue_tracker import BUY, Market, assert_consistent
from test_execsim_replay import Tape, at, req
from test_execsim_trades import Public, labels
from test_execsim_trades import run as run_with_trades

from toxicflow.execsim.execution import FillStatus, settle
from toxicflow.execsim.models import Evidence, Mechanism
from toxicflow.execsim.strategies import ImproveQuoteStrategy

D = Decimal
UNFILLED, PARTIAL, FILLED = FillStatus.UNFILLED, FillStatus.PARTIAL, FillStatus.FILLED
OLD = "2026-10-18T01:00:00.000000000Z"  # a re-entered order keeps its original timestamp


def test_reentry_adds_next_to_our_level_join_neither_ahead_nor_behind():
    """Depth 3; we rest at 99.9 (the deepest level but one). The touch empties, a level at 99.7 scrolls back into
    the depth (Kraken re-sends its orders as adds with their old timestamps), and one re-entered order lands at
    our price: none of it is ahead of us, nothing is a fill, and the tracker still matches the book."""
    m = Market(bids=[order("B1", "100.0", "1.0"), order("C1", "99.9", "2.0"), order("D1", "99.8", "1.0")],
               asks=[order("A1", "100.2", "3.0")], depth=3)
    t = m.track(BUY, "99.9")
    assert (t.ahead_qty, t.ahead_orders) == (D("2.0"), 1)
    reentry = {**order("R1", "99.7", "4.0", "add"), "timestamp": OLD}
    assert m.feed(t, bids=[order("B1", "100.0", "1.0", "delete"), reentry]) == []
    assert [p for p, *_ in m.book.levels("bids")] == [D("99.9"), D("99.8"), D("99.7")]
    assert (t.ahead_qty, t.ahead_orders) == (D("2.0"), 1) and "R1" not in t.ahead_ids
    same_level = {**order("R2", "99.9", "0.5", "add"), "timestamp": OLD}
    assert m.feed(t, bids=[same_level]) == []
    assert "R2" not in t.ahead_ids and t.ahead_qty == D("2.0")  # an add is never ahead of a live order
    assert_consistent(m, t)


def test_print_at_our_price_with_no_visible_level_is_not_a_queue_aware_fill(tmp_path):
    """We are alone at 100.1 (improve_quote). A sell prints at 100.1 with no L3 reduction there: hidden liquidity.
    Queue-aware fills need an L3 reduction that reaches us, so there is no candidate; the print stays unattributed
    (the event log flags it hidden_liquidity). DECISIONS.md D33 records this conservative choice; the naive model
    (D11) does fill on such a print."""
    tape = Tape()
    tape.snapshot(0)
    tape.update(30)  # nothing happens in L3
    tape.update(1_500)
    pub = Public()
    pub.trade(at(30), "sell", "100.1", "0.3")
    result, att, _ = run_with_trades(tmp_path, tape, pub, schedule=[req(5)], strategies=[ImproveQuoteStrategy()])
    (o,) = result.orders
    assert o.price == D("100.1") and o.queue_ahead_qty0 == 0
    assert o.fills == [] and o.cross is None
    for rule in ("stop", "cross_fills"):
        assert settle(o, "optimistic", with_trades=True, cross_rule=rule).filled_qty == 0
    assert sum(att.trade_used.values()) == 0  # the print explains no reduction


def crossing_tape(qty):
    tape = Tape()
    tape.snapshot(0)  # bids 100.0 | asks 100.2
    tape.update(20, asks=[order("A9", "100.1", qty, "add")])  # an ask arrives on our 100.1 bid and rests
    tape.update(40, asks=[order("A9", "100.1", qty, "delete")])
    tape.update(1_500)
    return tape


def test_alone_at_the_level_then_a_crossing_arrival_under_both_rules(tmp_path):
    for qty, headline in (("0.2", (D("0.2"), PARTIAL, True)), ("0.9", (D("0.5"), FILLED, False))):
        result, _, _ = run_with_trades(tmp_path / qty, crossing_tape(qty), Public(), schedule=[req(5)],
                                       strategies=[ImproveQuoteStrategy()])
        (o,) = result.orders
        assert o.queue_ahead_qty0 == 0 and o.cross.ts_ns == at(20) and o.cross.ahead_qty == 0
        assert [(c.mechanism, c.qty) for c in o.fills] == [(Mechanism.CROSS_ARRIVAL, D(qty))]
        for policy in ("conservative", "balanced", "optimistic"):
            for with_trades in (False, True):
                head = settle(o, policy, with_trades=with_trades, cross_rule="cross_fills")
                assert (head.filled_qty, head.status, head.resolved_by_cross) == headline
                assert head.first_fill_ts == at(20)
                assert [p.evidence for sf in head.fills for p in sf.by_evidence] == [Evidence.L3_CROSS_ARRIVAL]
                stop = settle(o, policy, with_trades=with_trades)  # the default: the conservative bound
                assert (stop.filled_qty, stop.status, stop.resolved_by_cross) == (D(0), UNFILLED, True)


def test_print_explained_by_a_visible_reduction_is_attributed(tmp_path):
    """Contrast for the hidden-liquidity case: the same print with a visible reduction at the touch is attributed."""
    tape = Tape()
    tape.snapshot(0)
    tape.update(30, bids=[order("B1", "100.0", "0.7", "modify")])
    tape.update(1_500)
    pub = Public()
    pub.trade(at(30), "sell", "100.0", "0.3")
    _, att, _ = run_with_trades(tmp_path, tape, pub)
    assert labels(att, "B1") == [[(Evidence.TRADE_CONFIRMED, D("0.3"), (1000,))]]
