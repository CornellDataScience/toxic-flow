"""Real maker population (M9, toxicflow.makers): lifetimes, outcomes, fills, cancels, aggressive events."""

from test_eventlog import SYM, T0, base_feed, meta, o, public, ts

from toxicflow.execsim.reader import records_from
from toxicflow.execsim.trades import TradeIndex
from toxicflow.kraken.eventlog import build
from toxicflow.makers import build as build_makers
from toxicflow.makers import interval_of_msg, reconcile
from toxicflow.validity import Validity

S = 1_000_000_000


def population(feed, trades):
    l3 = list(records_from(feed.records))
    pub = [(T0 - 3 * S, "meta", meta(stream="public"))] + [(r, "msg", m) for r, m in public(trades)]
    validity = Validity.build(l3_records=l3, public_records=records_from(pub))
    log = build(l3, TradeIndex.from_records(records_from(pub), [SYM]), validity)
    ev = log["events"].to_pandas()
    ev = ev[ev["valid"]]
    tr = log["trades"].to_pandas()
    return build_makers(ev, tr, interval_of_msg(validity, SYM), 1, 8), tr


def scenario():
    """Snapshot: B1 1 @100.0, B2 2 @100.0, B3 5 @99.0 | A1 3 @101.0.
    2 s: N1 joins 100.0 (behind B1, B2). 3 s: a sell sweeps B1 (1) and B2 (2), one print each, same µs.
    4 s: N1 partly filled (0.5). 5 s: N1 cancelled. 6 s: B3 cancelled (the touch by then), B4 joins 99.5.
    6.5 s: N2 joins 99.5 (the new best) and is cancelled at 7 s. B4 and A1 rest to the end."""
    f = base_feed()
    f.item(2, "update", bids=[o("N1", "100.0", "1", "add", ts(2))])
    f.item(3, "update", bids=[o("B1", "100.0", "1", "delete", ts(0.1))])
    f.item(3, "update", bids=[o("B2", "100.0", "2", "delete", ts(0.2))])
    f.item(4, "update", bids=[o("N1", "100.0", "0.5", "modify", ts(2))])
    f.item(5, "update", bids=[o("N1", "100.0", "0.5", "delete", ts(2))])
    f.item(6, "update", bids=[o("B3", "99.0", "5", "delete", ts(0.3)), o("B4", "99.5", "1", "add", ts(6))])
    f.item(6.5, "update", bids=[o("N2", "99.5", "1", "add", ts(6.5))])
    f.item(7, "update", bids=[o("N2", "99.5", "1", "delete", ts(6.5))])
    f.item(9, "update")
    trades = [(3, "sell", "100.0", "1", 1), (3, "sell", "100.0", "2", 2), (4, "sell", "100.0", "0.5", 3)]
    return f, trades


def test_lifetimes_and_outcomes():
    pop, _ = population(*scenario())
    o_ = pop["orders"].set_index("order_id")
    assert o_.loc["B1", "outcome"] == "filled" and o_.loc["B1", "present_at_start"]
    assert o_.loc["B2", "outcome"] == "filled"
    assert o_.loc["N1", "outcome"] == "partial_canceled" and o_.loc["N1", "filled_qty"] == 0.5
    assert o_.loc["N1", "qty_ahead"] == 3 and o_.loc["N1", "joined_best"] and not o_.loc["N1", "present_at_start"]
    assert o_.loc["N1", "lifetime_ns"] == 3 * S and o_.loc["N1", "first_fill_ts_ns"] == T0 + 4 * S
    assert o_["first_fill_ts_ns"].isna().sum() == 4  # B3, A1, B4, N2
    assert o_.loc["B3", "outcome"] == "canceled" and o_.loc["A1", "outcome"] == "resting"
    assert o_.loc["N2", "outcome"] == "canceled" and o_.loc["N2", "joined_best"]


def test_fills_events_and_cancels():
    pop, tr = population(*scenario())
    f = pop["fills"].set_index("order_id")
    assert list(f.index) == ["B1", "B2", "N1"]
    assert f.loc["B1", "event_id"] == f.loc["B2", "event_id"] != f.loc["N1", "event_id"]
    assert (f.loc["B1", "event_rank"], f.loc["B2", "event_rank"], f.loc["B2", "event_makers"]) == (1, 2, 2)
    assert f.loc["B1", "event_qty"] == 3 and f.loc["B1", "event_levels"] == 1
    assert f["completed"].tolist() == [True, True, False]
    assert f.loc["N1", "order_age_ns"] == 2 * S and f["order_age_ns"].isna().tolist() == [True, True, False]
    assert f.loc["N1", "qty"] == 0.5 and f.loc["N1", "side"] == 1
    c = pop["cancels"]
    # every delete labeled cancel while at the touch: N1's remainder (5 s), B3 (the best bid once 100.0 emptied), N2
    assert c["order_id"].tolist() == ["N1", "B3", "N2"] and c["qty"].tolist() == [0.5, 5, 1]
    rec = reconcile(pop["fills"], tr)
    assert rec["maker_fill_qty"] == rec["expected"] == 3.5 and rec["hidden_qty"] == 0
