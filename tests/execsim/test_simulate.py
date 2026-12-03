"""The simulator stage (M7, toxicflow.simulate): queue-aware and naive fills on identical placements, invariants,
outcomes, determinism, and the distribution checks."""

from decimal import Decimal

import numpy as np
import pandas as pd
import pytest
from execsim_helpers import order
from test_execsim_replay import SYM, Tape, at, req
from test_execsim_trades import Public

from toxicflow import simulate as sim
from toxicflow.execsim.config import SimConfig
from toxicflow.execsim.models import Side
from toxicflow.execsim.schedule import PlacementSchedule
from toxicflow.execsim.trades import TradeIndex
from toxicflow.validity import Validity

D = Decimal
MS = 1_000_000


def run(tmp_path, tape, pub, schedule, latency_ms=0):
    l3, pf = tape.write(tmp_path / "l3"), pub.write(tmp_path / "pub")
    cfg = SimConfig(symbols=(SYM,), order_qty={SYM: "0.5"}, horizon_ns=1_000 * MS, latency_ns=latency_ms * MS)
    validity = Validity.from_files(l3, pf, symbols=[SYM])
    return sim.simulate(cfg, schedule, l3, TradeIndex.from_files(pf, [SYM]), validity)


def queue_tape():
    """bids B1 1.0, B2 2.0 at 100.0 (ask A1 3.0 at 100.2). We join at 100.0 at 5 ms; B3 joins behind us at
    20 ms; B1 and B2 trade away at 30 and 40 ms; at 60 ms a sell trades B3 (behind us): that volume reaches us."""
    tape, pub = Tape(), Public()
    tape.snapshot(0)
    tape.update(20, bids=[order("B3", "100.0", "0.5", "add")])
    tape.update(30, bids=[order("B1", "100.0", "1.0", "delete")])
    pub.trade(at(30), "sell", "100.0", "1.0")
    tape.update(40, bids=[order("B2", "100.0", "2.0", "delete")])
    pub.trade(at(40), "sell", "100.0", "2.0")
    tape.update(60, bids=[order("B3", "100.0", "0.5", "delete")])
    pub.trade(at(60), "sell", "100.0", "0.5")
    tape.update(1_500)
    return tape, pub


def test_queue_aware_and_naive_on_the_same_orders(tmp_path):
    tape, pub = queue_tape()
    res = run(tmp_path, tape, pub, [req(5, Side.BUY), req(5, Side.SELL)])
    o = res.orders.set_index(["request_id", "mode"])
    buy, sell = "buy@5", "sell@5"
    qa, nv = o.loc[(buy, "queue_aware")], o.loc[(buy, "naive")]
    assert qa["queue_ahead_qty"] == 3.0 and qa["queue_ahead_orders"] == 2
    assert (qa["outcome"], qa["filled_qty"], qa["first_fill_ts_ns"]) == ("filled", 0.5, at(60))
    assert qa["stop_filled_qty"] == 0.5
    assert (nv["outcome"], nv["filled_qty"], nv["first_fill_ts_ns"]) == ("filled", 0.5, at(30))  # D11: first print
    assert o.loc[(sell, "queue_aware"), "outcome"] == "timeout" and o.loc[(sell, "naive"), "outcome"] == "timeout"
    s = res.slices
    q = s[(s["mode"] == "queue_aware") & (s["rule"] == "cross_fills")].iloc[0]
    assert (q["ts_ns"], q["qty"], q["evidence"], q["trade_qty"]) == (at(60), 0.5, "TRADE_CONFIRMED", 0.5)
    assert q["msg_pos"] is not pd.NA and q["mechanism"] == "level"
    n = s[s["mode"] == "naive"].iloc[0]
    assert (n["ts_ns"], n["trade_qty"], n["rule"]) == (at(30), 1.0, "naive")
    assert set(s["rule"]) == {"cross_fills", "stop", "naive"}
    assert res.summary["invariant_checks"]["ahead"] > 0 and res.summary["invariant_checks"]["orders"] == 2


def test_post_only_rejection_at_arrival(tmp_path):
    """Decided at 5 ms, arrives at 55 ms (50 ms latency); by then an ask rests at our bid price."""
    tape, pub = Tape(), Public()
    tape.snapshot(0)
    tape.update(20, bids=[order("B9", "99.9", "1.0", "add"), order("B1", "100.0", "1.0", "delete"),
                          order("B2", "100.0", "2.0", "delete")])
    tape.update(30, asks=[order("A2", "100.0", "0.5", "add")])
    tape.update(1_500)
    res = run(tmp_path, tape, pub, [req(5, Side.BUY)], latency_ms=50)
    assert set(res.orders["outcome"]) == {"rejected"} and set(res.orders["skip_reason"]) == {"CROSSED_AT_INSERT"}
    assert res.orders["arrival_ts_ns"].iloc[0] == at(55)


def test_same_inputs_same_tables(tmp_path):
    tape, pub = queue_tape()
    a = run(tmp_path / "a", tape, pub, [req(5, Side.BUY), req(7, Side.SELL)])
    b = run(tmp_path / "b", tape, pub, [req(5, Side.BUY), req(7, Side.SELL)])
    pd.testing.assert_frame_equal(a.orders, b.orders)
    pd.testing.assert_frame_equal(a.slices, b.slices)


def test_poisson_schedule_is_seeded_and_independent_per_stream():
    s1 = PlacementSchedule.poisson(["A", "B"], 0, 4 * 3600 * 10**9, 2 * 10**9, seed=3)
    s2 = PlacementSchedule.poisson(["A", "B"], 0, 4 * 3600 * 10**9, 2 * 10**9, seed=3)
    assert [(r.request_id, r.ts_ns) for r in s1] == [(r.request_id, r.ts_ns) for r in s2]
    only_a = PlacementSchedule.poisson(["A"], 0, 4 * 3600 * 10**9, 2 * 10**9, seed=3)
    assert [r.ts_ns for r in s1 if r.symbol == "A"] == [r.ts_ns for r in only_a]  # adding B leaves A alone
    buys = np.array([r.ts_ns for r in s1 if r.symbol == "A" and r.side is Side.BUY])
    assert np.diff(buys).mean() == pytest.approx(2e9, rel=0.05) and (np.diff(buys) > 0).all()  # 7,200 draws
    assert [r.ts_ns for r in s1] == sorted(r.ts_ns for r in s1)


def test_distribution_checks_flag_a_rise_and_a_naive_shortfall():
    rng = np.random.default_rng(0)
    n = 5_000
    ahead = rng.exponential(1.0, n)
    p = np.exp(-ahead)  # fill probability falls with queue ahead
    filled = rng.random(n) < p
    base = pd.DataFrame({"symbol": "X", "latency_ns": 100 * MS, "queue_ahead_qty": ahead, "end_reason": "HORIZON",
                         "outcome": np.where(filled, "filled", "timeout")})
    orders = pd.concat([base.assign(mode="queue_aware", filled_qty=filled * 1.0),
                        base.assign(mode="naive", filled_qty=1.0)])
    c = sim.distribution_checks(orders)["X|100ms"]
    assert c["monotone_ok"] and c["naive_ge_queue_aware"] and c["bucket_fill_rates"][0] > c["bucket_fill_rates"][-1]
    bad = pd.concat([base.assign(mode="queue_aware", filled_qty=(~filled) * 1.0),
                     base.assign(mode="naive", filled_qty=0.0)])
    c = sim.distribution_checks(bad)["X|100ms"]
    assert not c["monotone_ok"] and not c["naive_ge_queue_aware"]


def test_naive_fill_side_price_and_window_bounds():
    """D11 (ported from the removed markout_curve naive tests): the first print on our book side at or through our
    price, in [arrival, end); prints above our bid, or buys (which hit asks), do not reach a resting bid."""
    from types import SimpleNamespace

    from toxicflow.execsim.trades import Trade

    def tr(ts, taker, px):
        return Trade(symbol=SYM, ts_ns=ts, price=D(px), qty=D("1"), taker_side=Side.BUY if taker == "buy" else Side.SELL,
                     trade_id=ts, ord_type=None, ref=(ts, 0))

    def naive(side, px, trades, start=100, end=200):
        o = SimpleNamespace(side=side, book_side=side.book_side, price=D(px), inserted_ts=start, end_ts=end)
        return sim._naive_fill(o, trades, [t.ts_ns for t in trades])

    bid = [tr(110, "sell", "100.5"), tr(120, "buy", "99"), tr(130, "sell", "100")]
    assert naive(Side.BUY, "100", bid).ts_ns == 130
    assert naive(Side.BUY, "100", [tr(130, "sell", "99.5")]).ts_ns == 130  # traded through our price
    asks = [tr(100, "buy", "101"), tr(200, "buy", "101")]
    assert naive(Side.SELL, "101", asks).ts_ns == 100             # arrival is inclusive
    assert naive(Side.SELL, "101", asks[1:]) is None              # end is exclusive
    assert naive(Side.SELL, "101", [tr(150, "buy", "100.5")]) is None  # below our ask
