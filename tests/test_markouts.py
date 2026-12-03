"""Markouts from BookQuery (M8): sign, reference prices, horizons, drops, placebo and drift adjustment."""

import numpy as np
import pandas as pd
import pytest

from toxicflow.bookquery import BookQuery
from toxicflow.kraken.book import PairInfo
from toxicflow.markouts import add_markouts, drift_adjust, drop_counts, placebo

PAIR = PairInfo("TEST/USD", price_precision=1, qty_precision=0)
MS = 1_000_000
S = 1_000_000_000


def rising_book():
    """Bid 100.0 x 3 / ask 100.2 x 1 at 0; at 1 s the whole book moves up 1.0; at 2 s up another 1.0.
    One valid interval [0, 10 s]."""
    rows = [(0, "B", "bid", "100.0", 3, "snapshot"), (0, "A", "ask", "100.2", 1, "snapshot")]
    for k, (b, a) in enumerate((("101.0", "101.2"), ("102.0", "102.2")), start=1):
        t = k * S
        rows += [(t, f"B{k}", "bid", b, 3, "add"), (t, f"A{k}", "ask", a, 1, "add"),
                 (t, "B" if k == 1 else "B1", "bid", "0", 0, "delete"), (t, "A" if k == 1 else "A1", "ask", "0", 0, "delete")]
    fixed = []
    for ts, oid, side, px, q, ev in rows:  # deletes carry the order's own price
        if ev == "delete":
            px = {"B": "100.0", "A": "100.2", "B1": "101.0", "A1": "101.2"}[oid]
        fixed.append((ts, oid, side, px, q if ev != "delete" else 0, ev))
    ev = pd.DataFrame(fixed, columns=["ts", "order_id", "side", "price", "qty", "event"])
    ev["seq"] = np.arange(len(ev))
    ev["msg_id"] = [0, 0, 1, 1, 1, 1, 2, 2, 2, 2]
    iv = pd.DataFrame({"start": [0], "end": [10 * S]})
    return BookQuery.load(ev, valid_intervals=iv, pair=PAIR)


class Books(dict):
    pass


def fills(rows):
    return pd.DataFrame(rows, columns=["symbol", "side", "ts_ns", "price", "msg_pos"]).astype({"msg_pos": "Int64"})


HORIZONS = [500 * MS, 1500 * MS, 2500 * MS, 9 * S]


def test_sign_bid_and_ask_on_a_rising_mid():
    """D6: positive = favorable. After a bid fill the mid rises (favorable), after an ask fill it hurts."""
    books = Books({"TEST/USD": rising_book()})
    f = fills([("TEST/USD", 1, 100 * MS, 100.0, pd.NA), ("TEST/USD", -1, 100 * MS, 100.2, pd.NA)])
    m = add_markouts(f, books, HORIZONS)
    assert m["mid0"].tolist() == pytest.approx([100.1, 100.1])
    assert m["spread_captured_ticks"].tolist() == pytest.approx([1.0, 1.0])  # half of a 2-tick spread each
    assert m["half_spread_ticks"].tolist() == pytest.approx([1.0, 1.0])
    assert np.isnan(m.loc[0, "adverse_bps_500ms"]) is np.False_ and m.loc[0, "adverse_ticks_500ms"] == 0
    assert m["adverse_ticks_1.5s"].tolist() == pytest.approx([10.0, -10.0])
    assert m["adverse_ticks_2.5s"].tolist() == pytest.approx([20.0, -20.0])
    assert m.loc[0, "adverse_bps_1.5s"] == pytest.approx(1.0 / 100.1 * 1e4)
    assert m["net_ticks_2.5s"].tolist() == pytest.approx([21.0, -19.0])
    assert m["toxic_2.5s"].tolist() == [0.0, 1.0]  # the ask fill lost more than its half-spread


def test_mid0_is_the_state_before_the_fills_message():
    """D5: a fill in message 1 (the jump at 1 s) is marked from the mid before that message, not after it."""
    books = Books({"TEST/USD": rising_book()})
    m = add_markouts(fills([("TEST/USD", 1, S, 100.0, 1)]), books, HORIZONS)
    assert m.loc[0, "mid0"] == pytest.approx(100.1)
    assert m.loc[0, "adverse_ticks_500ms"] == pytest.approx(10.0)


def test_horizon_past_the_interval_is_dropped_and_counted():
    books = Books({"TEST/USD": rising_book()})
    m = add_markouts(fills([("TEST/USD", 1, 2 * S, 101.0, pd.NA)]), books, HORIZONS)
    assert np.isnan(m.loc[0, "adverse_bps_9s"])  # 2 s + 9 s is past the interval's end at 10 s
    d = drop_counts(m, HORIZONS)
    assert d.loc[0, "fills"] == 1 and d.loc[0, "9s"] == 1 and d.loc[0, "500ms"] == 0


def test_mid_with_order_and_microprice_variants():
    books = Books({"TEST/USD": rising_book()})
    # an ask at 100.1 (inside the spread): with our order the ask touch is 100.1
    m = add_markouts(fills([("TEST/USD", -1, 100 * MS, 100.1, pd.NA)]), books, HORIZONS)
    assert m.loc[0, "mid0_with_order"] == pytest.approx(100.05)
    assert m.loc[0, "micro0"] == pytest.approx((100.0 * 1 + 100.2 * 3) / 4)
    assert m.loc[0, "adverse_mwo_bps_1.5s"] == pytest.approx(-(101.1 - 100.05) / 100.05 * 1e4)


def test_placebo_and_drift_adjustment():
    books = Books({"TEST/USD": rising_book()})
    times = pd.DataFrame({"symbol": "TEST/USD", "side": [1, 1, -1], "ts_ns": [100 * MS, 300 * MS, 100 * MS]})
    p = placebo(times, books, HORIZONS)
    assert p["adverse_bps_1.5s"].tolist() == pytest.approx([1 / 100.1 * 1e4] * 2 + [-1 / 100.1 * 1e4])
    m = drift_adjust(add_markouts(fills([("TEST/USD", 1, 100 * MS, 100.0, pd.NA)]), books, HORIZONS), p, HORIZONS)
    assert m.loc[0, "adverse_dadj_bps_1.5s"] == pytest.approx(0.0)  # a fill that only rode the drift


def test_pre_fill_volatility_uses_only_mids_before_the_fill():
    from toxicflow.markouts import pre_fill_volatility
    books = Books({"TEST/USD": rising_book()})
    f = fills([("TEST/USD", 1, 2500 * MS, 102.0, pd.NA), ("TEST/USD", 1, 1500 * MS, 101.0, pd.NA)])
    v = pre_fill_volatility(f, books, window_ns=2 * S, step_ns=S)
    r = np.array([1 / 100.1, 1 / 101.1]) * 1e4  # mids before 0.5, 1.5, 2.5 s: 100.1, 101.1, 102.1
    assert v[0] == pytest.approx(np.std(r))
    assert np.isnan(v[1])  # its window starts before the interval: too few mids
