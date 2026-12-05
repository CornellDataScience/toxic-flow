"""The markout study (M10, toxicflow.study) and its figures: tables from saved data only, deterministic, with the
documented definitions (volume-weighted means, break-even, concentration, sim-vs-real selection)."""

import matplotlib.colors
import numpy as np
import pandas as pd
import pytest

from toxicflow import figures, study
from toxicflow.conventions import HORIZONS_NS, LATENCY_NS, LATENCY_SWEEP_NS, S, horizon_label

SYMS = ("BTC/USD", "ETH/USD")
T0 = 1_792_000_000 * S
H = [horizon_label(h) for h in HORIZONS_NS]


def markout_cols(rng, n, drift):
    """Adverse grows with the horizon (more negative), so net eventually turns negative."""
    half = rng.choice([0.5, 0.5, 1.5, 6.0], n)  # half the quoted spread, ticks
    cols = {"half_spread_bps": np.full(n, 0.5), "spread_captured_bps": np.full(n, 0.5), "pre_vol_bps": rng.random(n),
            "half_spread_ticks": half, "spread_captured_ticks": half - rng.choice([0.0, 0.0, 1.0], n)}
    for k, h in enumerate(H):
        a = rng.normal(drift * (k + 1) / len(H), 0.3, n)
        cols[f"adverse_bps_{h}"] = a
        cols[f"net_bps_{h}"] = 0.5 + a
        cols[f"toxic_{h}"] = (a < -0.5).astype(float)
        for v in ("micro", "dadj", "mwo"):
            cols[f"adverse_{v}_bps_{h}"] = a + 0.01
    return cols


def frame(rng, n, sym, drift, **extra):
    ts = T0 + np.sort(rng.integers(0, 4 * 3600 * S, n))
    return pd.DataFrame({"symbol": sym, "ts_ns": ts, "qty": rng.choice([0.5, 1.0, 2.0], n),
                         "side": rng.choice([1, -1], n), **markout_cols(rng, n, drift), **extra})


def synthetic(seed=0, n=600):
    rng = np.random.default_rng(seed)
    sims, makers, cancels, orders, morders = [], [], [], [], []
    for sym in SYMS:
        for lat in LATENCY_SWEEP_NS:
            for mode, rule, drift in (("queue_aware", "cross_fills", -1.5), ("queue_aware", "stop", -1.4),
                                      ("naive", "naive", -0.5)):
                ids = [f"{sym}-{lat}-{i}" for i in range(n)]
                sims.append(frame(rng, n, sym, drift, mode=mode, rule=rule, latency_ns=lat, order_id=ids,
                                  mechanism=rng.choice(["trade", "cross_arrival"], n), trade_qty=rng.random(n),
                                  cleared_level=rng.random(n) < 0.3, spread_ticks=rng.choice([1, 2], n)))
            for mode in ("queue_aware", "naive"):
                arr = T0 + np.sort(rng.integers(0, 4 * 3600 * S, n))
                filled = rng.random(n) < (0.4 if mode == "queue_aware" else 0.8)
                orders.append(pd.DataFrame({
                    "symbol": sym, "mode": mode, "latency_ns": lat, "order_id": [f"{sym}-{lat}-{i}" for i in range(n)],
                    "decision_ts_ns": arr - lat, "arrival_ts_ns": arr, "queue_ahead_qty": rng.random(n) * 5,
                    "outcome": np.where(filled, rng.choice(["filled", "partial"], n), "timeout"),
                    "filled_qty": np.where(filled, 1.0, 0.0),
                    "first_fill_ts_ns": pd.array([int(a + 5 * S) if f else None for a, f in zip(arr, filled)],
                                                 dtype="Int64")}))
        makers.append(frame(rng, n, sym, -0.2, joined_best=rng.random(n) < 0.6, present_at_start=rng.random(n) < 0.1,
                            entered_as_refill=rng.random(n) < 0.1, add_old_ts=np.zeros(n, bool),
                            event_rank=rng.integers(1, 4, n), event_makers=np.full(n, 3),
                            order_age_ns=rng.integers(0, 60 * S, n), queue_pos_entry=rng.integers(0, 10, n)))
        cancels.append(frame(rng, n // 2, sym, -0.8))
        entry = T0 + np.sort(rng.integers(0, 4 * 3600 * S, n))
        ff = rng.random(n) < 0.5
        morders.append(pd.DataFrame({
            "symbol": sym, "entry_ts_ns": entry, "joined_best": rng.random(n) < 0.7, "present_at_start": False,
            "entered_as_refill": False, "add_old_ts": False,
            "first_fill_ts_ns": pd.array([int(e + 3 * S) if f else None for e, f in zip(entry, ff)], dtype="Int64")}))
    sim = pd.concat(sims, ignore_index=True)
    est = {"value": 0.0, "low": -0.1, "high": 0.1, "n": 100, "blocks": 30, "thin": False}
    run = {"placements": n, "rejection_rate": 0.01, "headline_vs_stop": {"share_differ": 0.02},
           **{m: {"fill_slices": n, "filled_orders": n, "fill_rate": 0.5, "censoring_rate": 0.01}
              for m in ("queue_aware", "naive")}}
    bucket = {"n": 10, "with_fills": 5, "unfilled": 5, "fill_time_agreement": 1.0, "fill_time_disagreements": 0,
              "exact_item_agreement": 0.5, "fill_msg_agreement": 0.5, "fill_qty_agreement": 1.0,
              "fill_qty_disagreements": 0, "missed_fills": 0, "false_fills_on_unfilled": 0, "predicted_no_fill": 1.0}
    unfilled = {**bucket, "with_fills": 0, "fill_time_agreement": None, "fill_qty_agreement": None, "unfilled": 10}
    wrong = {**bucket, "fill_time_agreement": 0.8, "fill_time_disagreements": 1, "predicted_no_fill": 0.9}
    l2 = {"fill_prob_pred": 0.5, "fill_prob_true": 0.4, "fill_prob_error": 0.1, "false_fill_rate": 0.1,
          "missed_fill_rate": 0.0, "time_to_fill_error_ms_median": 1.0, "time_to_fill_abs_error_ms_median": 2.0}
    return {
        "pops": None, "sim": sim, "maker": pd.concat(makers, ignore_index=True),
        "cancels": pd.concat(cancels, ignore_index=True),
        "placebo": pd.DataFrame(), "orders": pd.concat(orders, ignore_index=True),
        "maker_orders": pd.concat(morders, ignore_index=True), "drops": pd.DataFrame({"population": ["sim_fills"]}),
        "checks": {"placebo": {s: {"mean_bps": {h: est for h in H}, "pass": True} for s in SYMS},
                   "sanity": {s: {"pass": True} for s in SYMS}, "shift": {s: {"pass": True} for s in SYMS}},
        "sim_summary": {"runs": {f"{s}|100ms": run for s in SYMS}},
        "makers_summary": {},
        "shadow": {"symbols": {s: {"buckets": {"filled": bucket, "canceled": unfilled},
                                   "l2_estimators": {"front": l2, "back": l2}} for s in SYMS},
                   "control": {"symbols": {s: {"buckets": {"filled": wrong, "canceled": {**unfilled, "predicted_no_fill": 0.9}}}
                                           for s in SYMS}},
                   "gate": {"pass": True, "fill_time_agreement": 1.0, "filled_orders": 10, "ahead_divergences": 0},
                   "disagreements": []},
        "coverage": {"feeds": {"l3": {s: {"pct_valid": 99.0, "valid_s": 1.0, "span_s": 1.0} for s in SYMS}}},
        "eventlog_summary": {},
    }


def loaded(seed=0):
    d = synthetic(seed)
    d["pops"] = study.populations(d.pop("sim"), d.pop("maker"), d.pop("cancels"))
    return d


@pytest.fixture(scope="module")
def tables():
    return study.compute(loaded())


def test_headline_is_the_volume_weighted_mean_of_the_headline_population(tables):
    d = synthetic()
    s = d["sim"]
    qa = s[(s["symbol"] == "BTC/USD") & (s["mode"] == "queue_aware") & (s["rule"] == "cross_fills")
           & (s["latency_ns"] == LATENCY_NS)]
    h = tables["headline"].set_index(["symbol", "population"]).loc[("BTC/USD", "queue_aware")]
    one = horizon_label(S)
    assert h["fills"] == len(qa)
    assert h[f"adverse_{one}"] == pytest.approx(np.average(qa[f"adverse_bps_{one}"], weights=qa["qty"]))
    assert h[f"adverse_{one}_low"] < h[f"adverse_{one}"] < h[f"adverse_{one}_high"]
    assert not h["thin"]


def test_breakeven_is_the_first_horizon_with_negative_net():
    net = pd.DataFrame({"horizon": ["1s", "100ms", "10s"], "horizon_ns": [S, S // 10, 10 * S],
                        "value": [-0.1, 0.2, -0.5]})
    assert study.breakeven(net) == "1s"
    assert study.breakeven(net.assign(value=[0.1, 0.2, 0.3])) is None
    # a population whose mean spread captured - fee is <= 0 loses at the fill: no break-even horizon to draw
    assert study.breakeven(net, net_at_fill=-0.2) == study.NO_BREAKEVEN
    assert study.breakeven(net, net_at_fill=0.0) == study.NO_BREAKEVEN
    assert study.breakeven(net, net_at_fill=0.3) == "1s"


def test_breakeven_line_is_fee_minus_the_pnl_split_spread_captured_in_the_curve_weighting(tables):
    be = tables["breakeven"].set_index(["symbol", "population", "weighting"])
    ps = tables["pnl_split"]
    for sym in SYMS:
        for pop, w in study.FIGURE_WEIGHTING.items():
            r = be.loc[(sym, pop, w)]
            sc = ps[(ps["symbol"] == sym) & (ps["population"] == pop) & (ps["weighting"] == w)
                    & (ps["part"] == "spread_captured")]["value"]
            assert len(sc) and (sc == sc.iloc[0]).all()
            assert r["spread_captured"] == pytest.approx(sc.iloc[0])
            assert r["adverse_at_net_zero"] == pytest.approx(r["fee"] - r["spread_captured"])
    assert study.FIGURE_WEIGHTING["maker"] == "per_fill"
    assert ("BTC/USD", "maker", "volume") in be.index  # the headline table keeps volume weighting


def test_no_breakeven_line_when_spread_captured_is_not_positive():
    d = synthetic()
    s = d["sim"]
    s.loc[s["mode"] == "queue_aware", "spread_captured_bps"] = -0.1
    tabs = study.compute({**d, "pops": study.populations(d.pop("sim"), d.pop("maker"), d.pop("cancels"))})
    be = tabs["breakeven"].set_index(["symbol", "population", "weighting"]).loc[("BTC/USD", "queue_aware", "volume")]
    assert be["breakeven"] == study.NO_BREAKEVEN and np.isnan(be["adverse_at_net_zero"])
    h = tabs["headline"].set_index(["symbol", "population"]).loc[("BTC/USD", "queue_aware")]
    assert h["breakeven"] == study.NO_BREAKEVEN
    qa = matplotlib.colors.to_rgba(figures.POP_COLOR["queue_aware"])

    def guides(t):
        ax = figures.fig_headline(t)[0].axes[0]
        return ax, [ln.get_linestyle() for ln in ax.get_lines()
                    if ln.get_linestyle() in ("-.", ":") and matplotlib.colors.to_rgba(ln.get_color()) == qa]

    ax, lines = guides(tabs)
    assert lines == []
    assert any(study.NO_BREAKEVEN in tx.get_text() for tx in ax.get_legend().get_texts())
    assert sorted(guides(study.compute(loaded()))[1]) == ["-.", ":"]  # positive spread captured: line and vertical


def test_book_position_against_the_recorded_best():
    # bid at 100 with best bid 100 / ask 101 (at); bid 101 inside a 100/103 book (inside); ask 102 behind ask 101
    df = pd.DataFrame({"half_spread_ticks": [0.5, 1.5, 0.5], "spread_captured_ticks": [0.5, 0.5, 1.5]})
    assert list(study.book_position(df)) == ["at", "inside", "behind"]


def test_spread_at_fill_tables_and_one_n_everywhere(tables):
    su = tables["spread_at_fill_summary"].set_index(["symbol", "population"])
    sa = tables["spread_at_fill"]
    for (sym, pop), r in su.iterrows():
        assert r["fills"] == figures.n_fills(tables, sym, pop)
        g = sa[(sa["symbol"] == sym) & (sa["population"] == pop)]
        assert g["fills"].sum() == r["fills"] and g["share"].sum() == pytest.approx(1)
        assert r["share_inside_best"] + r["share_at_best"] + r["share_behind_best"] == pytest.approx(1)
        assert r["inside_per_fill"] == pytest.approx(r["share_inside_best"])
    fig, cap = figures.fig_headline(tables)
    cap = cap + " " + figures.n_line(tables, study.MAIN)
    for ax, sym in zip(fig.axes, SYMS):
        for tx, pop in zip(ax.get_legend().get_texts(), study.MAIN):
            n = figures.n_fills(tables, sym, pop)
            assert f"N={n:,}" in tx.get_text() and f"{sym} {figures.POP_LABEL[pop]} {n:,}" in cap


def test_same_tables_twice_and_every_population_present(tables):
    again = study.compute(loaded())
    assert set(again) == set(tables)
    for k in tables:
        pd.testing.assert_frame_equal(again[k], tables[k])
    pops = set(tables["curves"]["population"])
    assert {"queue_aware", "naive", "maker", "stop", "cancels", "maker_joined_best"} <= pops
    assert {f"queue_aware_{x // 1_000_000}ms" for x in LATENCY_SWEEP_NS} <= pops
    assert set(tables["curves"]["variant"]) == {"adverse", "net", "microprice", "drift_adjusted", "mid_with_order"}
    assert set(tables["curves"].query("population == 'maker'")["weighting"]) == {"volume", "per_fill", "per_event"}


def test_sim_runs_table_order_does_not_follow_the_summary_key_order():
    d = loaded()
    run = next(iter(d["sim_summary"]["runs"].values()))
    keys = [f"{s}|{lat}ms" for s in SYMS for lat in (0, 50, 100, 250)]
    tabs = []
    for order in (keys, sorted(keys), keys[::-1]):
        d["sim_summary"] = {"runs": {k: run for k in order}}
        tabs.append(study.compute(d)["sim_runs"])
    assert list(tabs[0]["run"]) == keys
    for t in tabs[1:]:
        pd.testing.assert_frame_equal(t, tabs[0])


def test_concentration_and_conditional_tables(tables):
    c = tables["concentration"]
    assert ((0 < c["share_of_fills_for_50pct"]) & (c["share_of_fills_for_50pct"] <= c["share_of_fills_for_80pct"])
            & (c["share_of_fills_for_80pct"] <= 1)).all()
    lz = tables["lorenz"]
    assert lz.groupby(["symbol", "population"])["cost_share"].apply(lambda x: x.is_monotonic_increasing).all()
    assert set(tables["conditional_sim"]["split"]) == {"mechanism", "cleared_level", "trade_size", "fill_type", "queue_ahead",
                                                       "time_to_fill", "spread_at_fill", "pre_volatility", "side"}
    assert set(tables["conditional_maker"]["split"]) == {"order_age", "queue_position", "event_rank", "entry_level"}
    sv = tables["sim_vs_real"].set_index(["symbol", "who"])
    assert sv.loc[("BTC/USD", "real_joined_best"), "median_time_to_fill_s"] == pytest.approx(3.0)


def test_every_figure_draws(tables, tmp_path):
    caps = figures.draw_all(tables, tmp_path)
    assert len(caps) == 13 and all((tmp_path / f"{k}.png").stat().st_size > 10_000 for k in caps)
    assert all("N (fills" in c or "orders" in c for c in caps.values())
    assert all("weighted" in c or "Shadow" in c or "fill rates" in c for c in caps.values())
