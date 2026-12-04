"""Toxicity features and model (D41): hand-checked features, the leakage-perturbation test, folds, and a
planted-signal check that the model beats the baseline."""

import numpy as np
import pandas as pd
import pytest

from toxicflow.bookquery import BookQuery
from toxicflow.conventions import MS, S
from toxicflow.features import BASELINE_FEATURES, FEATURES, POST_FILL_COLUMNS, build_features, touch_cancel_times
from toxicflow.kraken.book import PairInfo

pytest.importorskip("sklearn")

from toxicflow.toxicity import LABEL, NET, evaluate, report_md, walk_forward_folds  # noqa: E402

PAIR = PairInfo("TEST/USD", price_precision=1, qty_precision=0)
T0 = 1_000 * S
FILL_TS = T0 + 10 * S  # feature time = T0 + 9.9 s at 100 ms latency


def _events(rows):
    df = pd.DataFrame(rows, columns=["ts", "order_id", "side", "price", "qty", "event"])
    df["seq"] = np.arange(len(df))
    return df


BASE_EVENTS = [
    (T0, "A", "bid", "100.0", 5, "snapshot"),
    (T0, "C", "bid", "99.9", 2, "snapshot"),
    (T0, "X", "ask", "100.1", 4, "snapshot"),
    (T0, "Y", "ask", "100.2", 3, "snapshot"),
    (T0 + 9500 * MS, "X", "ask", "100.1", 4, "delete"),  # ask moves up to 100.2 before the feature time
]
BASE_TRADES = [  # taker side: -1 sell, +1 buy
    (T0 + 5 * S, "100.0", 2, -1),
    (T0 + 8 * S, "100.0", 1, -1),
    (T0 + 9 * S, "100.1", 1, 1),
]


def _bq(events, trades):
    tr = pd.DataFrame(trades, columns=["ts", "price", "qty", "side"])
    valid = pd.DataFrame({"start": [T0], "end": [T0 + 100 * S]})  # the same valid interval in both books
    return BookQuery.load(_events(events), tr, valid, pair=PAIR)


def _fills():
    return pd.DataFrame({"symbol": ["TEST/USD"], "side": [1], "ts_ns": [FILL_TS], "order_id": ["o1"],
                         "price": [100.0], "qty": [1.0]})


ORDERS = pd.DataFrame({"order_id": ["o1"], "arrival_ts_ns": [T0 + 2 * S], "queue_ahead_qty": [5.0],
                       "touch_qty": [5.0]})


def test_features_match_hand_computation():
    books = {"TEST/USD": _bq(BASE_EVENTS, BASE_TRADES)}
    f = build_features(_fills(), books, ORDERS).iloc[0]
    assert f["t_feat_ns"] == FILL_TS - 100 * MS
    assert f["spread_ticks"] == 2                                   # 100.0 / 100.2 after X left
    assert f["touch_imb_against"] == pytest.approx((3 - 5) / 8)     # bid: (ask - bid) / total
    assert f["depth_imb_against_5"] == pytest.approx((3 - 7) / 10)  # top levels: bids 5 + 2, asks 3
    assert f["trade_flow_against_5s"] == pytest.approx((3 - 1) / 4)  # sells hit our bid: 3 against, 1 for
    assert f["trade_count_5s"] == pytest.approx(np.log1p(3))
    mid_then, mid_now = (100.0 + 100.1) / 2, (100.0 + 100.2) / 2
    assert f["mid_ret_against_1s_bps"] == pytest.approx(-(mid_now - mid_then) / mid_then * 1e4)  # up: good for a bid
    assert f["queue_ahead_frac"] == 1.0
    assert f["resting_s"] == pytest.approx(7.9)
    assert f["side"] == 1 and f["is_eth"] == 0
    assert np.isnan(f["touch_cancel_ratio_5s"])  # no event-log labels passed


def test_features_ignore_everything_after_the_feature_time():
    """Leakage perturbation: rewrite the book and the tape after t_feat; no feature may move."""
    before = build_features(_fills(), {"TEST/USD": _bq(BASE_EVENTS, BASE_TRADES)}, ORDERS)
    t_feat = FILL_TS - 100 * MS
    later_events = BASE_EVENTS + [
        (t_feat, "A", "bid", "100.0", 5, "delete"),            # stamped exactly at t_feat: still excluded
        (t_feat + 1, "Z", "ask", "100.1", 50, "add"),
        (FILL_TS, "D", "bid", "100.0", 9, "add"),
        (FILL_TS + S, "Y", "ask", "100.2", 3, "delete"),
    ]
    later_trades = BASE_TRADES + [(t_feat, "100.0", 7, -1), (FILL_TS, "100.0", 1, -1), (FILL_TS + S, "100.2", 3, 1)]
    after = build_features(_fills(), {"TEST/USD": _bq(later_events, later_trades)}, ORDERS)
    pd.testing.assert_frame_equal(before, after)


def test_cancel_ratio_uses_touch_cancels_only():
    ev = pd.DataFrame({"symbol": ["TEST/USD"] * 4, "exchange_ts_ns": [T0 + 6 * S, T0 + 7 * S, T0 + 8 * S, FILL_TS],
                       "valid": [True] * 4, "at_touch": [True, False, True, True],
                       "delete_kind": ["cancel", "cancel", None, "cancel"],
                       "reduction_kind": [None, None, "cancel", None]})
    cancels = touch_cancel_times(ev)
    f = build_features(_fills(), {"TEST/USD": _bq(BASE_EVENTS, BASE_TRADES)}, ORDERS, cancel_ts=cancels).iloc[0]
    assert f["touch_cancel_ratio_5s"] == pytest.approx(2 / (3 + 1))  # the one at the fill time is after t_feat


def test_no_post_fill_column_is_a_feature():
    assert not set(FEATURES) & set(POST_FILL_COLUMNS)
    assert set(BASELINE_FEATURES) <= set(FEATURES)


def test_walk_forward_folds_never_train_on_the_future():
    ts = np.sort(np.random.default_rng(0).integers(0, 6 * 3600 * S, 5000))
    folds = walk_forward_folds(ts, n_folds=6, embargo_ns=120 * S)
    assert [f.k for f in folds] == [1, 2, 3, 4, 5]
    for f in folds:
        assert ts[f.train].max() < f.test_start_ns - 120 * S
        assert ts[f.test].min() >= f.test_start_ns and ts[f.test].max() < f.test_end_ns
    assert len(np.concatenate([f.test for f in folds])) == len(np.unique(np.concatenate([f.test for f in folds])))


def _synthetic(n=6000, seed=1):
    rng = np.random.default_rng(seed)
    df = pd.DataFrame({c: rng.normal(size=n) for c in FEATURES})
    df["side"] = rng.choice([-1, 1], n)
    df["is_eth"] = rng.choice([0.0, 1.0], n)
    df["ts_ns"] = np.sort(rng.integers(0, 6 * 3600 * S, n))
    df["symbol"] = np.where(df["is_eth"] > 0, "ETH/USD", "BTC/USD")
    df["qty"] = 1.0
    # the signal lives in features the baseline does not see (order flow, trade flow)
    logit = 1.5 * df["ofi_against_1s"] + 1.0 * df["trade_flow_against_5s"] + 0.2 * df["spread_ticks"]
    df[LABEL] = (rng.random(n) < 1 / (1 + np.exp(-logit))).astype(float)
    df[NET] = -0.3 - 0.8 * df[LABEL] + rng.normal(scale=0.2, size=n)
    df.loc[rng.random(n) < 0.05, "depth_imb_against_5"] = np.nan  # NaN is allowed
    return df


def test_model_finds_a_planted_signal_the_baseline_cannot_see():
    res = evaluate(_synthetic(), n_repeats=2)
    assert res["auc_model"] > 0.7
    assert res["auc_model"] > res["auc_baseline"] + 0.1
    assert res["auc_diff"]["low"] > 0
    top2 = list(res["importance"])[:2]
    assert set(top2) == {"ofi_against_1s", "trade_flow_against_5s"}
    s20 = next(r for r in res["screening"] if r["cancel_share_target"] == 0.2)
    assert s20["net_kept_model_bps"] > s20["net_all_bps"]  # dropping predicted-toxic fills helps here
    assert "Gradient boosting" in report_md(res)


def test_evaluate_is_deterministic():
    a = evaluate(_synthetic(n=3000), importance=False)
    b = evaluate(_synthetic(n=3000), importance=False)
    assert a["auc_model"] == b["auc_model"] and a["auc_diff"] == b["auc_diff"]
