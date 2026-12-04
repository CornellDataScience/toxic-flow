"""Pre-fill features for the toxicity model (Phase 3, Task 12).

Every feature is computed from data stamped strictly before the feature time

    t_feat = fill ts - cancel latency          (D41; latency = conventions.LATENCY_NS, 100 ms)

because the model's job is to decide whether to cancel a resting order before it fills. A cancel sent at t_feat
lands in time; anything the market does after t_feat is unknown to the decision. Fill-time facts that the M10
study conditions on (aggressive trade size, whether the fill cleared the level, the fill mechanism) are known
only after the fill, so they are NOT features here; `POST_FILL_COLUMNS` lists them for the leakage check.

Sign convention: `s` = +1 for a resting bid, -1 for a resting ask. Every directional feature is signed
"against us": positive means pressure toward running through our price (selling into a bid, buying through an
ask), so one model serves both sides.

    spread_ticks              best ask - best bid at t_feat
    touch_imb_against         s * (ask_qty - bid_qty) / (ask_qty + bid_qty) at the touch
    depth_imb_against_5       the same over the top 5 levels per side (optional: walks the book once)
    ofi_against_1s            Cont-Kukanov-Stoikov order flow imbalance over the 1 s before t_feat on a 100 ms
                              grid, signed against us, divided by the mean touch size on the grid
    mid_ret_against_1s_bps    -s * (mid(t_feat) - mid(t_feat - 1 s)) / mid, in bps (momentum toward our price)
    trade_flow_against_5s     (volume of takers hitting our side - volume taking the other side) / total, 5 s
    trade_count_5s            log1p(number of trades in the 5 s)
    trade_sign_ac_20          lag-1 autocorrelation of the last 20 taker signs (all within 60 s), else NaN
    touch_cancel_ratio_5s     cancels at the touch / (trades + 1) in the 5 s (event-log labels, D31)
    realized_vol_60s_bps      std of 1 s mid changes over the 60 s before t_feat (markouts.pre_fill_volatility)
    queue_ahead_frac          queue ahead at arrival / touch size at arrival (from orders.parquet)
    log_touch_qty_ours        log of our side's touch size at t_feat
    resting_s                 t_feat - arrival, seconds
    side, is_eth              the order's side (+1/-1) and the symbol

NaN means "not knowable" (outside a valid interval, too few trades, ...). The gradient-boosted model takes NaN
natively; the baseline imputes medians from its training fold.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from toxicflow import markouts as mk
from toxicflow.conventions import LATENCY_NS, MS, S

BPS = 1e4
TRADE_WINDOW_NS = 5 * S
OFI_WINDOW_NS = 1 * S
OFI_STEP_NS = 100 * MS
AC_TRADES = 20
AC_MAX_AGE_NS = 60 * S
DEPTH_LEVELS = 5

FEATURES = [
    "spread_ticks", "touch_imb_against", "depth_imb_against_5", "ofi_against_1s", "mid_ret_against_1s_bps",
    "trade_flow_against_5s", "trade_count_5s", "trade_sign_ac_20", "touch_cancel_ratio_5s",
    "realized_vol_60s_bps", "queue_ahead_frac", "log_touch_qty_ours", "resting_s", "side", "is_eth",
]
BASELINE_FEATURES = ["spread_ticks", "realized_vol_60s_bps", "is_eth"]

# Known only at or after the fill: the study's conditional splits, never model inputs.
POST_FILL_COLUMNS = ["trade_qty", "through", "mechanism", "evidence", "cleared_level", "spread_ticks_at_fill",
                     "mid0", "half_spread_bps", "spread_captured_bps"]


def feature_times(fills: pd.DataFrame, latency_ns: int = LATENCY_NS) -> np.ndarray:
    return fills["ts_ns"].to_numpy(np.int64) - int(latency_ns)


def _touch(bq, t: np.ndarray) -> pd.DataFrame:
    """Quote strictly before t; NaN where unknown."""
    q = bq.quote_before(t)
    bid = np.where(q["bid_ticks"] >= 0, q["bid_ticks"], np.nan).astype(float)
    ask = np.where(q["ask_ticks"] >= 0, q["ask_ticks"], np.nan).astype(float)
    return pd.DataFrame({"bid": bid, "ask": ask, "bq": q["bid_qty"].to_numpy(float),
                         "aq": q["ask_qty"].to_numpy(float)})


def _ofi(bq, t: np.ndarray, sign: np.ndarray) -> np.ndarray:
    """Order flow imbalance over (t - 1 s, t) on a grid; steps that leave the valid interval are dropped."""
    k = OFI_WINDOW_NS // OFI_STEP_NS
    offs = np.arange(-k, 1, dtype=np.int64) * OFI_STEP_NS
    grid = t[:, None] + offs[None, :]
    q = _touch(bq, grid.ravel())
    P = {c: q[c].to_numpy().reshape(grid.shape) for c in ("bid", "ask", "bq", "aq")}
    _, jj, ok = bq._locate(grid.ravel())
    jj, ok = jj.reshape(grid.shape), ok.reshape(grid.shape)
    b0, b1, a0, a1 = P["bid"][:, :-1], P["bid"][:, 1:], P["ask"][:, :-1], P["ask"][:, 1:]
    qb0, qb1, qa0, qa1 = P["bq"][:, :-1], P["bq"][:, 1:], P["aq"][:, :-1], P["aq"][:, 1:]
    e = ((b1 >= b0) * qb1 - (b1 <= b0) * qb0 - (a1 <= a0) * qa1 + (a1 >= a0) * qa0)
    step_ok = ok[:, :-1] & ok[:, 1:] & (jj[:, :-1] == jj[:, -1:]) & (jj[:, 1:] == jj[:, -1:]) & np.isfinite(e)
    n = step_ok.sum(axis=1)
    ofi = np.where(step_ok, e, 0.0).sum(axis=1)
    depth = np.nanmean(np.where(ok, (P["bq"] + P["aq"]) / 2, np.nan), axis=1) if grid.size else np.zeros(0)
    with np.errstate(invalid="ignore", divide="ignore"):
        out = -sign * ofi / depth  # OFI > 0 pushes the price up: against an ask, for a bid
    return np.where(n >= k // 2, out, np.nan)


def _trade_features(bq, t: np.ndarray, sign: np.ndarray) -> dict[str, np.ndarray]:
    n = len(t)
    nan = np.full(n, np.nan)
    if bq.trades is None or not len(bq.trades):
        return {"trade_flow_against_5s": nan.copy(), "trade_count_5s": nan.copy(), "trade_sign_ac_20": nan.copy()}
    tr = bq.trades
    ts = tr["ts_exchange" if "ts_exchange" in tr else "ts"].to_numpy(np.int64)
    order = np.argsort(ts, kind="stable")
    ts = ts[order]
    taker = tr["side"].to_numpy()[order].astype(np.int64)
    qty = tr["qty"].to_numpy(float)[order]
    cum_buy = np.concatenate([[0.0], np.cumsum(np.where(taker > 0, qty, 0.0))])
    cum_sell = np.concatenate([[0.0], np.cumsum(np.where(taker < 0, qty, 0.0))])
    lo = np.searchsorted(ts, t - TRADE_WINDOW_NS, "right")
    hi = np.searchsorted(ts, t, "left")  # strictly before t
    buy, sell = cum_buy[hi] - cum_buy[lo], cum_sell[hi] - cum_sell[lo]
    # takers hitting our side: sellers against a bid (s=+1), buyers against an ask (s=-1)
    against = np.where(sign > 0, sell, buy)
    favour = np.where(sign > 0, buy, sell)
    with np.errstate(invalid="ignore", divide="ignore"):
        flow = np.where(buy + sell > 0, (against - favour) / (buy + sell), 0.0)
    count = np.log1p(hi - lo)
    # last AC_TRADES taker signs before t
    idx = hi[:, None] - np.arange(AC_TRADES, 0, -1)[None, :]
    valid = (idx >= 0)
    idx_c = np.clip(idx, 0, len(ts) - 1)
    valid &= (t[:, None] - ts[idx_c]) <= AC_MAX_AGE_NS
    sg = np.where(valid, taker[idx_c], 0).astype(float)
    x, y = sg[:, :-1], sg[:, 1:]
    both = valid[:, :-1] & valid[:, 1:]
    with np.errstate(invalid="ignore", divide="ignore"):
        m = both.sum(axis=1)
        mx = np.where(both, x, 0).sum(axis=1) / m
        my = np.where(both, y, 0).sum(axis=1) / m
        cov = np.where(both, (x - mx[:, None]) * (y - my[:, None]), 0).sum(axis=1)
        vx = np.where(both, (x - mx[:, None]) ** 2, 0).sum(axis=1)
        vy = np.where(both, (y - my[:, None]) ** 2, 0).sum(axis=1)
        ac = cov / np.sqrt(vx * vy)
    ac = np.where((m >= AC_TRADES // 2) & (vx > 0) & (vy > 0), ac, np.nan)
    return {"trade_flow_against_5s": flow, "trade_count_5s": count.astype(float), "trade_sign_ac_20": ac,
            "_trades_5s": (hi - lo).astype(float)}


def _cancel_ratio(cancel_ts: np.ndarray | None, t: np.ndarray, trades_5s: np.ndarray) -> np.ndarray:
    if cancel_ts is None:
        return np.full(len(t), np.nan)
    c = np.sort(np.asarray(cancel_ts, np.int64))
    n = np.searchsorted(c, t, "left") - np.searchsorted(c, t - TRADE_WINDOW_NS, "right")
    return n / (trades_5s + 1.0)


def _depth_imbalance(bq, t: np.ndarray, sign: np.ndarray, levels: int = DEPTH_LEVELS) -> np.ndarray:
    """Top-`levels` size imbalance, signed against us, from one forward walk of the book (iter_book).

    For each target time u = t - 1 ns (the state strictly before t), the step whose timestamp is the last one
    <= u gives the book."""
    out = np.full(len(t), np.nan)
    if not len(t):
        return out
    u = t - 1
    order = np.argsort(u, kind="stable")
    us = u[order]
    p = 0
    ts_all = bq._ts
    for step in bq.iter_book(int(us[0]), int(us[-1])):
        j = step.interval
        nxt = step.events.stop
        next_ts = int(ts_all[nxt]) if nxt < int(bq._iv_hi[j]) else int(bq._iv_end[j]) + 1
        while p < len(us) and us[p] < step.ts:
            p += 1  # before this interval's first state, or in a gap: unknown
        if p < len(us) and us[p] < next_ts:
            lv = step.book.depth_levels(levels)
            b = float(sum(q for _, q in lv["bids"]))
            a = float(sum(q for _, q in lv["asks"]))
            val = (a - b) / (a + b) if a + b > 0 else np.nan
            while p < len(us) and us[p] < next_ts:
                k = order[p]
                out[k] = sign[k] * val
                p += 1
        if p >= len(us):
            break
    return out


def build_features(fills: pd.DataFrame, books, orders: pd.DataFrame | None = None,
                   cancel_ts: dict[str, np.ndarray] | None = None, latency_ns: int = LATENCY_NS,
                   depth: bool = True) -> pd.DataFrame:
    """One row per fill (same index), FEATURES columns plus `t_feat_ns`.

    fills: symbol, side (+1/-1), ts_ns, order_id (to join orders), as in sim_fills.parquet.
    orders: orders.parquet rows (order_id, latency_ns, mode, arrival_ts_ns, queue_ahead_qty, touch_qty) or None.
    cancel_ts: {symbol: exchange times of cancels at the touch} from the event log, or None.
    """
    parts = []
    for sym, g in fills.groupby("symbol", sort=False):
        bq = books[sym]
        t = feature_times(g, latency_ns)
        sign = g["side"].to_numpy(np.int64)
        f = pd.DataFrame(index=g.index)
        f["t_feat_ns"] = t
        q = _touch(bq, t)
        f["spread_ticks"] = (q["ask"] - q["bid"]).to_numpy()
        with np.errstate(invalid="ignore", divide="ignore"):
            f["touch_imb_against"] = sign * (q["aq"] - q["bq"]).to_numpy() / (q["aq"] + q["bq"]).to_numpy()
            ours = np.where(sign > 0, q["bq"], q["aq"])
            f["log_touch_qty_ours"] = np.log(ours)
        f["depth_imb_against_5"] = _depth_imbalance(bq, t, sign) if depth else np.nan
        f["ofi_against_1s"] = _ofi(bq, t, sign)
        m1, m0 = bq.mid_before(t), bq.mid_before(t - S)
        _, j1, ok1 = bq._locate(t)
        _, j0, ok0 = bq._locate(t - S)
        same = ok1 & ok0 & (j1 == j0)
        with np.errstate(invalid="ignore", divide="ignore"):
            f["mid_ret_against_1s_bps"] = np.where(same, -sign * (m1 - m0) / m0 * BPS, np.nan)
        tf = _trade_features(bq, t, sign)
        trades_5s = tf.pop("_trades_5s", np.full(len(t), np.nan))
        for k, v in tf.items():
            f[k] = v
        f["touch_cancel_ratio_5s"] = _cancel_ratio(None if cancel_ts is None else cancel_ts.get(sym), t, trades_5s)
        f["realized_vol_60s_bps"] = mk.pre_fill_volatility(g.assign(ts_ns=t), books)
        f["side"] = sign
        f["is_eth"] = float(sym.upper().startswith("ETH"))
        parts.append(f)
    out = pd.concat(parts).loc[fills.index] if parts else pd.DataFrame(index=fills.index)
    if orders is not None and len(fills):
        o = orders.drop_duplicates("order_id").set_index("order_id")
        oid = fills["order_id"]
        arr = o["arrival_ts_ns"].reindex(oid).to_numpy(float)
        with np.errstate(invalid="ignore", divide="ignore"):
            out["queue_ahead_frac"] = (o["queue_ahead_qty"].reindex(oid).to_numpy(float)
                                       / o["touch_qty"].reindex(oid).to_numpy(float))
        out["resting_s"] = (out["t_feat_ns"].to_numpy(float) - arr) / S
    else:
        out["queue_ahead_frac"] = np.nan
        out["resting_s"] = np.nan
    return out[["t_feat_ns", *FEATURES]]


def touch_cancel_times(events: pd.DataFrame) -> dict[str, np.ndarray]:
    """{symbol: exchange times} of cancels at the touch, from events.parquet columns symbol, exchange_ts_ns,
    valid, at_touch, delete_kind, reduction_kind (D31: a cancel is delete_kind or reduction_kind == "cancel")."""
    e = events
    cancel = (e["delete_kind"].eq("cancel") | e["reduction_kind"].eq("cancel")) & e["at_touch"].fillna(False).astype(bool)
    if "valid" in e:
        cancel &= e["valid"].fillna(False).astype(bool)
    e = e[cancel]
    return {sym: g["exchange_ts_ns"].to_numpy(np.int64) for sym, g in e.groupby("symbol")}
