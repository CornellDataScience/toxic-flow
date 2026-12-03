"""Markouts for any fill table, from BookQuery only (M8).

Input: a DataFrame with `symbol`, `side` (+1 bid/buy, -1 ask/sell: the passive order's side), `ts_ns` (the fill's
exchange time), `price`, and optionally `msg_pos` (the L3 message that executed the fill; NA when the fill is not
an L3 message, e.g. a naive fill on a print). `add_markouts` returns it with these columns added:

    mid0                 D5: the mid just before the fill's message (BookQuery.mid_pre); without a message, the
                         mid from everything stamped strictly before ts (mid_before)
    half_spread_bps/_ticks  half the spread of that same pre-fill state
    spread_captured_bps/_ticks   sign * (mid0 - price)                   >= 0 for a passive fill at the touch
    adverse_bps_<h>/_ticks_<h>   sign * (mid(ts + h) - mid0)             D6; mid(t + h) as of <= t + h
    net_bps_<h>/_ticks_<h>       spread_captured + adverse(h) - fee      D12 (fee 0 by default)
    toxic_<h>                    adverse(h) < -half_spread                D13
    micro0, adverse_micro_bps_<h>, spread_captured_micro_bps   the microprice as the reference (pre-fill / as of)
    mid0_with_order, spread_captured_mwo_bps, adverse_mwo_bps_<h>   our resting price merged into the pre-fill
                         book as the touch (the old definition, a reported variant)

bps are of mid0 (micro0, mid0_with_order for their variants); ticks are price ticks. A horizon is NA when
[ts, ts + h] leaves the fill's valid interval or runs past the data (BookQuery never bridges a gap): `drop_counts`
counts them per horizon. Drift adjustment (`drift_adjust`) subtracts the placebo mean at the same horizon, per
symbol and side; placebo markouts (`placebo`) are the same adverse(h) measured from random times with no fill.
"""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np
import pandas as pd

from toxicflow.conventions import FEE_BPS, HORIZONS_NS, horizon_label

BPS = 1e4


def _h(ns: int) -> str:
    return horizon_label(ns)


def _mid_to_ticks(mid: np.ndarray, tick: float) -> np.ndarray:
    """A float mid back to exact ticks: a mid is always a multiple of half a tick."""
    return np.rint(np.asarray(mid, float) / tick * 2) / 2


def _pre_state(bq, msg_pos: np.ndarray, ts: np.ndarray) -> pd.DataFrame:
    """bid/ask ticks and sizes just before each fill (before its message; strictly before ts without one)."""
    has = msg_pos >= 0
    pre = bq.quote_pre(np.where(has, msg_pos, -1))
    before = bq.quote_before(ts)
    return pd.DataFrame({c: np.where(has, pre[c], before[c]) for c in pre.columns})


def _mid_ticks(q: pd.DataFrame) -> np.ndarray:
    ok = (q["bid_ticks"] >= 0) & (q["ask_ticks"] >= 0)
    return np.where(ok, (q["bid_ticks"] + q["ask_ticks"]) / 2.0, np.nan)


def add_markouts(fills: pd.DataFrame, books, horizons: Sequence[int] = HORIZONS_NS,
                 fee_bps: float = FEE_BPS) -> pd.DataFrame:
    out = []
    for sym, g in fills.groupby("symbol", sort=False):
        bq = books[sym]
        g = g.copy()
        tick = 10.0 ** -bq.pair.price_precision
        ts = g["ts_ns"].to_numpy(np.int64)
        sign = g["side"].to_numpy(np.int64)
        price_t = np.rint(g["price"].to_numpy(float) / tick)  # our price in ticks
        msg = (g["msg_pos"].fillna(-1).to_numpy(np.int64) if "msg_pos" in g else np.full(len(g), -1, np.int64))
        pre = _pre_state(bq, msg, ts)
        mid0_t = _mid_ticks(pre)
        spread_t = np.where(np.isfinite(mid0_t), pre["ask_ticks"] - pre["bid_ticks"], np.nan)
        g["mid0"] = mid0_t * tick
        g["half_spread_ticks"] = spread_t / 2
        g["half_spread_bps"] = spread_t / 2 / mid0_t * BPS
        sc_t = sign * (mid0_t - price_t)
        g["spread_captured_ticks"] = sc_t
        g["spread_captured_bps"] = sc_t / mid0_t * BPS
        # microprice reference, pre-fill
        bs, as_ = pre["bid_qty"].to_numpy(float), pre["ask_qty"].to_numpy(float)
        with np.errstate(invalid="ignore", divide="ignore"):
            micro0_t = np.where(np.isfinite(mid0_t) & (bs + as_ > 0),
                                (pre["bid_ticks"] * as_ + pre["ask_ticks"] * bs) / (bs + as_), np.nan)
        g["micro0"] = micro0_t * tick
        g["spread_captured_micro_bps"] = sign * (micro0_t - price_t) / micro0_t * BPS
        # mid with our order: our price becomes our side's touch if it is better than the pre-fill touch
        bid_w = np.where(sign == 1, np.maximum(pre["bid_ticks"], price_t), pre["bid_ticks"])
        ask_w = np.where(sign == -1, np.where(pre["ask_ticks"] >= 0, np.minimum(pre["ask_ticks"], price_t), price_t),
                         pre["ask_ticks"])
        mwo_t = np.where(np.isfinite(mid0_t), (bid_w + ask_w) / 2.0, np.nan)
        g["mid0_with_order"] = mwo_t * tick
        g["spread_captured_mwo_bps"] = sign * (mwo_t - price_t) / mwo_t * BPS
        after = bq.mid_after(ts, list(horizons))  # as of ts + h, same valid interval, NaN otherwise
        micro_after = {h: bq.microprice_at(ts + h) for h in horizons}
        cols = {}
        for h in horizons:
            mh_t = _mid_to_ticks(after[str(h)].to_numpy(float), tick)
            adv_t = sign * (mh_t - mid0_t)
            lab = _h(h)
            cols[f"adverse_ticks_{lab}"] = adv_t
            cols[f"adverse_bps_{lab}"] = adv_t / mid0_t * BPS
            cols[f"net_ticks_{lab}"] = sc_t + adv_t - fee_bps / BPS * mid0_t
            cols[f"net_bps_{lab}"] = (sc_t + adv_t) / mid0_t * BPS - fee_bps
            cols[f"toxic_{lab}"] = np.where(np.isfinite(adv_t), adv_t < -spread_t / 2, np.nan)
            mi = np.where(np.isfinite(mh_t), micro_after[h] / tick, np.nan)
            cols[f"adverse_micro_bps_{lab}"] = sign * (mi - micro0_t) / micro0_t * BPS
            cols[f"adverse_mwo_bps_{lab}"] = sign * (mh_t - mwo_t) / mwo_t * BPS
        g = pd.concat([g, pd.DataFrame(cols, index=g.index)], axis=1)
        out.append(g)
    if not out:
        return fills.copy()
    return pd.concat(out).loc[fills.index]


def pre_fill_volatility(df: pd.DataFrame, books, window_ns: int = 60 * 10**9, step_ns: int = 10**9) -> np.ndarray:
    """Realized volatility before each fill, from data before it only: the standard deviation (bps) of the 1 s
    mid changes over the `window_ns` ending strictly before ts (mid_before on a 1 s grid). NaN when fewer than 2, or
    fewer than half the grid steps, have a mid change inside the fill's own valid interval."""
    out = np.full(len(df), np.nan)
    k = window_ns // step_ns
    offsets = np.arange(-k, 1, dtype=np.int64) * step_ns
    for sym, idx in df.groupby("symbol", sort=False).indices.items():
        bq = books[sym]
        ts = df["ts_ns"].to_numpy(np.int64)[idx]
        grid = ts[:, None] + offsets[None, :]
        grid[:, -1] = ts  # the last point: strictly before the fill
        mids = bq.mid_before(grid.ravel()).reshape(grid.shape)
        _, jj, ok = bq._locate(grid.ravel())  # interval of each grid time; the fill's is the last column's
        jj, ok = jj.reshape(grid.shape), ok.reshape(grid.shape)
        same = ok & (jj == jj[:, -1:])
        mids = np.where(same, mids, np.nan)
        with np.errstate(invalid="ignore", divide="ignore"):
            r = np.diff(mids, axis=1) / mids[:, :-1] * BPS
            n = np.isfinite(r).sum(axis=1)
            vol = np.nanstd(np.where(np.isfinite(r), r, np.nan), axis=1)
        out[idx] = np.where(n >= max(2, k // 2), vol, np.nan)
    return out


def adverse_columns(df: pd.DataFrame, prefix: str = "adverse_bps_") -> list[str]:
    return [c for c in df.columns if c.startswith(prefix)]


def drop_counts(df: pd.DataFrame, horizons: Sequence[int] = HORIZONS_NS, by: Sequence[str] = ("symbol",)) -> pd.DataFrame:
    """Fills without a markout at each horizon (the window left the valid interval or the data), per group."""
    rows = []
    for key, g in df.groupby(list(by)):
        key = key if isinstance(key, tuple) else (key,)
        row = dict(zip(by, key))
        row["fills"] = len(g)
        row["no_mid0"] = int(g["mid0"].isna().sum())
        for h in horizons:
            row[_h(h)] = int(g[f"adverse_bps_{_h(h)}"].isna().sum())
        rows.append(row)
    return pd.DataFrame(rows)


def placebo(times: pd.DataFrame, books, horizons: Sequence[int] = HORIZONS_NS) -> pd.DataFrame:
    """Markouts with no fill: `times` has symbol, side, ts_ns (e.g. the Poisson placement decisions). The
    reference is the mid as of ts (strictly before: the same pre-state rule as a fill without a message)."""
    out = []
    for sym, g in times.groupby("symbol", sort=False):
        bq = books[sym]
        g = g[["symbol", "side", "ts_ns"]].copy()
        tick = 10.0 ** -bq.pair.price_precision
        ts = g["ts_ns"].to_numpy(np.int64)
        sign = g["side"].to_numpy(np.int64)
        mid0_t = _mid_to_ticks(bq.mid_before(ts), tick)
        after = bq.mid_after(ts, list(horizons))
        g["mid0"] = mid0_t * tick
        for h in horizons:
            mh_t = _mid_to_ticks(after[str(h)].to_numpy(float), tick)
            g[f"adverse_bps_{_h(h)}"] = sign * (mh_t - mid0_t) / mid0_t * BPS
        out.append(g)
    return pd.concat(out).loc[times.index] if out else times.copy()


def drift_adjust(df: pd.DataFrame, plac: pd.DataFrame, horizons: Sequence[int] = HORIZONS_NS) -> pd.DataFrame:
    """adverse_dadj_bps_<h> = adverse_bps_<h> - placebo mean at h for the fill's symbol and side."""
    df = df.copy()
    means = plac.groupby(["symbol", "side"])[[f"adverse_bps_{_h(h)}" for h in horizons]].mean()
    for h in horizons:
        c = f"adverse_bps_{_h(h)}"
        m = means[c].reindex(pd.MultiIndex.from_arrays([df["symbol"], df["side"]])).to_numpy()
        df[f"adverse_dadj_bps_{_h(h)}"] = df[c].to_numpy() - m
    return df
