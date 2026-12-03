"""The markout study (M10): every number in the report, computed from the saved Parquet tables only (no replay,
no raw JSON). `compute(inputs)` returns named DataFrames; the report writes each one to tables/<name>.csv and
draws every figure from them, so a figure is never computed twice.

Populations (per symbol; D16):

    queue_aware   simulated, D10 headline settlement (cross_fills), D7 latency (100 ms), D9 orders
    naive         simulated, D11, the same orders
    maker         real maker fills (fill-labeled reductions in the event log)
    stop          queue_aware under the `stop` rule (robustness)
    queue_aware_<L>ms   the latency sweep (D7)
    cancels       real cancels at the touch, marked at the cancelled price (fills vs cancels)
    maker_joined_best   real fills of orders that joined the best level as new orders (sim vs real)

Usage: `tables = compute(load(Inputs(...)))`.

Statistics: volume-weighted means (PnL per unit traded) unless a table says otherwise, with 95 % block-bootstrap
intervals (D14: 5-minute exchange-time blocks, B = 1000, fixed seed). One resampling plan per symbol over the
union of every population's fill times, so comparisons resample the same blocks jointly. `thin` flags fewer than
200 fills or 20 blocks.

Units: bps of mid0 (D5) unless a column says ticks. Sign (D6): positive = favorable to the passive order.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from toxicflow.bootstrap import BlockBootstrap, bootstrap_for
from toxicflow.conventions import CONFIG, HORIZONS_NS, LATENCY_NS, LATENCY_SWEEP_NS, MS, S, TIMEOUT_NS, horizon_label

H = [horizon_label(h) for h in HORIZONS_NS]
PNL_HORIZONS = [horizon_label(h) for h in (100 * MS, S, 10 * S, 60 * S)]
HEADLINE_HORIZONS = [horizon_label(h) for h in (100 * MS, S, 10 * S)]
TOXIC_H = horizon_label(CONFIG.toxic_horizon_ns)
COND_H = horizon_label(S)  # the horizon conditional splits are summarized at (their curves are in the table)
MAIN = ("queue_aware", "naive", "maker")


@dataclass
class Inputs:
    markouts_dir: Path
    sim_dir: Path
    makers_dir: Path
    shadow_dir: Path
    validity_dir: Path
    eventlog_dir: Path


def _read(path: Path) -> pd.DataFrame:
    return pq.read_table(path).to_pandas()


def populations(sim: pd.DataFrame, maker: pd.DataFrame, cancels: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """The named fill populations (module docstring) from the three markout tables."""
    lat = sim["latency_ns"]
    qa = (sim["mode"] == "queue_aware") & (sim["rule"] == "cross_fills")
    pops = {"queue_aware": sim[qa & (lat == LATENCY_NS)],
            "naive": sim[(sim["mode"] == "naive") & (lat == LATENCY_NS)],
            "stop": sim[(sim["mode"] == "queue_aware") & (sim["rule"] == "stop") & (lat == LATENCY_NS)]}
    for L in LATENCY_SWEEP_NS:
        pops[f"queue_aware_{L // MS}ms"] = sim[qa & (lat == L)]
    pops["maker"] = maker
    new_joined = maker["joined_best"].fillna(False).astype(bool) & ~maker["present_at_start"].astype(bool) \
        & ~maker["entered_as_refill"].astype(bool) & ~maker["add_old_ts"].astype(bool)
    pops["maker_joined_best"] = maker[new_joined]
    pops["cancels"] = cancels
    return {k: v.reset_index(drop=True) for k, v in pops.items()}


def load(inp: Inputs) -> dict:
    pops = populations(_read(inp.markouts_dir / "sim_fills.parquet"), _read(inp.markouts_dir / "maker_fills.parquet"),
                       _read(inp.markouts_dir / "cancels.parquet"))
    return {
        "pops": pops,
        "placebo": _read(inp.markouts_dir / "placebo.parquet"),
        "orders": _read(inp.sim_dir / "orders.parquet"),
        "maker_orders": _read(inp.makers_dir / "maker_orders.parquet"),
        "drops": pd.read_csv(inp.markouts_dir / "drops.csv"),
        "checks": json.loads((inp.markouts_dir / "checks.json").read_text()),
        "sim_summary": json.loads((inp.sim_dir / "summary.json").read_text()),
        "makers_summary": json.loads((inp.makers_dir / "summary.json").read_text()),
        "shadow": json.loads((inp.shadow_dir / "shadow_report.json").read_text()),
        "coverage": json.loads((inp.validity_dir / "coverage.json").read_text()),
        "eventlog_summary": json.loads((inp.eventlog_dir / "summary.json").read_text()),
    }


def _est_row(est, **keys) -> dict:
    return {**keys, **est.as_dict()}


def _plan(pops: dict, sym: str) -> BlockBootstrap:
    return bootstrap_for(*[p.loc[p["symbol"] == sym, "ts_ns"].to_numpy(np.int64) for p in pops.values()])


def _w(df: pd.DataFrame, weighting: str = "volume") -> np.ndarray:
    if weighting == "volume":
        return df["qty"].to_numpy(float)
    if weighting == "per_fill":
        return np.ones(len(df))
    if weighting == "per_event":  # each aggressive event counts once, split over its makers
        n = df["event_makers"].fillna(0).to_numpy(float)
        return np.where(n > 0, 1.0 / np.maximum(n, 1), 1.0)
    raise ValueError(weighting)


def curve_rows(bs: BlockBootstrap, df: pd.DataFrame, sym: str, population: str, variant: str = "adverse",
               prefix: str = "adverse_bps_", weighting: str = "volume") -> list[dict]:
    w = _w(df, weighting)
    return [_est_row(bs.mean(df["ts_ns"], df[f"{prefix}{h}"], w), symbol=sym, population=population,
                     variant=variant, weighting=weighting, horizon=h, horizon_ns=HORIZONS_NS[k])
            for k, h in enumerate(H)]


def breakeven(net: pd.DataFrame) -> str | None:
    """First horizon at which the mean net markout is below zero (the average fill starts losing money)."""
    neg = net[net["value"] < 0].sort_values("horizon_ns")
    return None if neg.empty else str(neg.iloc[0]["horizon"])


def _terciles(x: pd.Series) -> pd.Series:
    r = x.rank(method="first", pct=True)
    return pd.Series(np.where(x.isna(), None, np.where(r <= 1 / 3, "low", np.where(r <= 2 / 3, "mid", "high"))),
                     index=x.index)


def hour_rows(bs: BlockBootstrap, pops: dict, sym: str) -> list[dict]:
    """Volume-weighted adverse and net at COND_H by UTC hour of the fill, per main population. Hours without
    fills have no row. An hour holds at most 12 five-minute blocks per day of data, so D14 flags it thin until
    the capture spans at least two days."""
    rows = []
    for name in MAIN:
        df = pops[name]
        hour = (df["ts_ns"] // (3600 * S)) % 24
        for h, g in df.groupby(hour):
            for part in ("adverse", "net"):
                rows.append(_est_row(bs.mean(g["ts_ns"], g[f"{part}_bps_{COND_H}"], _w(g)), symbol=sym,
                                     population=name, hour_utc=int(h), part=part, horizon=COND_H))
    return rows


def compute(data: dict) -> dict[str, pd.DataFrame]:
    """Every report table from `load(inputs)`."""
    pops, orders = data["pops"], data["orders"]
    symbols = sorted(set(pops["queue_aware"]["symbol"]) | set(pops["maker"]["symbol"]))
    t: dict[str, list] = {k: [] for k in ("curves", "headline", "pnl_split", "distribution", "concentration",
                                          "lorenz", "conditional_sim", "conditional_maker", "fill_rates",
                                          "differences", "sim_vs_real", "hour_of_day")}
    for sym in symbols:
        P = {k: v[v["symbol"] == sym].reset_index(drop=True) for k, v in pops.items()}
        bs = _plan(P, sym)
        # 1, 10, 9: adverse curves per population; net curves for the break-even horizon
        for name, df in P.items():
            t["curves"] += curve_rows(bs, df, sym, name)
            t["curves"] += curve_rows(bs, df, sym, name, "net", "net_bps_")
        # 11: robustness of the headline
        qa = P["queue_aware"]
        for variant, prefix in (("microprice", "adverse_micro_bps_"), ("drift_adjusted", "adverse_dadj_bps_"),
                                ("mid_with_order", "adverse_mwo_bps_")):
            t["curves"] += curve_rows(bs, qa, sym, "queue_aware", variant, prefix)
        for weighting in ("per_fill", "per_event"):
            t["curves"] += curve_rows(bs, P["maker"], sym, "maker", "adverse", weighting=weighting)
        t["curves"] += curve_rows(bs, qa, sym, "queue_aware", "adverse", weighting="per_fill")
        # headline numbers, PnL split, distributions, concentration
        for name in (*MAIN, "stop"):
            df = P[name]
            w = _w(df)
            row = {"symbol": sym, "population": name, "fills": len(df), "qty": float(df["qty"].sum())}
            for col, key in (("half_spread_bps", "half_spread"), ("spread_captured_bps", "spread_captured")):
                e = bs.mean(df["ts_ns"], df[col], w)
                row.update({key: e.value, f"{key}_low": e.low, f"{key}_high": e.high})
            for h in HEADLINE_HORIZONS:
                for kind in ("adverse", "net"):
                    e = bs.mean(df["ts_ns"], df[f"{kind}_bps_{h}"], w)
                    row.update({f"{kind}_{h}": e.value, f"{kind}_{h}_low": e.low, f"{kind}_{h}_high": e.high})
            e = bs.share(df["ts_ns"], df[f"toxic_{TOXIC_H}"], w)
            row.update({f"toxic_{TOXIC_H}": e.value, f"toxic_{TOXIC_H}_low": e.low, f"toxic_{TOXIC_H}_high": e.high})
            net = pd.DataFrame([r for r in t["curves"] if r["symbol"] == sym and r["population"] == name
                                and r["variant"] == "net" and r["weighting"] == "volume"])
            row["breakeven"] = breakeven(net)
            if "mechanism" in df:
                for mech, share in (df.groupby("mechanism")["qty"].sum() / df["qty"].sum()).items():
                    row[f"share_{mech}"] = float(share)
            row["thin"] = bool(len(df) < 200 or len(np.unique(df["ts_ns"] // CONFIG.bootstrap_block_ns)) < 20)
            t["headline"].append(row)
            for h in PNL_HORIZONS:
                for part, col in (("spread_captured", "spread_captured_bps"), ("adverse", f"adverse_bps_{h}"),
                                  ("net", f"net_bps_{h}")):
                    t["pnl_split"].append(_est_row(bs.mean(df["ts_ns"], df[col], w), symbol=sym, population=name,
                                                   horizon=h, part=part))
                t["pnl_split"].append({"symbol": sym, "population": name, "horizon": h, "part": "fee",
                                       "value": -CONFIG.fee_bps, "low": -CONFIG.fee_bps, "high": -CONFIG.fee_bps,
                                       "n": len(df), "blocks": None, "thin": None})
            for h in H:
                a = df[f"adverse_bps_{h}"]
                ok = a.notna()
                for what, flag in (("moved", a != 0), ("against", a < 0), ("toxic", df[f"toxic_{h}"] == 1)):
                    t["distribution"].append(_est_row(bs.share(df.loc[ok, "ts_ns"], flag[ok], w[ok.to_numpy()]),
                                                      symbol=sym, population=name, horizon=h, what=what))
            cost = np.maximum(-df[f"adverse_bps_{COND_H}"].to_numpy(float), 0) * w
            cost = np.sort(cost[np.isfinite(cost)])[::-1]
            if cost.sum() > 0:
                cum = np.cumsum(cost) / cost.sum()
                share = np.arange(1, len(cost) + 1) / len(cost)
                t["concentration"].append({"symbol": sym, "population": name, "horizon": COND_H, "fills": len(cost),
                                           "share_of_fills_for_50pct": float(share[np.searchsorted(cum, 0.5)]),
                                           "share_of_fills_for_80pct": float(share[np.searchsorted(cum, 0.8)]),
                                           "fills_with_cost": float((cost > 0).mean())})
                pick = np.unique(np.linspace(0, len(cost) - 1, 201).astype(int))
                t["lorenz"] += [{"symbol": sym, "population": name, "fill_share": float(share[i]),
                                 "cost_share": float(cum[i])} for i in pick]
        # 5: conditional curves, simulated (queue-aware headline)
        o = orders[(orders["symbol"] == sym) & (orders["mode"] == "queue_aware") & (orders["latency_ns"] == LATENCY_NS)]
        qa = qa.merge(o[["order_id", "queue_ahead_qty", "arrival_ts_ns", "outcome"]], on="order_id", how="left")
        splits = {
            "mechanism": qa["mechanism"],
            "cleared_level": qa["cleared_level"].map({True: "cleared", False: "not_cleared"}),
            "trade_size": _terciles(qa["trade_qty"].where(qa["mechanism"] != "cross_arrival")),
            "fill_type": qa["outcome"].map({"filled": "full", "partial": "partial"}),
            "queue_ahead": _terciles(qa["queue_ahead_qty"]),
            "time_to_fill": _terciles((qa["ts_ns"] - qa["arrival_ts_ns"]).astype(float)),
            "spread_at_fill": np.where(qa["spread_ticks"].isna(), None, np.where(qa["spread_ticks"] <= 1, "1 tick",
                                                                                ">1 tick")),
            "pre_volatility": _terciles(qa["pre_vol_bps"]),
            "side": qa["side"].map({1: "bid", -1: "ask"}),
        }
        for split, key in splits.items():
            key = pd.Series(key, index=qa.index)
            for bucket, g in qa.groupby(key):
                rows = curve_rows(bs, g, sym, "queue_aware") + curve_rows(bs, g, sym, "queue_aware", "net", "net_bps_")
                t["conditional_sim"] += [{**r, "split": split, "bucket": bucket} for r in rows]
        # 6: conditional curves, real makers
        mk = P["maker"]
        first = mk["event_rank"] == 1
        last = (mk["event_rank"] == mk["event_makers"]) & (mk["event_makers"] > 1)
        msplits = {
            "order_age": _terciles(mk["order_age_ns"].astype(float)),
            "queue_position": pd.cut(mk["queue_pos_entry"], [-1, 0, 4, np.inf], labels=["front", "2-5", "6+"]).astype(object),
            "event_rank": pd.Series(np.where(first, "first_hit", np.where(last, "last_hit", None)), index=mk.index),
            "entry_level": mk["joined_best"].map({True: "best", False: "deeper"}),
        }
        for split, key in msplits.items():
            for bucket, g in mk.groupby(key):
                rows = curve_rows(bs, g, sym, "maker") + curve_rows(bs, g, sym, "maker", "net", "net_bps_")
                t["conditional_maker"] += [{**r, "split": split, "bucket": bucket} for r in rows]
        t["hour_of_day"] += hour_rows(bs, P, sym)
        # 7 and 8: fill rates and difference curves
        for L in LATENCY_SWEEP_NS:
            for mode in ("queue_aware", "naive"):
                oo = orders[(orders["symbol"] == sym) & (orders["mode"] == mode) & (orders["latency_ns"] == L)]
                placed = oo[oo["outcome"] != "rejected"]
                e = bootstrap_for(placed["decision_ts_ns"]).share(placed["decision_ts_ns"], placed["filled_qty"] > 0)
                t["fill_rates"].append(_est_row(e, symbol=sym, population=mode, latency_ms=L // MS,
                                                placed=len(placed), rejected=int((oo["outcome"] == "rejected").sum())))
        for a, b in (("queue_aware", "naive"), ("queue_aware", "maker"), ("queue_aware", "maker_joined_best"),
                     ("maker", "cancels"), ("queue_aware", "stop")):
            A, B = P[a], P[b]
            for k, h in enumerate(H):
                c = f"adverse_bps_{h}"
                e = bs.diff(A["ts_ns"], A[c], B["ts_ns"], B[c], _w(A), _w(B))
                t["differences"].append(_est_row(e, symbol=sym, a=a, b=b, horizon=h, horizon_ns=HORIZONS_NS[k]))
        # 8: simulated orders vs real orders that joined the back of the best level as new orders
        mo = data["maker_orders"]
        real = mo[(mo["symbol"] == sym) & mo["joined_best"].fillna(False).astype(bool) & ~mo["present_at_start"]
                  & ~mo["entered_as_refill"] & ~mo["add_old_ts"]]
        ttf_real = (real["first_fill_ts_ns"] - real["entry_ts_ns"]).astype(float)
        filled_real = ttf_real <= TIMEOUT_NS
        oq = orders[(orders["symbol"] == sym) & (orders["mode"] == "queue_aware") & (orders["latency_ns"] == LATENCY_NS)
                    & (orders["outcome"] != "rejected")]
        ttf_sim = (oq["first_fill_ts_ns"] - oq["arrival_ts_ns"]).astype(float)
        for who, n, p, ttf in (("simulated_queue_aware", len(oq), (oq["filled_qty"] > 0).mean(), ttf_sim.dropna()),
                               ("real_joined_best", len(real), filled_real.mean(), ttf_real[filled_real])):
            t["sim_vs_real"].append({"symbol": sym, "who": who, "orders": int(n),
                                     "fill_prob": float(p) if n else None, "window_s": TIMEOUT_NS // S,
                                     "median_time_to_fill_s": float(np.median(ttf) / S) if len(ttf) else None})
    out = {k: pd.DataFrame(v) for k, v in t.items()}
    out["drops"] = data["drops"]
    out["shadow"] = shadow_table(data["shadow"])
    out["l2_estimators"] = l2_table(data["shadow"])
    out["coverage"] = coverage_table(data["coverage"], data["eventlog_summary"])
    out["placebo"] = pd.DataFrame([{"symbol": s, "horizon": h, **v} for s, d in data["checks"]["placebo"].items()
                                   for h, v in d["mean_bps"].items()])
    out["sim_runs"] = pd.DataFrame([{"run": k, "placements": v["placements"],
                                     **{f"{m}_{f}": v[m][f] for m in ("queue_aware", "naive")
                                        for f in ("fill_slices", "filled_orders", "fill_rate", "censoring_rate")},
                                     "rejection_rate": v["rejection_rate"],
                                     "headline_vs_stop_share_differ": v["headline_vs_stop"]["share_differ"]}
                                    for k, v in sorted(data["sim_summary"]["runs"].items(), key=_run_order)])
    return out


def _run_order(item) -> tuple[str, int]:
    """Runs keyed "BTC/USD|100ms" sort by symbol, then numeric latency, whatever the summary's key order."""
    sym, lat = item[0].split("|")
    return sym, int(lat.removesuffix("ms"))


def shadow_table(rep: dict) -> pd.DataFrame:
    rows = []
    for sym, s in rep["symbols"].items():
        for b, v in s["buckets"].items():
            rows.append({"symbol": sym, "bucket": b, **v})
    return pd.DataFrame(rows)


def l2_table(rep: dict) -> pd.DataFrame:
    return pd.DataFrame([{"symbol": sym, "rule": r, **e} for sym, s in rep["symbols"].items()
                         for r, e in s["l2_estimators"].items()])


def coverage_table(cov: dict, ev_summary: dict) -> pd.DataFrame:
    rows = []
    for feed, d in cov.get("feeds", {}).items():
        for sym, v in d.items():
            if not isinstance(v, dict):
                continue
            rows.append({"feed": feed, "symbol": sym, **{k: v.get(k) for k in (
                "pct_valid", "valid_s", "span_s", "intervals", "checksum_fail", "desyncs", "resyncs_continuous",
                "resyncs_breaking", "skipped_unsynced") if k in v}})
    return pd.DataFrame(rows)
