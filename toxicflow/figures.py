"""The report figures (M10), drawn only from the study tables (toxicflow.study.compute): a figure never computes a
number the tables do not hold. Each `fig_*` returns (matplotlib Figure, caption); the caption names the
population, weighting, reference price, latency and N, and flags thin buckets (D14: < 200 fills or < 20 blocks).

Colors: one fixed hue per population (never by rank); ordered series (latency) use one sequential hue.
"""

from __future__ import annotations

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from toxicflow.conventions import CONFIG, LATENCY_NS, LATENCY_SWEEP_NS, MS, S  # noqa: E402

SURFACE, INK, INK2, GRID = "#ffffff", "#191919", "#666666", "#e6e6e6"
POP_COLOR = {"queue_aware": "#257de0", "naive": "#f47230", "maker": "#00b894", "maker_joined_best": "#6a4ce2",
             "cancels": "#ec4647", "stop": "#f2a600"}
POP_LABEL = {"queue_aware": "queue-aware (sim)", "naive": "naive (sim)", "maker": "real maker fills",
             "maker_joined_best": "real, joined best", "cancels": "real cancels", "stop": "queue-aware, stop rule"}
SEQ_BLUE = ["#b3d4f5", "#6fa8ea", "#257de0", "#0f4c99"]  # light -> dark: latency 0, 50, 100, 250 ms
BUCKETS = ["#257de0", "#f47230", "#00b894"]  # up to three buckets per split (all-pairs safe)
HEADLINE = f"volume-weighted, mid reference (D5), {LATENCY_NS // MS} ms latency for simulated fills"

plt.rcParams.update({"figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "axes.edgecolor": INK2,
                     "axes.labelcolor": INK, "xtick.color": INK2, "ytick.color": INK2, "text.color": INK,
                     "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.spines.top": False,
                     "axes.spines.right": False, "font.size": 9, "legend.frameon": False, "lines.linewidth": 2,
                     "axes.axisbelow": True})


def _log_axis(ax, ns) -> None:
    ax.set_xscale("log")
    ticks = sorted(set(ns))
    ax.set_xticks(ticks)
    ax.set_xticklabels([f"{t / S:g}s" if t >= S else f"{t / MS:g}ms" for t in ticks], rotation=45)
    ax.minorticks_off()
    ax.axhline(0, color=INK2, linewidth=0.8)


def _band(ax, d: pd.DataFrame, color: str, label: str, dashed: bool = False) -> None:
    d = d.sort_values("horizon_ns")
    thin = d["thin"].astype(bool).any()
    ax.plot(d["horizon_ns"], d["value"], color=color, label=label + (" (thin)" if thin else ""),
            linestyle="--" if dashed or thin else "-", marker="o", markersize=3)
    ax.fill_between(d["horizon_ns"], d["low"], d["high"], color=color, alpha=0.15, linewidth=0)


def _symbols(t) -> list[str]:
    return sorted(t["curves"]["symbol"].unique())


def _grid(n: int, w: float = 6.0, h: float = 4.0, sharey=False):
    fig, axes = plt.subplots(1, n, figsize=(w * n, h), squeeze=False, sharey=sharey)
    return fig, axes[0]


def _curve(t, sym, pop, variant="adverse", weighting="volume") -> pd.DataFrame:
    c = t["curves"]
    return c[(c["symbol"] == sym) & (c["population"] == pop) & (c["variant"] == variant) & (c["weighting"] == weighting)]


def _n(t, sym, pop) -> int:
    h = t["headline"]
    r = h[(h["symbol"] == sym) & (h["population"] == pop)]
    return int(r["fills"].iloc[0]) if len(r) else 0


def fig_headline(t):
    syms = _symbols(t)
    fig, axes = _grid(len(syms))
    for ax, sym in zip(axes, syms):
        hl = t["headline"][t["headline"]["symbol"] == sym].set_index("population")
        for pop in ("queue_aware", "naive", "maker"):
            d = _curve(t, sym, pop)
            _band(ax, d, POP_COLOR[pop], f"{POP_LABEL[pop]} (N={_n(t, sym, pop):,})")
            be = hl.loc[pop, "breakeven"] if pop in hl.index else None
            if isinstance(be, str):
                x = d.loc[d["horizon"] == be, "horizon_ns"]
                if len(x):
                    ax.axvline(int(x.iloc[0]), color=POP_COLOR[pop], linewidth=0.8, linestyle=":")
            hs = hl.loc[pop, "half_spread"] if pop in hl.index else np.nan
            if np.isfinite(hs):
                ax.axhline(-hs, color=POP_COLOR[pop], linewidth=0.8, linestyle="-.")
        _log_axis(ax, t["curves"]["horizon_ns"])
        ax.set_title(sym)
        ax.set_ylabel("adverse (bps of mid0; + = favorable)")
        ax.legend(loc="lower left")
    cap = (f"Headline markout curves: mean adverse(h), {HEADLINE}; real maker fills at their own fill times. Bands: "
           f"95 % block bootstrap (D14). Dash-dot lines: minus each population's mean half-spread (where net = 0 "
           f"before fees). Dotted verticals: break-even horizon (first horizon with mean net < 0, fee "
           f"{CONFIG.fee_bps:g} bps).")
    return fig, cap


def fig_pnl_split(t):
    syms = _symbols(t)
    ps = t["pnl_split"]
    fig, axes = _grid(len(syms), 7, 4.6)
    parts = [("spread_captured", "#257de0"), ("adverse", "#ec4647"), ("fee", "#9c9c9c")]
    for ax, sym in zip(axes, syms):
        d = ps[ps["symbol"] == sym]
        labels, xs, x = [], [], 0
        for pop in ("queue_aware", "naive", "maker"):
            x_start = x
            for h in d["horizon"].unique():
                g = d[(d["population"] == pop) & (d["horizon"] == h)].set_index("part")
                pos, neg = 0.0, 0.0
                for part, col in parts:
                    v = g.loc[part, "value"]
                    base = pos if v >= 0 else neg
                    ax.bar(x, v, bottom=base, color=col, width=0.8, edgecolor=SURFACE, linewidth=1,
                           label=part if x == 0 else None)
                    pos, neg = (pos + v, neg) if v >= 0 else (pos, neg + v)
                net = g.loc["net"]
                ax.errorbar(x, net["value"], yerr=[[net["value"] - net["low"]], [net["high"] - net["value"]]],
                            fmt="D", color=INK, markersize=4, label="net (CI)" if x == 0 else None)
                labels.append(h)
                xs.append(x)
                x += 1
            ax.text((x_start + x - 1) / 2, -0.16, POP_LABEL[pop], transform=ax.get_xaxis_transform(), ha="center",
                    va="top", fontsize=8, color=INK)
            x += 0.6
        ax.set_xticks(xs)
        ax.set_xticklabels(labels, fontsize=7)
        ax.axhline(0, color=INK2, linewidth=0.8)
        ax.set_title(sym, pad=24)
        ax.set_ylabel("bps of mid0")
        ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=4, fontsize=7)
        ax.use_sticky_edges = False  # a zero-height fee bar on top of a stack would otherwise pin the y-limit
        ax.autoscale_view()
    cap = (f"PnL split per unit traded ({HEADLINE}): spread captured + adverse selection + fee = net. Diamonds: net "
           f"(after the {CONFIG.fee_bps:g} bps fee) with its 95 % bootstrap CI.")
    return fig, cap


def fig_distribution(t):
    syms = _symbols(t)
    dist = t["distribution"]
    fig, axes = _grid(len(syms))
    styles = {"moved": ":", "against": "--", "toxic": "-"}
    for ax, sym in zip(axes, syms):
        for pop in ("queue_aware", "naive", "maker"):
            for what, ls in styles.items():
                d = dist[(dist["symbol"] == sym) & (dist["population"] == pop) & (dist["what"] == what)]
                d = d.merge(t["curves"][["horizon", "horizon_ns"]].drop_duplicates(), on="horizon")
                ax.plot(d["horizon_ns"], d["value"], color=POP_COLOR[pop], linestyle=ls,
                        label=f"{POP_LABEL[pop]}: {what}")
        _log_axis(ax, t["curves"]["horizon_ns"])
        ax.set_ylim(0, 1)
        ax.set_title(sym)
        ax.set_ylabel("share of fills (volume-weighted)")
        ax.legend(fontsize=6, ncol=3, loc="upper center", bbox_to_anchor=(0.5, -0.22))
    cap = ("Distribution vs horizon: share of fills where the mid moved at all (dotted), moved against the fill "
           "(dashed), and moved against by more than the half-spread at the fill (toxic, solid). " + HEADLINE + ".")
    return fig, cap


def fig_concentration(t):
    syms = _symbols(t)
    lz, cc = t["lorenz"], t["concentration"]
    fig, axes = _grid(len(syms), 5, 4.5)
    for ax, sym in zip(axes, syms):
        for pop in ("queue_aware", "naive", "maker"):
            d = lz[(lz["symbol"] == sym) & (lz["population"] == pop)]
            c = cc[(cc["symbol"] == sym) & (cc["population"] == pop)]
            lab = POP_LABEL[pop]
            if len(c):
                lab += f": 50 % from {c['share_of_fills_for_50pct'].iloc[0]:.1%}, 80 % from {c['share_of_fills_for_80pct'].iloc[0]:.1%}"
            ax.plot(d["fill_share"], d["cost_share"], color=POP_COLOR[pop], label=lab)
        ax.plot([0, 1], [0, 1], color=INK2, linewidth=0.8, linestyle=":")
        for y in (0.5, 0.8):
            ax.axhline(y, color=GRID, linewidth=1)
        ax.set_xlabel("share of fills (worst first)")
        ax.set_ylabel("share of adverse-selection cost")
        ax.set_title(sym)
        ax.legend(fontsize=7, loc="lower right")
    cap = (f"Concentration of adverse-selection cost at 1 s: fills sorted by cost (max(0, -adverse) x qty), worst "
           f"first. {HEADLINE}.")
    return fig, cap


def _conditional(t, table: str, population: str, title: str, variant: str = "adverse"):
    cond = t[table]
    cond = cond[cond["variant"] == variant]
    syms = _symbols(t)
    splits = list(dict.fromkeys(cond["split"])) if len(cond) else []
    ncol = min(4, max(len(splits), 1))
    per = -(-max(len(splits), 1) // ncol)  # rows per symbol
    fig, axes = plt.subplots(len(syms) * per, ncol, figsize=(4.2 * ncol, 3.2 * len(syms) * per), squeeze=False,
                             sharey="row")
    thin = []
    for i, sym in enumerate(syms):
        for j, split in enumerate(splits):
            ax = axes[i * per + j // ncol][j % ncol]
            d = cond[(cond["symbol"] == sym) & (cond["split"] == split)]
            for k, (bucket, g) in enumerate(sorted(d.groupby("bucket"), key=lambda kv: _bucket_order(kv[0]))):
                n = int(g["n"].max())
                _band(ax, g, BUCKETS[k % 3], f"{bucket} (N={n:,})")
                if g["thin"].astype(bool).any():
                    thin.append(f"{sym} {split}={bucket}")
            _log_axis(ax, cond["horizon_ns"])
            ax.set_title(f"{sym}: {split}", fontsize=8)
            ax.legend(fontsize=6, loc="lower left")
            ax.tick_params(labelsize=6)
        for j in range(len(splits), per * ncol):
            axes[i * per + j // ncol][j % ncol].set_visible(False)
    cap = (f"{title}: {variant}(h) by bucket, {population}, volume-weighted, mid reference. Terciles are within the "
           f"symbol. Dashed: thin bucket.")
    if thin:
        cap += " Thin: " + ", ".join(thin) + "."
    return fig, cap


def fig_conditional_sim_net(t):
    return _conditional(t, "conditional_sim", f"queue-aware simulated fills, {LATENCY_NS // MS} ms latency",
                        f"Conditional net PnL (simulated, fee {CONFIG.fee_bps:g} bps; below zero = losing)", "net")


def fig_conditional_maker_net(t):
    return _conditional(t, "conditional_maker", "real maker fills",
                        f"Conditional net PnL (real makers, fee {CONFIG.fee_bps:g} bps; below zero = losing)", "net")


def fig_hour_of_day(t):
    syms = _symbols(t)
    d = t["hour_of_day"]
    pops = ("queue_aware", "naive", "maker")
    fig, axes = plt.subplots(len(syms), 2, figsize=(12, 3.6 * len(syms)), squeeze=False, sharey="row")
    for i, sym in enumerate(syms):
        for j, part in enumerate(("adverse", "net")):
            ax = axes[i][j]
            for k, pop in enumerate(pops):
                g = d[(d["symbol"] == sym) & (d["population"] == pop) & (d["part"] == part)].sort_values("hour_utc")
                x = g["hour_utc"] + (k - 1) * 0.2
                ax.errorbar(x, g["value"], yerr=[g["value"] - g["low"], g["high"] - g["value"]], fmt="none",
                            ecolor=POP_COLOR[pop], linewidth=1)
                thin = g["thin"].astype(bool).to_numpy()
                ax.scatter(x, g["value"], s=18, edgecolors=POP_COLOR[pop],
                           facecolors=np.where(thin, SURFACE, POP_COLOR[pop]), label=POP_LABEL[pop], zorder=3)
            ax.axhline(0, color=INK2, linewidth=0.8)
            ax.set_xticks(range(0, 24, 2))
            ax.set_xlim(-0.6, 23.6)
            ax.set_xlabel("hour of fill (UTC)")
            ax.set_ylabel("bps of mid0")
            ax.set_title(f"{sym}: {part} at 1 s")
            ax.legend(fontsize=7)
    cap = (f"Hour of day: mean adverse and net at 1 s by UTC hour of the fill, {HEADLINE}, with 95 % block-bootstrap "
           f"intervals. Hollow markers are thin (D14); their intervals are not reliable. {int(d['thin'].sum())} of "
           f"{len(d)} points are thin.")
    return fig, cap


def _bucket_order(b) -> tuple:
    order = ["level", "intercept", "cross_arrival", "low", "mid", "high", "front", "2-5", "6+", "first_hit", "last_hit", "best", "deeper", "cleared",
             "not_cleared", "full", "partial", "1 tick", ">1 tick", "bid", "ask"]
    return (order.index(b) if b in order else len(order), str(b))


def fig_conditional_sim(t):
    return _conditional(t, "conditional_sim", f"queue-aware simulated fills, {LATENCY_NS // MS} ms latency",
                        "Conditional curves (simulated)")


def fig_conditional_maker(t):
    return _conditional(t, "conditional_maker", "real maker fills", "Conditional curves (real makers)")


def fig_qa_vs_naive(t):
    syms = _symbols(t)
    fig, axes = plt.subplots(2, len(syms), figsize=(6 * len(syms), 7), squeeze=False)
    fr, df = t["fill_rates"], t["differences"]
    for j, sym in enumerate(syms):
        ax = axes[0][j]
        d = fr[fr["symbol"] == sym]
        lat = sorted(d["latency_ms"].unique())
        for k, mode in enumerate(("queue_aware", "naive")):
            g = d[d["population"] == mode].set_index("latency_ms").reindex(lat)
            x = np.arange(len(lat)) + (k - 0.5) * 0.38
            ax.bar(x, g["value"], width=0.36, color=POP_COLOR[mode], label=POP_LABEL[mode], edgecolor=SURFACE)
            ax.errorbar(x, g["value"], yerr=[g["value"] - g["low"], g["high"] - g["value"]], fmt="none", color=INK)
        ax.set_xticks(range(len(lat)))
        ax.set_xticklabels([f"{v} ms" for v in lat])
        ax.set_ylabel("fill rate (orders with any fill)")
        ax.set_title(f"{sym}: fill rates on the same placements", pad=22)
        ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2, fontsize=7)
        ax = axes[1][j]
        g = df[(df["symbol"] == sym) & (df["a"] == "queue_aware") & (df["b"] == "naive")]
        _band(ax, g, POP_COLOR["queue_aware"], "queue-aware minus naive")
        _log_axis(ax, df["horizon_ns"])
        ax.set_ylabel("difference in mean adverse (bps)")
        ax.set_title(f"{sym}: markout difference")
        ax.legend(loc="lower left")
    cap = (f"Queue-aware vs naive on identical placements: fill rates per latency (95 % CIs over 5-minute blocks) and "
           f"the difference in volume-weighted mean adverse(h) at {LATENCY_NS // MS} ms with a joint block-bootstrap CI. "
           "A negative difference means the naive model understates adverse selection.")
    return fig, cap


def fig_sim_vs_real(t):
    syms = _symbols(t)
    sv = t["sim_vs_real"]
    who_pop = {"simulated_queue_aware": "queue_aware", "real_joined_best": "maker_joined_best"}
    fig, grid = plt.subplots(len(syms), 4, figsize=(19, 4.2 * len(syms)), squeeze=False,
                             gridspec_kw={"width_ratios": [1, 1, 2, 2]})
    for j, sym in enumerate(syms):
        g = sv[sv["symbol"] == sym] if len(sv) else sv
        for ax, col, ylabel, fmt in ((grid[j][0], "fill_prob", "P(fill within the 60 s timeout)", "{:.1%}"),
                                     (grid[j][1], "median_time_to_fill_s", "median time to first fill (s)",
                                      "{:.1f} s")):
            for k, r in enumerate(g.to_dict("records")):
                v = r[col]
                if v is None or not np.isfinite(v):
                    continue
                pop = who_pop.get(r["who"], "maker")
                ax.bar(k, v, width=0.7, color=POP_COLOR[pop], edgecolor=SURFACE)
                ax.text(k, v, fmt.format(v), ha="center", va="bottom", fontsize=7, color=INK)
            ax.set_xticks(range(len(g)))
            ax.set_xticklabels([POP_LABEL[who_pop.get(w, "maker")].replace(", ", ",\n") for w in g["who"]], fontsize=7)
            ax.set_ylabel(ylabel, fontsize=8)
            ax.set_title(f"{sym}: orders", fontsize=9)
            ax.margins(y=0.15)
        axes = grid[j][2:]
        ax = axes[0]
        for pop in ("queue_aware", "maker_joined_best", "maker"):
            _band(ax, _curve(t, sym, pop), POP_COLOR[pop], f"{POP_LABEL[pop]} (N={_n_any(t, sym, pop):,})")
        _log_axis(ax, t["curves"]["horizon_ns"])
        ax.set_title(f"{sym}: markouts")
        ax.set_ylabel("adverse (bps)")
        ax.legend(fontsize=7, loc="lower left")
        ax = axes[1]
        df = t["differences"]
        for b, col in (("maker", POP_COLOR["maker"]), ("maker_joined_best", POP_COLOR["maker_joined_best"])):
            g = df[(df["symbol"] == sym) & (df["a"] == "queue_aware") & (df["b"] == b)]
            _band(ax, g, col, f"queue-aware minus {POP_LABEL[b]}")
        _log_axis(ax, df["horizon_ns"])
        ax.set_title(f"{sym}: simulated minus real")
        ax.legend(fontsize=7, loc="lower left")
    rows = "; ".join(f"{r.symbol} {r.who}: {r.orders:,} orders, P(fill within {r.window_s} s) {_fmt(r.fill_prob, '.1%')}, median "
                     f"time-to-fill {_fmt(r.median_time_to_fill_s, '.1f')} s" for r in sv.itertuples(index=False)) \
        if len(sv) else ""
    cap = ("Simulated vs real: queue-aware simulated fills against real orders that joined the back of the best level "
           "as new orders (not present at start, not a refill, no old timestamp), and against all real maker fills "
           "(the gap estimates the value of real makers' cancel skill). Volume-weighted, mid reference. " + rows + ".")
    return fig, cap


def _n_any(t, sym, pop) -> int:
    c = _curve(t, sym, pop)
    return int(c["n"].max()) if len(c) else 0


def _fmt(v, f) -> str:
    return "-" if v is None or (isinstance(v, float) and not np.isfinite(v)) else format(v, f)


def fig_fills_vs_cancels(t):
    syms = _symbols(t)
    fig, axes = _grid(len(syms))
    for ax, sym in zip(axes, syms):
        for pop in ("maker", "cancels"):
            _band(ax, _curve(t, sym, pop), POP_COLOR[pop], f"{POP_LABEL[pop]} (N={_n_any(t, sym, pop):,})")
        _log_axis(ax, t["curves"]["horizon_ns"])
        ax.set_title(sym)
        ax.set_ylabel("adverse (bps; + = favorable to the resting order)")
        ax.legend(loc="lower left")
    cap = ("Fills vs cancels: markouts after real maker fills and after real cancels at the best price (the cancelled "
           "order marked as if it had filled at its price at the cancel time). Volume-weighted, mid reference.")
    return fig, cap


def fig_latency(t):
    syms = _symbols(t)
    fig, grid = plt.subplots(2, len(syms), figsize=(6 * len(syms), 7.5), squeeze=False,
                             gridspec_kw={"height_ratios": [3, 2]})
    lats = sorted({p for p in t["curves"]["population"] if p.startswith("queue_aware_")},
                  key=lambda p: int(p.split("_")[-1][:-2]))
    for i, sym in enumerate(syms):
        ax, dax = grid[0][i], grid[1][i]
        base = _curve(t, sym, lats[0]).set_index("horizon_ns")["value"] if lats else None
        for k, pop in enumerate(lats):
            c = _curve(t, sym, pop)
            _band(ax, c, SEQ_BLUE[k % 4], f"{pop.split('_')[-1]} (N={_n_any(t, sym, pop):,})")
            if k:
                d = c.set_index("horizon_ns")["value"] - base
                dax.plot(d.index, d.values, color=SEQ_BLUE[k % 4], marker="o", markersize=3,
                         label=f"{pop.split('_')[-1]} minus {lats[0].split('_')[-1]}")
        _log_axis(ax, t["curves"]["horizon_ns"])
        _log_axis(dax, t["curves"]["horizon_ns"])
        ax.set_title(sym)
        ax.set_ylabel("adverse (bps)")
        ax.legend(loc="lower left", title="latency")
        dax.set_ylabel("difference (bps)")
        dax.set_title(f"{sym}: difference from the shortest latency", fontsize=9)
        dax.legend(loc="lower left", fontsize=7)
    cap = ("Latency sensitivity: queue-aware simulated fills (cross_fills), volume-weighted, mid reference. Top: the "
           "curves with 95 % bootstrap bands (they overlap almost exactly). Bottom: each latency's mean minus the "
           "0 ms mean (point estimates).")
    return fig, cap


def fig_robustness(t):
    syms = _symbols(t)
    fig, axes = plt.subplots(2, len(syms), figsize=(6 * len(syms), 7.5), squeeze=False)
    variants = [("queue_aware", "adverse", "volume", "headline (mid, cross_fills)", "#257de0"),
                ("queue_aware", "microprice", "volume", "microprice reference", "#00b894"),
                ("queue_aware", "drift_adjusted", "volume", "drift-adjusted", "#6a4ce2"),
                ("queue_aware", "mid_with_order", "volume", "mid with our order", "#f2a600"),
                ("stop", "adverse", "volume", "stop settlement rule", "#ec4647")]
    for j, sym in enumerate(syms):
        ax = axes[0][j]
        for pop, var, w, lab, col in variants:
            _band(ax, _curve(t, sym, pop, var, w), col, lab)
        _log_axis(ax, t["curves"]["horizon_ns"])
        ax.set_title(f"{sym}: queue-aware headline under alternatives")
        ax.set_ylabel("adverse (bps)")
        ax.legend(fontsize=7, loc="lower left")
        ax = axes[1][j]
        for w, col in (("volume", "#00b894"), ("per_fill", "#257de0"), ("per_event", "#f47230")):
            _band(ax, _curve(t, sym, "maker", "adverse", w), col, f"real makers, {w.replace('_', '-')} weighting")
        _log_axis(ax, t["curves"]["horizon_ns"])
        ax.set_title(f"{sym}: weighting (real makers)")
        ax.set_ylabel("adverse (bps)")
        ax.legend(fontsize=7, loc="lower left")
    cap = (f"Robustness: the headline queue-aware curve ({LATENCY_NS // MS} ms) with microprice reference, drift "
           "adjustment (minus the placebo mean at the same horizon and side), the mid including our order, and the "
           "stop settlement rule; real maker fills weighted per fill, by volume, and per aggressive event.")
    return fig, cap


def fig_shadow(t):
    sh, l2 = t["shadow"], t["l2_estimators"]
    syms = sorted(sh["symbol"].unique()) if len(sh) else []
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    ax = axes[0]
    rows = sh[sh["with_fills"] > 0] if len(sh) else sh
    labels = [f"{r.symbol}\n{r.bucket}" for r in rows.itertuples()]
    x = np.arange(len(rows))
    ax.bar(x - 0.2, rows["fill_time_agreement"], width=0.38, color="#257de0", label="fill time", edgecolor=SURFACE)
    ax.bar(x + 0.2, rows["fill_qty_agreement"], width=0.38, color="#00b894", label="fill qty", edgecolor=SURFACE)
    ax.axhline(0.99, color="#ec4647", linewidth=1, linestyle="--", label="gate 99 %")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=7)
    ax.set_ylim(min(0.9, float(np.nanmin(rows["fill_time_agreement"])) - 0.02) if len(rows) else 0.9, 1.005)
    ax.set_title("Shadow orders: queue-aware model vs the real order's fills", pad=26)
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=3, fontsize=7)
    ax = axes[1]
    rules = list(dict.fromkeys(l2["rule"])) if len(l2) else []
    for k, rule in enumerate(rules):
        g = l2[l2["rule"] == rule].set_index("symbol").reindex(syms)
        ax.bar(np.arange(len(syms)) + (k - 1) * 0.27, g["fill_prob_error"], width=0.25, color=BUCKETS[k % 3],
               label={"front": "L2, cancels from the front", "back": "L2, cancels from the back",
                      "prorata": "L2, cancels pro rata"}.get(rule, f"L2, {rule}"), edgecolor=SURFACE)
    ax.axhline(0, color=INK2, linewidth=0.8)
    ax.set_xticks(range(len(syms)))
    ax.set_xticklabels(syms)
    ax.set_ylabel("P(fill) estimated minus true")
    ax.set_title("L2-only queue estimators")
    ax.legend(fontsize=7)
    n = int(sh["n"].sum()) if len(sh) else 0
    cap = (f"Shadow validation over {n:,} real orders that joined the best level: agreement of the queue-aware "
           "model's first fill time and filled quantity with the real order's, per order outcome; and the fill-"
           "probability error of L2-only estimators under each cancel-position assumption.")
    return fig, cap


QA, NV, MK = "queue_aware", "naive", "maker"
FIGURES = [("01_headline_curves", fig_headline, (QA, NV, MK)), ("02_pnl_split", fig_pnl_split, (QA, NV, MK)),
           ("03_distribution", fig_distribution, (QA, NV, MK)), ("04_concentration", fig_concentration, (QA, NV, MK)),
           ("05_conditional_sim", fig_conditional_sim, (QA,)), ("06_conditional_maker", fig_conditional_maker, (MK,)),
           ("07_queue_aware_vs_naive", fig_qa_vs_naive, (QA, NV)),
           ("08_sim_vs_real", fig_sim_vs_real, (QA, "maker_joined_best", MK)),
           ("09_fills_vs_cancels", fig_fills_vs_cancels, (MK, "cancels")),
           ("10_latency", fig_latency, tuple(f"queue_aware_{x // MS}ms" for x in LATENCY_SWEEP_NS)),
           ("11_robustness", fig_robustness, (QA, "stop", MK)), ("12_shadow", fig_shadow, ()),
           ("13_conditional_sim_net", fig_conditional_sim_net, (QA,)),
           ("14_conditional_maker_net", fig_conditional_maker_net, (MK,)),
           ("15_hour_of_day", fig_hour_of_day, (QA, NV, MK))]


def n_line(t, pops) -> str:
    """'N (fills): BTC/USD queue-aware 12,345, ...' from the curve table (adverse, volume-weighted, max over h)."""
    c = t["curves"]
    c = c[(c["variant"] == "adverse") & (c["weighting"] == "volume") & c["population"].isin(pops)]
    n = c.groupby(["symbol", "population"])["n"].max()
    return "N (fills with a markout at the shortest horizon): " + "; ".join(
        f"{s} {POP_LABEL.get(p, p.replace('_', ' '))} {int(v):,}" for (s, p), v in n.items()) + "."


def draw_all(t: dict, out_dir) -> dict[str, str]:
    """Write every figure as PNG into out_dir; return {name: caption} (each caption ends with its N)."""
    caps = {}
    for name, fn, pops in FIGURES:
        fig, cap = fn(t)
        fig.tight_layout()
        fig.savefig(f"{out_dir}/{name}.png", dpi=130, metadata={"Software": None})
        plt.close(fig)
        caps[name] = cap + (" " + n_line(t, pops) if pops else "")
    return caps
