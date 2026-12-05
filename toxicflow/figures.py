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

from toxicflow import study  # noqa: E402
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


N_DEF = "N (fills with a markout at the shortest horizon; the N in every legend)"


def n_fills(t, sym, pop) -> int:
    """N as every legend and caption gives it: fills with a markout at the shortest horizon (the largest n on the
    population's adverse curve; longer horizons drop fills whose window leaves valid data, tables/drops.csv)."""
    c = _curve(t, sym, pop)
    return int(c["n"].max()) if len(c) else 0


def _be_label(r) -> str:
    if r is None:
        return ""
    if r["breakeven"] == study.NO_BREAKEVEN:
        return f"; {study.NO_BREAKEVEN}"
    return f"; break-even {r['breakeven']}" if r["breakeven"] else "; net >= 0 at every horizon"


def fig_headline(t):
    syms = _symbols(t)
    fig, axes = _grid(len(syms), 6.5, 4.6)
    be = t["breakeven"].set_index(["symbol", "population", "weighting"])
    for ax, sym in zip(axes, syms):
        for pop in study.MAIN:
            w = study.FIGURE_WEIGHTING[pop]
            d = _curve(t, sym, pop, weighting=w)
            r = be.loc[(sym, pop, w)] if (sym, pop, w) in be.index else None
            _band(ax, d, POP_COLOR[pop], f"{POP_LABEL[pop]}, {w.replace('_', '-')} (N={n_fills(t, sym, pop):,})"
                  + _be_label(r))
            if r is None or not np.isfinite(r["adverse_at_net_zero"]):
                continue  # mean spread captured <= fee: net is already negative at the fill
            ax.axhline(r["adverse_at_net_zero"], color=POP_COLOR[pop], linewidth=0.8, linestyle="-.")
            if r["breakeven_ns"] is not None and np.isfinite(r["breakeven_ns"]):
                ax.axvline(int(r["breakeven_ns"]), color=POP_COLOR[pop], linewidth=0.8, linestyle=":")
        _log_axis(ax, t["curves"]["horizon_ns"])
        ax.set_title(sym)
        ax.set_ylabel("adverse (bps of mid0; + = favorable)")
        ax.legend(loc="lower left", fontsize=7)
    cap = (f"Headline markout curves: mean adverse(h), mid reference (D5). Simulated fills ({LATENCY_NS // MS} ms "
           "latency) volume-weighted; real maker fills weighted per fill, at their own fill times (figure 11 has "
           "them volume-weighted). Bands: 95 % block bootstrap (D14). Dash-dot lines: fee minus the population's "
           "mean spread captured (the PnL-split value in the curve's weighting), the adverse level at which mean "
           f"net = 0 (fee {CONFIG.fee_bps:g} bps); a curve below its line has negative mean net. Dotted verticals: "
           "break-even horizon, the first horizon with mean net < 0. A population whose mean spread captured is "
           f"<= the fee has neither and is labeled \"{study.NO_BREAKEVEN}\": its pre-fill reference (mid0) already "
           "sits beyond our price (figure 13). Longer horizons average only fills with a markout there.")
    return fig, cap


def fig_pnl_split(t):
    syms = _symbols(t)
    ps = t["pnl_split"]
    fig, axes = _grid(len(syms), 7, 4.6)
    parts = [("spread_captured", "#257de0"), ("adverse", "#ec4647"), ("fee", "#9c9c9c")]
    for ax, sym in zip(axes, syms):
        d = ps[(ps["symbol"] == sym) & (ps["weighting"] == "volume")]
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


def _conditional(t, table: str, population: str, title: str):
    cond = t[table]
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
    cap = (f"{title}: adverse(h) by bucket, {population}, volume-weighted, mid reference. Terciles are within the "
           f"symbol. Dashed: thin bucket.")
    if thin:
        cap += " Thin: " + ", ".join(thin) + "."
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
            _band(ax, _curve(t, sym, pop), POP_COLOR[pop], f"{POP_LABEL[pop]} (N={n_fills(t, sym, pop):,})")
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


def _fmt(v, f) -> str:
    return "-" if v is None or (isinstance(v, float) and not np.isfinite(v)) else format(v, f)


def fig_fills_vs_cancels(t):
    syms = _symbols(t)
    fig, axes = _grid(len(syms))
    for ax, sym in zip(axes, syms):
        for pop in ("maker", "cancels"):
            _band(ax, _curve(t, sym, pop), POP_COLOR[pop], f"{POP_LABEL[pop]} (N={n_fills(t, sym, pop):,})")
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
            _band(ax, c, SEQ_BLUE[k % 4], f"{pop.split('_')[-1]} (N={n_fills(t, sym, pop):,})")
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


def fig_spread_at_fill(t):
    syms = _symbols(t)
    sa, su = t["spread_at_fill"], t["spread_at_fill_summary"].set_index(["symbol", "population"])
    fig, axes = _grid(len(syms), 6.5, 4.2, sharey=True)
    labels = [lab for _, _, lab in study.SPREAD_BUCKETS]
    x = np.arange(len(labels))
    for ax, sym in zip(axes, syms):
        for k, pop in enumerate(study.MAIN):
            g = sa[(sa["symbol"] == sym) & (sa["population"] == pop)].set_index("spread_ticks").reindex(labels)
            r = su.loc[(sym, pop)]
            ax.bar(x + (k - 1) * 0.27, g["share"], width=0.25, color=POP_COLOR[pop], edgecolor=SURFACE,
                   label=f"{POP_LABEL[pop]} (N={n_fills(t, sym, pop):,}; median {r['median_spread_ticks']:g} tick{'' if r['median_spread_ticks'] == 1 else 's'}; "
                         f"inside best {r['inside_per_fill']:.0%})")
        ax.set_xticks(x)
        ax.set_xticklabels(labels)
        ax.set_xlabel("quoted spread in the pre-fill book (ticks)")
        ax.set_ylabel("share of fills")
        ax.set_title(sym, pad=40)
        ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), fontsize=7)
    rows = "; ".join(f"{s} {r['inside_per_fill']:.1%} of fills [{r['inside_per_fill_low']:.1%}, "
                     f"{r['inside_per_fill_high']:.1%}], {r['inside_volume']:.1%} of volume"
                     for (s, p), r in su.iterrows() if p == "queue_aware")
    cap = ("Quoted spread at the fill: ask minus bid in the book mid0 is taken from (D5: before the fill's message; "
           "before the print for naive fills), in ticks; each fill weighted equally. 'Inside best': our price was "
           "better than the recorded best on our side, so our simulated order was alone at a level the real book "
           f"had left. Queue-aware fills inside the best: {rows} (95 % block bootstrap); these are exactly the "
           "`intercept` and `cross_arrival` fills. Their pre-fill book is wide because the real queue at our price "
           "is gone, so mid0 sits beyond our price and spread captured is negative (figures 1-2).")
    return fig, cap


def fig_shadow(t):
    sh, l2 = t["shadow"], t["l2_estimators"]
    syms = sorted(sh["symbol"].unique()) if len(sh) else []
    fig, axes = plt.subplots(1, 2, figsize=(14, 4.8), gridspec_kw={"width_ratios": [2.2, 1]})
    ax = axes[0]
    order = {"filled": 0, "partial": 1, "canceled": 2, "resting": 3}
    rows = sh.sort_values(["symbol", "bucket"], key=lambda c: c.map(order) if c.name == "bucket" else c) \
        if len(sh) else sh
    has_ctrl = "control_n" in rows
    lows = []
    for i, r in enumerate(rows.itertuples()):
        filled = r.with_fills > 0
        if filled:
            vals = [("fill time (same µs)", r.fill_time_agreement, "#257de0"),
                    ("fill qty", r.fill_qty_agreement, "#00b894")]
            ctrl = getattr(r, "control_fill_time_agreement", None) if has_ctrl else None
            note = f"N={r.n:,}\n{r.fill_time_disagreements:,} time / {r.fill_qty_disagreements:,} qty\ndisagree"
        else:
            vals = [("predicted no fill", r.predicted_no_fill, "#6a4ce2")]
            ctrl = getattr(r, "control_predicted_no_fill", None) if has_ctrl else None
            note = f"N={r.n:,}\n{r.false_fills_on_unfilled:,} false\nfills"
        if has_ctrl:
            vals.append(("negative control (wrong tracker)", ctrl, "#9c9c9c"))
        w = 0.8 / len(vals)
        for k, (lab, v, col) in enumerate(vals):
            if v is None or not np.isfinite(v):
                continue
            lows.append(v)
            ax.bar(i - 0.4 + w * (k + 0.5), v, width=w * 0.92, color=col, edgecolor=SURFACE,
                   hatch="//" if col == "#9c9c9c" else None, label=lab if lab not in ax.get_legend_handles_labels()[1] else None)
        ax.text(i, 1.003, note, ha="center", va="bottom", fontsize=6.5, color=INK)
    ax.set_xticks(range(len(rows)))
    ax.set_xticklabels([f"{r.symbol}\n{r.bucket}" for r in rows.itertuples()], fontsize=7)
    ax.axhline(0.99, color="#ec4647", linewidth=1, linestyle="--", label="gate 99 %")
    lo = min(lows) if lows else 0.9
    ax.set_ylim(max(0.0, lo - 0.03), 1.06)
    ax.set_ylabel("share of orders")
    ax.set_title("Blind shadow orders: model vs the real order (bars), wrong tracker (hatched)", pad=8)
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, -0.24), ncol=5, fontsize=7)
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
    cap = (f"Shadow validation over {n:,} real orders that joined the best level as new orders, tracked BLIND (D40): "
           "the tracker never sees the order's own events and infers fills from raw trade prints and the queue ahead "
           "only; the truth is the order's own reductions labeled by the trade matcher. Per symbol and outcome bucket "
           "(N above each group, with the exact number of disagreements): for orders with a real fill, the share "
           "whose predicted first fill is in the same exchange microsecond (trade prints are stamped to the µs) and "
           "whose filled quantity matches; for cancelled and still-resting orders, the share with no predicted fill "
           "before the order left. Hatched: the same test with a deliberately wrong tracker (cancels behind the order "
           "move it forward); it must fall. Right: fill-probability error of L2-only estimators under each "
           "cancel-position assumption (each fill weighted equally).")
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
           ("13_spread_at_fill", fig_spread_at_fill, (QA, NV, MK))]


def n_line(t, pops) -> str:
    """'N (fills with a markout at the shortest horizon): BTC/USD queue-aware 12,345, ...' (n_fills, as legends)."""
    return f"{N_DEF}: " + "; ".join(
        f"{s} {POP_LABEL.get(p, p.replace('_', ' '))} {n_fills(t, s, p):,}"
        for s in _symbols(t) for p in pops if n_fills(t, s, p)) + "."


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
