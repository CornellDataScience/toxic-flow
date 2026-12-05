"""The whole pipeline, raw data to markout report, in one command (M10).

    python scripts/make_markout_report.py [--force] [--symbols BTC/USD ETH/USD]      (or: make report)

Stages, each skipped when its output directory's provenance matches its config, inputs and code (D37), unless
--force rebuilds it:

    validity    data/derived/validity/      valid intervals (D2-D4)
    eventlog    data/derived/eventlog/      the event log BookQuery reads (BookQuery has no cache of its own:
                                            it loads the event log tables, D36)
    shadow      data/derived/shadow/        shadow-order validation (M6)
    sim         data/sim/<run_id>/          queue-aware and naive fills, every latency (M7)
    makers      data/derived/makers/        the real maker population (M9)
    markouts    data/derived/markouts/      markouts on every population, placebo, checks (M8)
    report      data/reports/<run_id>/      study tables (tables/*.csv), figures/*.png, report.md

The report stage computes every number from the saved tables (toxicflow.study) and draws every figure from those
numbers (toxicflow.figures). No live API is called; data/raw/ is only read.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e
sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_event_log
import build_makers
import markouts
import shadow_validation
import simulate
import valid_intervals
from toxicflow import figures, study
from toxicflow.conventions import CONFIG, HORIZONS_NS, LATENCY_NS, LATENCY_SWEEP_NS, MS, S, SYMBOLS, TIMEOUT_NS
from toxicflow.kraken.config import DATA_DIR
from toxicflow.provenance import REPO, is_current, write_provenance

STAGE = "report"
REPORTS = DATA_DIR / "reports"


def inputs_for(sim_dir: Path) -> study.Inputs:
    return study.Inputs(markouts_dir=markouts.DEFAULT_OUT, sim_dir=sim_dir, makers_dir=build_makers.DEFAULT_OUT,
                        shadow_dir=shadow_validation.DEFAULT_OUT, validity_dir=valid_intervals.DEFAULT_OUT,
                        eventlog_dir=build_event_log.DEFAULT_OUT)


def run_stages(l3, pub, symbols, force: bool) -> dict:
    """Every upstream stage in order; each one reuses its output when provenance matches (and force is off)."""
    times = {}
    for name, fn in (("validity", lambda: valid_intervals.run(l3, pub, valid_intervals.DEFAULT_OUT, symbols, force=force)),
                     ("eventlog", lambda: build_event_log.run(l3, pub, symbols=symbols, force=force)),
                     ("shadow", lambda: shadow_validation.run(l3, pub, symbols=symbols, force=force)),
                     ("sim", lambda: simulate.run(l3, pub, symbols=symbols, force=force)),
                     ("makers", lambda: build_makers.run(l3, pub, symbols=symbols, force=force)),
                     ("markouts", lambda: markouts.run(l3, pub, symbols=symbols, force=force))):
        t0 = time.time()
        fn()
        times[name] = round(time.time() - t0)
    return times


def tables_hash(tables: dict[str, pd.DataFrame]) -> str:
    h = hashlib.sha256()
    for k in sorted(tables):
        h.update(k.encode())
        h.update(tables[k].to_csv(index=False, float_format="%.10g").encode())
    return h.hexdigest()


def write_tables(tables: dict[str, pd.DataFrame], out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    for k, df in tables.items():
        df.to_csv(out / f"{k}.csv", index=False, float_format="%.10g")


# ---- report.md ---------------------------------------------------------------------------------------------


def _ci(v, lo, hi, f=".2f") -> str:
    if v is None or not np.isfinite(v):
        return "-"
    if lo is None or not np.isfinite(lo):
        return format(v, f)
    return f"{v:{f}} [{lo:{f}}, {hi:{f}}]"


def _md(df: pd.DataFrame) -> str:
    if df.empty:
        return "(none)\n"
    cols = list(df.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for r in df.itertuples(index=False):
        lines.append("| " + " | ".join("-" if v is None or (isinstance(v, float) and not np.isfinite(v)) else
                                       (f"{v:,}" if isinstance(v, (int, np.integer)) else
                                        (f"{v:.4g}" if isinstance(v, float) else str(v))) for v in r) + " |")
    return "\n".join(lines) + "\n"


def headline_table(t) -> pd.DataFrame:
    rows = []
    for r in t["headline"].to_dict("records"):
        if r["population"] not in study.MAIN:
            continue
        row = {"symbol": r["symbol"], "population": figures.POP_LABEL[r["population"]], "fills": r["fills"],
               "half-spread (bps)": _ci(r["half_spread"], r["half_spread_low"], r["half_spread_high"])}
        for h in study.HEADLINE_HORIZONS:
            row[f"adverse {h}"] = _ci(r[f"adverse_{h}"], r[f"adverse_{h}_low"], r[f"adverse_{h}_high"])
        for h in study.HEADLINE_HORIZONS:
            row[f"net {h}"] = _ci(r[f"net_{h}"], r[f"net_{h}_low"], r[f"net_{h}_high"])
        row["break-even"] = r["breakeven"] or "net >= 0 at every horizon"
        tk = f"toxic_{study.TOXIC_H}"
        row[f"toxic share {study.TOXIC_H}"] = _ci(r[tk], r[f"{tk}_low"], r[f"{tk}_high"], ".1%")
        row["thin"] = "yes" if r["thin"] else ""
        rows.append(row)
    return pd.DataFrame(rows)


def spread_table(t) -> pd.DataFrame:
    rows = []
    for r in t["spread_at_fill_summary"].to_dict("records"):
        rows.append({"symbol": r["symbol"], "population": figures.POP_LABEL[r["population"]], "fills": r["fills"],
                     "median spread (ticks)": f"{r['median_spread_ticks']:g}",
                     "p90 spread (ticks)": f"{r['p90_spread_ticks']:g}", "1 tick": f"{r['share_1_tick']:.1%}",
                     "inside best (fills)": _ci(r["inside_per_fill"], r["inside_per_fill_low"],
                                                r["inside_per_fill_high"], ".1%"),
                     "inside best (volume)": _ci(r["inside_volume"], r["inside_volume_low"], r["inside_volume_high"],
                                                 ".1%"),
                     "at best": f"{r['share_at_best']:.1%}", "behind best": f"{r['share_behind_best']:.1%}"})
    return pd.DataFrame(rows)


def breakeven_table(t) -> pd.DataFrame:
    b = t["breakeven"]
    b = b[b["population"].isin(study.MAIN)]
    return pd.DataFrame([{"symbol": r["symbol"], "population": figures.POP_LABEL[r["population"]],
                          "weighting": r["weighting"].replace("_", "-"),
                          "spread captured (bps)": _ci(r["spread_captured"], r["spread_captured_low"],
                                                       r["spread_captured_high"]),
                          "net at fill (bps)": f"{r['net_at_fill']:.2f}",
                          "break-even": r["breakeven"] or "net >= 0 at every horizon"}
                         for r in b.to_dict("records")])


def shadow_section(rep: dict, t) -> list[str]:
    sh, sm = rep["gate"], rep["summary"]
    ctrl = (rep.get("control") or {}).get("summary", {})
    sel = rep.get("selection", {})
    raw = rep.get("raw_feed") or {}
    rows = []
    rank = {"filled": 0, "partial": 1, "canceled": 2, "resting": 3}
    for r in sorted(t["shadow"].to_dict("records"), key=lambda r: (r["symbol"], rank.get(r["bucket"], 9))):
        filled = r["with_fills"] > 0
        rows.append({"symbol": r["symbol"], "bucket": r["bucket"], "N": r["n"], "with real fill": r["with_fills"],
                     "fill-time disagreements": r["fill_time_disagreements"] if filled else "-",
                     "fill-qty disagreements": r["fill_qty_disagreements"] if filled else "-",
                     "false fills": r["false_fills_on_unfilled"] if not filled else "-",
                     "predicted no fill": f"{r['predicted_no_fill']:.2%}" if not filled else "-",
                     "wrong tracker: disagreements / false fills":
                         f"{r.get('control_fill_time_disagreements', '-')} / {r.get('control_false_fills_on_unfilled', '-')}"})
    excl = ", ".join(f"{k.removeprefix('excluded_').replace('_', ' ')} {v:,}" for k, v in sorted(sel.items())
                     if k.startswith("excluded_"))
    rawtxt = "; ".join(f"{k} fills {sum(v.values()):,}, {v.get('ok', 0):,} line up" for k, v in raw.items())
    return ["## Shadow validation", "",
            "Real orders that joined the best level as new orders, tracked **blind** (D40): the tracker never sees "
            "the order's own events and infers fills from raw trade prints and the queue ahead only. The truth is "
            "the order's own reductions labeled by the trade matcher (D29). An earlier version fed the tracker the "
            "order's own events, so its 100 % agreement was by construction (`scripts/shadow_audit.py` compares both).",
            "",
            f"Gate (>= 99 % first-fill-time agreement, zero qty_ahead divergences, negative control caught): "
            f"**{'PASS' if sh['pass'] else 'FAIL'}**. First fill in the same exchange microsecond (trade prints carry "
            f"µs; L3 items carry ns) on {sh['filled_orders']:,} filled real orders: {sh['fill_time_agreement']:.4%} "
            f"({sh['fill_time_disagreements']:,} disagreement{'' if sh['fill_time_disagreements'] == 1 else 's'}); "
            f"in the same L3 item: {sh['exact_item_agreement']:.2%}. "
            f"Filled quantity: {sh['fill_qty_agreement']:.4%}. False fills on orders never filled: {sh['false_fills']:,}. "
            f"qty_ahead divergences: {sh['ahead_divergences']:,} in {sm['ahead_checks']:,} checks.",
            "",
            "Negative control (a tracker that lets cancels behind the order move it forward): first-fill agreement "
            f"{ctrl.get('fill_time_agreement', float('nan')):.2%} ({ctrl.get('fill_time_disagreements', 0):,} "
            f"disagreements), false fills {ctrl.get('false_fills', 0):,}, qty_ahead divergences "
            f"{ctrl.get('ahead_divergences', 0):,}: caught = {sh['control_detected']}.",
            "",
            f"Excluded before scoring: {excl}; own reduction the matcher could not label (trade feed unhealthy) "
            f"{sm['excluded_ambiguous']:,}. Raw trade feed, read with an independent parser (prints on the order's "
            f"maker side at its price, in the fill's µs or the next, at least the fill's quantity): {rawtxt}.",
            "", _md(pd.DataFrame(rows)),
            f"{len(rep['disagreements'])} disagreements are listed with diagnoses in "
            "`data/derived/shadow/shadow_report.md`.", "", "L2-only estimators:", "", _md(t["l2_estimators"]), ""]


def open_decisions(path: Path = REPO / "DECISIONS.md") -> list[str]:
    return [m.group(1).strip() for m in re.finditer(r"^### (D\d+ \(OPEN\)[^\n]*)", path.read_text(), re.M)]


def thin_buckets(t) -> list[str]:
    out = []
    for name in ("conditional_sim", "conditional_maker"):
        d = t[name]
        if d.empty:
            continue
        g = d.groupby(["symbol", "split", "bucket"]).agg(n=("n", "max"), blocks=("blocks", "max"), thin=("thin", "any"))
        out += [f"{name}: {s} {sp}={b} ({int(r.n):,} fills, {int(r.blocks)} blocks)"
                for (s, sp, b), r in g.iterrows() if r.thin]
    h = t["headline"]
    out += [f"headline: {r.symbol} {r.population} ({r.fills:,} fills)" for r in h.itertuples() if r.thin]
    c = t["curves"]
    for (s, p, v, w), g in c.groupby(["symbol", "population", "variant", "weighting"]):
        if g["thin"].astype(bool).any() and not (p in study.MAIN and v == "adverse" and w == "volume"):
            out.append(f"curve: {s} {p} {v} {w} (min {int(g['n'].min()):,} fills, {int(g['blocks'].min())} blocks)")
    return out


def report_md(t, caps: dict, run_id: str, data: dict, stage_s: dict) -> str:
    cov = t["coverage"]
    sim_runs = t["sim_runs"]
    L = []
    L += [f"# Markout study: {run_id}", "",
          f"Kraken L3 + trades, {', '.join(sorted(t['headline']['symbol'].unique()))}. Everything below is computed "
          "from the saved pipeline tables (`tables/*.csv` holds every plotted number). Units: bps of the pre-fill mid "
          "(D5); positive = favorable to the passive order (D6). Intervals: 95 % block bootstrap over 5-minute "
          f"exchange-time blocks, B = {CONFIG.bootstrap_n}, seed {CONFIG.bootstrap_seed} (D14).", ""]
    L += ["## Headline numbers", "",
          f"Volume-weighted means per unit traded. Simulated fills: {LATENCY_NS // MS} ms latency (D7), D9 orders, "
          "queue-aware settled with the `cross_fills` rule (D10/D35); naive fills per D11 on the same placements. "
          f"Net = spread captured + adverse - fee ({CONFIG.fee_bps:g} bps, D12). Toxic = adverse < -half-spread (D13). "
          "Break-even = first horizon whose mean net is below zero; where mean spread captured - fee <= 0 the "
          f"mean net is already negative at the fill: \"{study.NO_BREAKEVEN}\".", "", _md(headline_table(t)),
          "Break-even per population in figure 1's weighting (real maker fills per fill there; the dash-dot line is "
          "at fee - spread captured):", "", _md(breakeven_table(t))]
    L += ["## Quoted spread at fill (diagnostic)", "",
          "Ask minus bid in the pre-fill book that mid0 is taken from (D5), in ticks, over the fills with a markout at the shortest "
          "horizon (the N used in every figure). 'Inside best': our price was better than the recorded best on our "
          "side, i.e. the simulated order was alone at a level the real book had left (exact in half ticks: "
          "spread captured < half-spread). Intervals: 95 % block bootstrap. Figure 13 has the histogram.", "",
          _md(spread_table(t))]
    L += ["## Simulation runs", "", _md(sim_runs), ""]
    L += ["## Data coverage", "",
          "Valid time per feed and symbol (an interval starts only at a checksum-valid snapshot, D3; a mid-interval "
          "resync is continuous only if the running book equals the snapshot, D4).", "", _md(cov)]
    L += ["Markout rows dropped because the horizon left valid data (never bridged):", "",
          _md(t["drops"]), ""]
    L += shadow_section(data["shadow"], t)
    L += ["## Figures", ""]
    for name, cap in caps.items():
        L += [f"### {name.split('_', 1)[0]}. {name.split('_', 1)[1].replace('_', ' ')}", "",
              f"![{name}](figures/{name}.png)", "", cap, ""]
    L += ["## Methods", ""]
    L += [f"- **Clock (D1).** Exchange time, integer ns: the L3 item timestamp, never the per-order timestamp.",
          "- **Validity (D2-D4).** One implementation (`toxicflow/validity.py`); every stage reads the same table.",
          "- **Book (D36).** All mids and quotes come from BookQuery over the event log (`toxicflow/bookquery`).",
          "- **mid0 (D5).** The book just before the message containing the fill; for fills without an L3 message "
          "(naive fills on a print) the book from everything stamped strictly before the print. Horizon mids are "
          f"as of <= t + h within the same valid interval. Horizons: "
          f"{', '.join(study.H)}.",
          f"- **Placement (D8).** Poisson arrivals, mean {CONFIG.placement_mean_ns / S:g} s per side and symbol, "
          f"seed {CONFIG.placement_seed}; orders at the current best, sized per D9/D17, timeout {TIMEOUT_NS // S} s. "
          f"Latencies {', '.join(f'{x // MS} ms' for x in LATENCY_SWEEP_NS)}.",
          "- **Queue-aware fills (D10, D29-D35).** Our order joins the back of its level after the latency; volume "
          "reaches it only after the queue ahead is consumed by fill-labeled reductions matched to prints (one "
          "matcher, `toxicflow/execsim/trades.py`). Headline settlement policy: balanced, with trade evidence; "
          "a crossing book fills us (`cross_fills`); `stop` is reported as robustness. A print with no visible "
          "reduction (hidden liquidity) is not a queue-aware fill (D33).",
          "- **Naive fills (D11).** The first print on our book side at or through our price in [arrival, end) "
          "fills the whole order.",
          "- **Real makers (M9).** Every order's lifetime from the event log; fills are fill-labeled reductions; "
          "cancels at the touch are cancel-labeled deletes while the order was at the best price.",
          "- **Weighting.** Volume-weighted unless stated (per fill and per aggressive event are robustness).",
          "- **Drift adjustment.** Placebo markouts from the placement decision times (no fill), averaged per "
          "symbol, side and horizon, are subtracted.",
          f"- **Bootstrap (D14).** {CONFIG.bootstrap_block_ns // S // 60}-minute blocks, B = {CONFIG.bootstrap_n}, "
          f"seed {CONFIG.bootstrap_seed}; one resampling plan per symbol so differences resample the same blocks.",
          "- **N.** Every figure caption gives N; `tables/curves.csv` has n and blocks for every point.", ""]
    L += ["Pipeline stage times this run (s; 0 = reused by provenance): " +
          ", ".join(f"{k} {v}" for k, v in stage_s.items()), ""]
    tb = thin_buckets(t)
    L += ["## Thin buckets", "", "Fewer than 200 fills or 20 bootstrap blocks (dashed in figures):", ""]
    L += [f"- {x}" for x in tb] or ["- none"]
    L += ["", "## Markout checks (M8)", ""]
    ck = data["checks"]
    L += [f"- sanity (1 s mean adverse of headline fills < 0): {_pf(ck['sanity'])}",
          f"- placebo (CI contains 0 at every horizon): {_pf(ck['placebo'])}",
          f"- shift (+1 s changes the curve): {_pf(ck['shift'])}", ""]
    L += ["## Caveats", "",
          "- Twelve hours of data: a single market regime. Intervals reflect within-sample uncertainty only.",
          *drop_caveats(t["drops"], data["coverage"]),
          *reference_caveats(t),
          "- Hidden liquidity: prints with no visible reduction are excluded from queue-aware fills (D33) and from "
          "the real-maker population; their volume is in the reconciliation (makers summary).",
          "- Real makers cancel ahead of adverse moves, so real maker fills are a selected, less toxic population "
          "than a passive order that cannot cancel. The simulated-vs-real gap is an estimate of that selection, "
          "not a modeling error.",
          "- Naive fills have no queue: they overstate fill rates and are measured from the print (no L3 message).",
          ""]
    L += ["## OPEN decisions", ""]
    L += [f"- {d}" for d in open_decisions()] or ["- none"]
    return "\n".join(L) + "\n"


def drop_caveats(drops: pd.DataFrame, cov: dict) -> list[str]:
    """Share of fills without a markout at the longest horizon (the window left valid data), per symbol."""
    longest = study.H[-1]
    out = []
    for d in drops.to_dict("records"):
        if d["population"] != "sim_fills" or not d["fills"]:
            continue
        share = d[longest] / d["fills"]
        med = cov.get("feeds", {}).get("l3", {}).get(d["symbol"], {}).get("length_s", {}).get("median")
        out.append(f"- {d['symbol']}: {share:.0%} of simulated fills have no {longest} markout because the window "
                   f"leaves the valid interval (median L3 interval {med:.0f} s; strict D4 resync rule, D28 OPEN). "
                   "Long horizons average fewer fills than short ones, and fills shortly before a resync are "
                   "under-represented there.")
    return out


def reference_caveats(t) -> list[str]:
    """Queue-aware fills where our order was the last at its price: the recorded pre-fill book (D5) no longer has
    the level, so the spread-captured / adverse split differs from the with-our-order reference; net does not."""
    out = []
    h = t["headline"]
    for r in h[h["population"] == "queue_aware"].to_dict("records"):
        last = sum(r.get(f"share_{m}", 0) or 0 for m in ("intercept", "cross_arrival"))
        if not np.isfinite(last):
            continue
        out.append(f"- {r['symbol']}: {last:.0%} of queue-aware volume filled with our order last at its price "
                   "(`intercept` and `cross_arrival` fills). The recorded book before the fill message (D5) has "
                   "already lost that level, so mid0 sits beyond our price: spread captured is negative and "
                   "adverse correspondingly smaller. Net PnL at a horizon does not depend on mid0. The "
                   "`mid_with_order` variant (figure 11) puts our order back as the touch.")
    su = t["spread_at_fill_summary"].set_index(["symbol", "population"])
    for (sym, pop), r in su.iterrows():
        if pop != "queue_aware" or (sym, "maker") not in su.index:
            continue
        out.append(f"- {sym}: {r['inside_per_fill']:.0%} of queue-aware fills had our price inside the recorded best "
                   "on our side (alone at a level the real book had left); the median pre-fill spread is "
                   f"{r['median_spread_ticks']:g} ticks for queue-aware fills vs "
                   f"{su.loc[(sym, 'maker'), 'median_spread_ticks']:g} for real maker fills. No real order rested at that price, "
                   "and the simulator cannot model other makers reacting to ours (figure 13).")
    sr = t["sim_runs"]
    for r in sr[sr["run"].str.endswith(f"|{LATENCY_NS // MS}ms")].to_dict("records"):
        out.append(f"- {r['run'].split('|')[0]}: the D10 headline (`cross_fills`) and `stop` settle "
                   f"{r['headline_vs_stop_share_differ']:.0%} of filled orders differently, so the crossing rule "
                   "is a first-order modeling choice (figure 11 shows `stop`).")
    return out


def _pf(d: dict) -> str:
    return ", ".join(f"{s} {'pass' if v['pass'] else 'FAIL'}" for s, v in d.items())


def run(l3, pub, symbols=SYMBOLS, force=False, quiet=False) -> Path:
    stage_s = run_stages(l3, pub, symbols, force)
    sim_dir = simulate.SIM_ROOT / simulate.run_id()
    run_id = sim_dir.name
    out = REPORTS / run_id
    ups = [markouts.DEFAULT_OUT, sim_dir, build_makers.DEFAULT_OUT, shadow_validation.DEFAULT_OUT,
           valid_intervals.DEFAULT_OUT, build_event_log.DEFAULT_OUT]
    cfg = {"symbols": list(symbols), "horizons_ns": list(HORIZONS_NS), "conventions": CONFIG.as_dict()}
    if not force and (out / "report.md").exists() and is_current(out, STAGE, cfg, ups, code=[__file__]):
        if not quiet:
            print(f"report: up to date in {out}", file=sys.stderr)
        return out
    t0 = time.time()
    inp = inputs_for(sim_dir)
    data = study.load(inp)
    tables = study.compute(data)
    write_tables(tables, out / "tables")
    (out / "figures").mkdir(parents=True, exist_ok=True)
    caps = figures.draw_all(tables, out / "figures")
    (out / "report.md").write_text(report_md(tables, caps, run_id, data, stage_s))
    write_provenance(out, cfg, ups, stage=STAGE, code=[__file__],
                     extra={"tables_sha256": tables_hash(tables), "seconds": round(time.time() - t0)})
    if not quiet:
        print(f"report: built in {time.time() - t0:.0f}s -> {out}", file=sys.stderr)
    return out


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbols", nargs="*", default=list(SYMBOLS))
    ap.add_argument("--force", action="store_true", help="rebuild every stage")
    args = ap.parse_args(argv)
    l3, pub = build_event_log.raw_files()
    print(run(l3, pub, symbols=args.symbols, force=args.force))


if __name__ == "__main__":
    main()
