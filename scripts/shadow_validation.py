"""Pipeline stage `shadow`: shadow-order validation of the queue engine (M6, a quality gate).

    python scripts/shadow_validation.py            # whole capture, both symbols
    python scripts/shadow_validation.py --force

Tracks every genuinely new real order that joined the touch with the simulator's QueueTracker (toxicflow/shadow.py)
and compares its predictions with the event log's labels. The test is BLIND (D40): the tracker never sees the
tracked order's own events and predicts fills from raw trade prints and the queue ahead only, so it cannot copy the
truth. A second replay runs a deliberately wrong tracker (cancels behind the order move it forward) as a negative
control, and every fill is checked against the raw trade feed with an independent parser (scripts/shadow_audit.py).

Fill-time agreement: the predicted first fill is in the same exchange microsecond as the real one. Trade prints are
stamped to the µs while L3 items carry ns, so a blind tracker cannot tell two items of one µs apart; agreement on the
exact item is reported as well. Orders with an own reduction the matcher could not label (trade feed unhealthy) are
excluded from scoring.

Writes, under --out (default data/derived/shadow/):

    shadow_results.parquet  one row per tracked order: outcome bucket, true and predicted first-fill time and
                            filled quantity, qty_ahead checks and divergences, the three L2-only estimates
    shadow_report.json/.md  agreement per symbol and bucket, qty_ahead divergences, L2-estimator errors, every
                            disagreement with a one-line diagnosis, and the gate
    provenance.json

Gate: >= 99% first-fill-time agreement on orders that were filled, zero qty_ahead divergences, and the negative
control caught (it fails the same test). The script exits non-zero when the gate fails.
"""

import argparse
import json
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e
sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_event_log
import shadow_audit
import valid_intervals
from toxicflow.conventions import CONFIG, GAP_NS, SYMBOLS
from toxicflow.execsim.reader import RecordingReader
from toxicflow.execsim.trades import TradeIndex
from toxicflow.kraken.config import DATA_DIR
from toxicflow.parquet_io import content_hash, write_table
from toxicflow.provenance import is_current, write_provenance
from toxicflow.conventions import US
from toxicflow.execsim.queue_tracker import QueueTracker
from toxicflow.shadow import L2_RULES, CancelsBehindAdvance, ShadowRunner, outcome

STAGE = "shadow"
DEFAULT_OUT = DATA_DIR / "derived" / "shadow"
GATE_AGREEMENT = 0.99


def rows(shadows) -> pd.DataFrame:
    out = []
    for s in shadows:
        r = {
            "symbol": s.symbol, "order_id": s.order_id, "side": 1 if s.side.value == "buy" else -1,
            "price": float(s.price), "qty": float(s.qty), "add_ts_ns": s.add_ts, "add_msg_id": s.add_pos,
            "initial_ahead": float(s.initial_ahead), "outcome": outcome(s), "end_reason": s.end_reason,
            "end_ts_ns": s.end_ts, "true_first_fill_ts_ns": s.true_first_fill_ts, "true_filled": float(s.true_filled),
            "true_fill_msg_id": s.true_fill_pos, "pred_first_fill_ts_ns": s.pred_first_fill_ts,
            "pred_filled": float(s.pred_filled), "pred_fill_msg_id": s.pred_fill_pos,
            "ahead_checks": s.checks, "ahead_divergences": len(s.divergences), "ambiguous": s.ambiguous,
            "unexplained_prints": s.unexplained_prints,
            "first_divergence": None if not s.divergences else
            f"ts={s.divergences[0][0]} msg={s.divergences[0][1]} tracker={s.divergences[0][2]} true={s.divergences[0][3]}",
        }
        for rule in L2_RULES:
            est = s.l2[rule]
            r[f"l2_{rule}_first_fill_ts_ns"] = est.first_fill_ts
            r[f"l2_{rule}_filled"] = float(est.filled)
        out.append(r)
    df = pd.DataFrame(out)
    for c in [c for c in df.columns if c.endswith("_ts_ns") or c.endswith("msg_id")]:
        df[c] = pd.array([r[c] for r in out], dtype="Int64")  # never through float: ns would be lost
    return df.sort_values(["symbol", "add_msg_id", "order_id"]).reset_index(drop=True)


def _same_us(a, b) -> pd.Series:
    return ((a // US) == (b // US)).fillna(False).astype(bool)


def diagnose(r) -> str:
    t, p = r["true_first_fill_ts_ns"], r["pred_first_fill_ts_ns"]
    if r["ahead_divergences"]:
        return f"qty_ahead diverged first at {r['first_divergence']}"
    if pd.isna(p):
        return "real order filled but no print reached the tracker's order (queue ahead not empty)"
    if pd.isna(t):
        return f"tracker predicted a fill at msg {r['pred_fill_msg_id']}; the real order was not filled ({r['end_reason']})"
    qty = f"filled {r['pred_filled']:g} predicted vs {r['true_filled']:g} real ({r['end_reason']})"
    if p // US == t // US:
        return f"first fill in the same µs (msg {r['pred_fill_msg_id']} vs {r['true_fill_msg_id']}); {qty}"
    when = "before" if p < t else "after"
    return f"tracker filled at msg {r['pred_fill_msg_id']}, {abs(t - p) / 1e6:.3f} ms {when} the real fill; {qty}"


def score(df: pd.DataFrame) -> dict:
    """Per symbol and outcome bucket: N and exact disagreement counts (the module docstring's definitions)."""
    d = df[~df["ambiguous"].astype(bool)]
    out = {"symbols": {}}
    for sym, g0 in d.groupby("symbol"):
        s = {"orders": int(len(g0)), "buckets": {}}
        for b in ("filled", "partial", "canceled", "resting"):
            g = g0[g0["outcome"] == b]
            if g.empty:
                continue
            filled = g[g["true_filled"] > 0]
            unfilled = g[g["true_filled"] == 0]
            same_us = _same_us(filled["pred_first_fill_ts_ns"], filled["true_first_fill_ts_ns"])
            exact = (filled["pred_first_fill_ts_ns"] == filled["true_first_fill_ts_ns"]).fillna(False)
            same_msg = (filled["pred_fill_msg_id"] == filled["true_fill_msg_id"]).fillna(False)
            same_qty = np.isclose(filled["pred_filled"], filled["true_filled"], rtol=0, atol=1e-12)
            false = int(unfilled["pred_first_fill_ts_ns"].notna().sum())
            nf = len(filled)
            s["buckets"][b] = {
                "n": int(len(g)), "with_fills": int(nf), "unfilled": int(len(unfilled)),
                "fill_time_agreement": None if not nf else float(same_us.mean()),
                "fill_time_disagreements": int(nf - same_us.sum()),
                "exact_item_agreement": None if not nf else float(exact.mean()),
                "fill_msg_agreement": None if not nf else float(same_msg.mean()),
                "fill_qty_agreement": None if not nf else float(same_qty.mean()),
                "fill_qty_disagreements": int(nf - same_qty.sum()),
                "missed_fills": int(filled["pred_first_fill_ts_ns"].isna().sum()),
                "false_fills_on_unfilled": false,
                "predicted_no_fill": None if not len(unfilled) else float(1 - false / len(unfilled)),
            }
        s["ahead_checks"] = int(g0["ahead_checks"].sum())
        s["ahead_divergences"] = int(g0["ahead_divergences"].sum())
        s["orders_with_divergence"] = int((g0["ahead_divergences"] > 0).sum())
        out["symbols"][sym] = s
    filled = d[d["true_filled"] > 0]
    agree = _same_us(filled["pred_first_fill_ts_ns"], filled["true_first_fill_ts_ns"])
    nf = len(filled)
    out["summary"] = {
        "scored": int(len(d)), "excluded_ambiguous": int(len(df) - len(d)), "filled_orders": int(nf),
        "fill_time_agreement": float(agree.mean()) if nf else None,
        "fill_time_disagreements": int(nf - agree.sum()),
        "exact_item_agreement": float((filled["pred_first_fill_ts_ns"] == filled["true_first_fill_ts_ns"])
                                      .fillna(False).mean()) if nf else None,
        "fill_qty_agreement": float(np.isclose(filled["pred_filled"], filled["true_filled"], rtol=0,
                                               atol=1e-12).mean()) if nf else None,
        "false_fills": int(((d["true_filled"] == 0) & d["pred_first_fill_ts_ns"].notna()).sum()),
        "ahead_checks": int(d["ahead_checks"].sum()), "ahead_divergences": int(d["ahead_divergences"].sum()),
    }
    out["summary"]["pass"] = bool(nf and out["summary"]["fill_time_agreement"] >= GATE_AGREEMENT
                                  and out["summary"]["ahead_divergences"] == 0)
    return out


def report(df: pd.DataFrame, control: pd.DataFrame | None = None, raw: dict | None = None) -> dict:
    out = score(df)
    d = df[~df["ambiguous"].astype(bool)]
    # L2-only estimators against the truth, over orders that were watched to an outcome (filled or cancelled)
    for sym, g in d.groupby("symbol"):
        judged = g[g["outcome"].isin(["filled", "partial", "canceled"])]
        truth = judged["true_filled"] > 0
        est = {}
        for rule in L2_RULES:
            pred = judged[f"l2_{rule}_first_fill_ts_ns"].notna()
            dt = (judged[f"l2_{rule}_first_fill_ts_ns"] - judged["true_first_fill_ts_ns"]).dropna() / 1e6
            est[rule] = {
                "fill_prob_pred": float(pred.mean()) if len(judged) else None,
                "fill_prob_true": float(truth.mean()) if len(judged) else None,
                "fill_prob_error": float(pred.mean() - truth.mean()) if len(judged) else None,
                "false_fill_rate": float((pred & ~truth).sum() / max((~truth).sum(), 1)),
                "missed_fill_rate": float((~pred & truth).sum() / max(truth.sum(), 1)),
                "time_to_fill_error_ms_median": float(dt.median()) if len(dt) else None,
                "time_to_fill_abs_error_ms_median": float(dt.abs().median()) if len(dt) else None,
            }
        out["symbols"][sym]["l2_estimators"] = est
    filled = d["true_filled"] > 0
    agree = _same_us(d["pred_first_fill_ts_ns"], d["true_first_fill_ts_ns"])
    qty_ok = np.isclose(d["pred_filled"], d["true_filled"], rtol=0, atol=1e-12)
    bad = d[(filled & (~agree | ~qty_ok)) | (d["ahead_divergences"] > 0) | (~filled & d["pred_first_fill_ts_ns"].notna())]
    out["disagreements"] = [{"symbol": r["symbol"], "order_id": r["order_id"], "add_ts_ns": int(r["add_ts_ns"]),
                             "outcome": r["outcome"], "diagnosis": diagnose(r)} for _, r in bad.iterrows()]
    sm = out["summary"]
    out["control"] = None if control is None else score(control)
    detected = None if control is None else not out["control"]["summary"]["pass"]
    out["gate"] = {
        "filled_orders": sm["filled_orders"], "fill_time_agreement": sm["fill_time_agreement"],
        "fill_time_disagreements": sm["fill_time_disagreements"], "exact_item_agreement": sm["exact_item_agreement"],
        "fill_qty_agreement": sm["fill_qty_agreement"], "false_fills": sm["false_fills"],
        "ahead_divergences": sm["ahead_divergences"], "control_detected": detected,
        "pass": bool(sm["pass"] and detected is not False),
    }
    out["raw_feed"] = raw
    return out


def markdown(rep: dict) -> str:
    g, sm = rep["gate"], rep["summary"]
    lines = ["# Shadow-order validation (blind)", ""]
    lines += [f"Gate: **{'PASS' if g['pass'] else 'FAIL'}**. First-fill-time agreement (same exchange µs) on "
              f"{g['filled_orders']:,} filled orders: {g['fill_time_agreement']:.4%} ({g['fill_time_disagreements']:,} "
              f"disagreements; same L3 item: {g['exact_item_agreement']:.2%}); filled quantity "
              f"{g['fill_qty_agreement']:.4%}; false fills on unfilled orders {g['false_fills']:,}; qty_ahead "
              f"divergences {g['ahead_divergences']:,} in {sm['ahead_checks']:,} checks. Negative control caught: "
              f"{g['control_detected']}.", ""]
    lines += ["| symbol | bucket | N | with real fill | fill-time disagreements | fill-qty disagreements | missed | "
              "unfilled | false fills | predicted no fill |", "|---|---|---|---|---|---|---|---|---|---|"]
    for sym, s in rep["symbols"].items():
        for b, v in s["buckets"].items():
            pn = "-" if v["predicted_no_fill"] is None else f"{v['predicted_no_fill']:.4%}"
            lines.append(f"| {sym} | {b} | {v['n']:,} | {v['with_fills']:,} | {v['fill_time_disagreements']:,} | "
                         f"{v['fill_qty_disagreements']:,} | {v['missed_fills']:,} | {v['unfilled']:,} | "
                         f"{v['false_fills_on_unfilled']:,} | {pn} |")
    c = rep.get("control")
    if c:
        cs = c["summary"]
        lines += ["", "Negative control (cancels behind the order move it forward): fill-time agreement "
                  f"{'-' if cs['fill_time_agreement'] is None else format(cs['fill_time_agreement'], '.2%')} "
                  f"({cs['fill_time_disagreements']:,} disagreements), false fills "
                  f"{cs['false_fills']:,}, qty_ahead divergences {cs['ahead_divergences']:,}."]
    sel = rep.get("selection", {})
    lines += ["", "Excluded before scoring: " + ", ".join(
        f"{k.removeprefix('excluded_').replace('_', ' ')} {v:,}" for k, v in sorted(sel.items())
        if k.startswith("excluded_")) + f", own reduction the matcher could not label {sm['excluded_ambiguous']:,}."]
    if rep.get("raw_feed"):
        lines += ["", "Raw trade feed (independent parser): " + "; ".join(
            f"{k} fills {sum(v.values()):,}, lined up {v.get('ok', 0):,}" for k, v in rep["raw_feed"].items()) + "."]
    lines += ["", "qty_ahead: " + "; ".join(f"{sym} {s['ahead_checks']:,} checks, {s['ahead_divergences']} divergences"
                                        for sym, s in rep["symbols"].items()), ""]
    lines += ["## L2-only estimators (orders watched to an outcome)", "",
              "| symbol | cancels from | P(fill) estimated | P(fill) true | error | false fills | missed fills | "
              "median time-to-fill error (ms) | median abs error (ms) |", "|---|---|---|---|---|---|---|---|---|"]
    for sym, s in rep["symbols"].items():
        for rule, e in s["l2_estimators"].items():
            f = lambda v, pct=True: "-" if v is None else (f"{v:.2%}" if pct else f"{v:.1f}")  # noqa: E731
            lines.append(f"| {sym} | {rule} | {f(e['fill_prob_pred'])} | {f(e['fill_prob_true'])} | "
                         f"{f(e['fill_prob_error'])} | {f(e['false_fill_rate'])} | {f(e['missed_fill_rate'])} | "
                         f"{f(e['time_to_fill_error_ms_median'], False)} | {f(e['time_to_fill_abs_error_ms_median'], False)} |")
    lines += ["", f"## Disagreements ({len(rep['disagreements'])})", ""]
    lines += [f"- {d['symbol']} {d['order_id']} at {d['add_ts_ns']} ({d['outcome']}): {d['diagnosis']}"
              for d in rep["disagreements"]]
    return "\n".join(lines) + "\n"


def _replay(l3, pub, symbols, control: bool):
    validity = valid_intervals.run(l3, pub, valid_intervals.DEFAULT_OUT, symbols, quiet=True)
    runner = ShadowRunner(TradeIndex.from_files(pub, symbols, gap_ns=GAP_NS), validity, symbols, blind=True,
                          tracker_cls=CancelsBehindAdvance if control else QueueTracker)
    for rec in RecordingReader(files=l3, stream="l3", gap_ns=GAP_NS):
        runner.feed(rec)
    done = runner.finish()
    fills = [(s.symbol, s.side.book_side, str(s.price), kind, ts, str(q)) for s in done if not s.ambiguous
             for kind, lst in (("real", s.true_fills), ("predicted", s.pred_fills)) for ts, _, q in lst]
    return rows(done), dict(runner.stats), fills


def raw_check(fills, prints) -> dict:
    out: dict = {}
    for sym, side, price, kind, ts, q in fills:
        k = shadow_audit.lines_up(prints, sym, side, Decimal(price), ts, Decimal(q))
        out.setdefault(kind, {}).setdefault(k, 0)
        out[kind][k] += 1
    return out


def run(l3, pub, out: Path = DEFAULT_OUT, symbols=SYMBOLS, force: bool = False, quiet: bool = False) -> dict:
    build_event_log.run(l3, pub, symbols=symbols, quiet=quiet)
    validity = valid_intervals.run(l3, pub, valid_intervals.DEFAULT_OUT, symbols, quiet=True)
    inputs = [*l3, *pub, valid_intervals.DEFAULT_OUT]
    cfg = {"symbols": list(symbols), "gap_ns": GAP_NS, "gate": GATE_AGREEMENT, "mode": "blind+control",
           "conventions": CONFIG.as_dict()}
    if not force and (out / "shadow_report.json").exists() and is_current(out, STAGE, cfg, inputs, code=[__file__]):
        if not quiet:
            print(f"shadow: up to date in {out}", file=sys.stderr)
        return json.loads((out / "shadow_report.json").read_text())
    t0 = time.time()
    del validity  # each replay process loads it
    with ProcessPoolExecutor(max_workers=2) as ex:
        blind = ex.submit(_replay, l3, pub, list(symbols), False)
        ctrl = ex.submit(_replay, l3, pub, list(symbols), True)
        prints = shadow_audit.raw_prints(pub, set(symbols))
        (df, stats, fills), (cdf, _, _) = blind.result(), ctrl.result()
    out.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    write_table(table, out / "shadow_results.parquet")
    rep = report(df, cdf, raw_check(fills, prints))
    rep["selection"] = stats
    (out / "shadow_report.json").write_text(json.dumps(rep, indent=2, sort_keys=True) + "\n")
    (out / "shadow_report.md").write_text(markdown(rep))
    write_provenance(out, cfg, inputs, stage=STAGE, code=[__file__], extra={"rows": len(df), "content_hash": content_hash(table),
                                                           "seconds": round(time.time() - t0), "gate": rep["gate"]})
    if not quiet:
        print(f"shadow: built in {time.time() - t0:.0f}s -> {out}", file=sys.stderr)
    return rep


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--symbols", nargs="*", default=list(SYMBOLS))
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)
    l3, pub = build_event_log.raw_files()
    rep = run(l3, pub, args.out, args.symbols, args.force)
    print(markdown(rep).split("## L2-only")[0])
    print(f"{len(rep['disagreements'])} disagreements (see {args.out / 'shadow_report.md'})")
    if not rep["gate"]["pass"]:
        sys.exit("shadow gate FAILED")


if __name__ == "__main__":
    main()
