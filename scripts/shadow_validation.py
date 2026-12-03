"""Pipeline stage `shadow`: shadow-order validation of the queue engine (M6, a quality gate).

    python scripts/shadow_validation.py            # whole capture, both symbols
    python scripts/shadow_validation.py --force

Tracks every genuinely new real order that joined the touch with the simulator's QueueTracker (toxicflow/shadow.py)
and compares its predictions with the event log's labels. Writes, under --out (default data/derived/shadow/):

    shadow_results.parquet  one row per tracked order: outcome bucket, true and predicted first-fill time and
                            filled quantity, qty_ahead checks and divergences, the three L2-only estimates
    shadow_report.json/.md  agreement per symbol and bucket, qty_ahead divergences, L2-estimator errors, every
                            disagreement with a one-line diagnosis, and the gate
    provenance.json

Gate: >= 99% first-fill-time agreement on orders that were filled, and zero unexplained qty_ahead divergences.
The script exits non-zero when the gate fails.
"""

import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e
sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_event_log
import valid_intervals
from toxicflow.conventions import CONFIG, GAP_NS, SYMBOLS
from toxicflow.execsim.reader import RecordingReader
from toxicflow.execsim.trades import TradeIndex
from toxicflow.kraken.config import DATA_DIR
from toxicflow.parquet_io import content_hash, write_table
from toxicflow.provenance import is_current, write_provenance
from toxicflow.shadow import L2_RULES, ShadowRunner, outcome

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
            "ahead_checks": s.checks, "ahead_divergences": len(s.divergences),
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


def diagnose(r) -> str:
    t, p = r["true_first_fill_ts_ns"], r["pred_first_fill_ts_ns"]
    if r["ahead_divergences"]:
        return f"qty_ahead diverged first at {r['first_divergence']}"
    if pd.isna(p):
        return "real order filled but the tracker never reached the front with a fill-labeled reduction"
    if pd.isna(t):
        return f"tracker predicted a fill at msg {r['pred_fill_msg_id']}; the real order was not filled ({r['end_reason']})"
    if p < t:
        return (f"tracker filled at msg {r['pred_fill_msg_id']}, {(t - p) / 1e6:.3f} ms before the real fill: a "
                "fill-labeled reduction reached the tracker first (an order behind ours executed first)")
    return f"tracker filled at msg {r['pred_fill_msg_id']}, {(p - t) / 1e6:.3f} ms after the real fill"


def report(df: pd.DataFrame) -> dict:
    out = {"symbols": {}, "disagreements": []}
    for sym, d in df.groupby("symbol"):
        s = {"orders": int(len(d)), "buckets": {}}
        for b, g in d.groupby("outcome"):
            filled = g[g["true_filled"] > 0]
            same_time = (filled["pred_first_fill_ts_ns"] == filled["true_first_fill_ts_ns"]).fillna(False)
            same_msg = (filled["pred_fill_msg_id"] == filled["true_fill_msg_id"]).fillna(False)
            unfilled = g[g["true_filled"] == 0]
            s["buckets"][b] = {
                "n": int(len(g)),
                "with_fills": int(len(filled)),
                "fill_time_agreement": None if not len(filled) else float(same_time.mean()),
                "fill_msg_agreement": None if not len(filled) else float(same_msg.mean()),
                "fill_qty_agreement": None if not len(filled) else float(
                    (np.isclose(filled["pred_filled"], filled["true_filled"])).mean()),
                "false_fills_on_unfilled": int(unfilled["pred_first_fill_ts_ns"].notna().sum()),
            }
        s["ahead_checks"] = int(d["ahead_checks"].sum())
        s["ahead_divergences"] = int(d["ahead_divergences"].sum())
        s["orders_with_divergence"] = int((d["ahead_divergences"] > 0).sum())
        # L2-only estimators against the truth, over orders that were watched to an outcome (filled or cancelled)
        judged = d[d["outcome"].isin(["filled", "partial", "canceled"])]
        truth = judged["true_filled"] > 0
        est = {}
        for rule in L2_RULES:
            pred = judged[f"l2_{rule}_first_fill_ts_ns"].notna()
            # only up to the real order's end: a cancelled order cannot be filled after it left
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
        s["l2_estimators"] = est
        out["symbols"][sym] = s
    filled = df[df["true_filled"] > 0]
    agree = (filled["pred_first_fill_ts_ns"] == filled["true_first_fill_ts_ns"]).fillna(False)
    bad = df[(df["true_filled"] > 0) & ~agree.reindex(df.index, fill_value=True) | (df["ahead_divergences"] > 0)
             | ((df["true_filled"] == 0) & df["pred_first_fill_ts_ns"].notna() & df["outcome"].isin(["canceled"]))]
    for _, r in bad.iterrows():
        out["disagreements"].append({"symbol": r["symbol"], "order_id": r["order_id"], "add_ts_ns": int(r["add_ts_ns"]),
                                     "outcome": r["outcome"], "diagnosis": diagnose(r)})
    agreement = float(agree.mean()) if len(filled) else None
    out["gate"] = {
        "filled_orders": int(len(filled)), "fill_time_agreement": agreement,
        "ahead_divergences": int(df["ahead_divergences"].sum()),
        "pass": bool(agreement is not None and agreement >= GATE_AGREEMENT and df["ahead_divergences"].sum() == 0),
    }
    return out


def markdown(rep: dict) -> str:
    lines = ["# Shadow-order validation", ""]
    g = rep["gate"]
    lines += [f"Gate: **{'PASS' if g['pass'] else 'FAIL'}**. First-fill-time agreement on {g['filled_orders']:,} "
              f"filled orders: {g['fill_time_agreement']:.4%}; qty_ahead divergences: {g['ahead_divergences']}.", ""]
    lines += ["| symbol | bucket | orders | with fills | fill-time agreement | fill-qty agreement | false fills |",
              "|---|---|---|---|---|---|---|"]
    for sym, s in rep["symbols"].items():
        for b, v in s["buckets"].items():
            fa = "-" if v["fill_time_agreement"] is None else f"{v['fill_time_agreement']:.4%}"
            qa = "-" if v["fill_qty_agreement"] is None else f"{v['fill_qty_agreement']:.4%}"
            lines.append(f"| {sym} | {b} | {v['n']:,} | {v['with_fills']:,} | {fa} | {qa} | {v['false_fills_on_unfilled']} |")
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


def run(l3, pub, out: Path = DEFAULT_OUT, symbols=SYMBOLS, force: bool = False, quiet: bool = False) -> dict:
    build_event_log.run(l3, pub, symbols=symbols, quiet=quiet)
    validity = valid_intervals.run(l3, pub, valid_intervals.DEFAULT_OUT, symbols, quiet=True)
    inputs = [*l3, *pub, valid_intervals.DEFAULT_OUT]
    cfg = {"symbols": list(symbols), "gap_ns": GAP_NS, "gate": GATE_AGREEMENT, "conventions": CONFIG.as_dict()}
    if not force and (out / "shadow_report.json").exists() and is_current(out, STAGE, cfg, inputs, code=[__file__]):
        if not quiet:
            print(f"shadow: up to date in {out}", file=sys.stderr)
        return json.loads((out / "shadow_report.json").read_text())
    t0 = time.time()
    runner = ShadowRunner(TradeIndex.from_files(pub, symbols, gap_ns=GAP_NS), validity, symbols)
    for rec in RecordingReader(files=l3, stream="l3", gap_ns=GAP_NS):
        runner.feed(rec)
    df = rows(runner.finish())
    out.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    write_table(table, out / "shadow_results.parquet")
    rep = report(df)
    rep["selection"] = dict(runner.stats)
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
    print(markdown(rep).split("## Disagreements")[0])
    print(f"{len(rep['disagreements'])} disagreements (see {args.out / 'shadow_report.md'})")
    if not rep["gate"]["pass"]:
        sys.exit("shadow gate FAILED")


if __name__ == "__main__":
    main()
