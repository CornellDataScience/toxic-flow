"""Audit of the shadow-order validation (M6): is the 100 % agreement circular or incomplete?

    python scripts/shadow_audit.py        # writes data/derived/shadow_audit/

Runs the shadow replay four ways, in parallel:

    default          the M6 gate as built: the tracker sees the real order's own events, predictions use the
                     matcher's labels (toxicflow/shadow.py docstring: agreement on fill time is by construction)
    blind            the tracker never sees the order's own events; fills come from raw trade prints and the
                     queue ahead only
    default_control  default with a deliberately wrong tracker (cancels behind the order move it forward)
    blind_control    blind with the same wrong tracker

and checks every true and predicted fill against the raw trade feed, read here with its own parser (json + Decimal;
no TradeIndex, no Attributor): a fill lines up when prints on the order's maker side (taker on the other side), at the
order's own price, stamped in the fill item's µs or the next, total at least the fill's quantity.

Scoring: per symbol and outcome bucket, N, orders with a real fill, and exact counts of disagreements. Fill-time
agreement is reported at two tolerances: the same exchange microsecond (the resolution of trade prints, so the most
a blind tracker can resolve) and the same L3 item timestamp (ns), with no other tolerance. Orders with an own reduction the matcher could not
label (trade feed unhealthy) are excluded from scoring: their truth is unknown.
"""

import argparse
import calendar
import gzip
import json
import sys
import time
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_event_log  # noqa: E402
import valid_intervals  # noqa: E402
from toxicflow.conventions import CONFIG, GAP_NS, SYMBOLS  # noqa: E402
from toxicflow.kraken.config import DATA_DIR  # noqa: E402
from toxicflow.provenance import write_provenance  # noqa: E402

STAGE = "shadow_audit"
DEFAULT_OUT = DATA_DIR / "derived" / "shadow_audit"
VARIANTS = {"default": (False, False), "blind": (True, False), "default_control": (False, True),
            "blind_control": (True, True)}
BUCKETS = ("filled", "partial", "canceled", "resting")
US = 1_000


# -- one replay (worker process) -----------------------------------------------------------------------------

def replay(variant: str, symbols) -> dict:
    from toxicflow.execsim.queue_tracker import QueueTracker
    from toxicflow.execsim.reader import RecordingReader
    from toxicflow.execsim.trades import TradeIndex
    from toxicflow.shadow import CancelsBehindAdvance, ShadowRunner, outcome

    blind, control = VARIANTS[variant]
    l3, pub = build_event_log.raw_files()
    validity = valid_intervals.run(l3, pub, valid_intervals.DEFAULT_OUT, symbols, quiet=True)
    runner = ShadowRunner(TradeIndex.from_files(pub, symbols, gap_ns=GAP_NS), validity, symbols, blind=blind,
                          tracker_cls=CancelsBehindAdvance if control else QueueTracker)
    t0 = time.time()
    for rec in RecordingReader(files=l3, stream="l3", gap_ns=GAP_NS):
        runner.feed(rec)
    orders = []
    for s in runner.finish():
        orders.append({
            "symbol": s.symbol, "order_id": s.order_id, "side": s.side.book_side, "price": str(s.price),
            "qty": str(s.qty), "outcome": outcome(s), "end_reason": s.end_reason, "ambiguous": s.ambiguous,
            "true_first": s.true_first_fill_ts, "true_pos": s.true_fill_pos, "true_filled": str(s.true_filled),
            "pred_first": s.pred_first_fill_ts, "pred_pos": s.pred_fill_pos, "pred_filled": str(s.pred_filled),
            "true_fills": [(t, p, str(q)) for t, p, q in s.true_fills],
            "pred_fills": [(t, p, str(q)) for t, p, q in s.pred_fills],
            "checks": s.checks, "divergences": len(s.divergences), "unexplained_prints": s.unexplained_prints,
        })
    return {"variant": variant, "orders": orders, "stats": dict(runner.stats), "seconds": round(time.time() - t0)}


# -- the raw trade feed, parsed independently ----------------------------------------------------------------

def _ts_ns(s: str) -> int:
    """RFC 3339 with up to 9 fractional digits and a Z, to integer ns (no float)."""
    head, frac = (s[:-1].split(".") + [""])[:2]
    dt = datetime.strptime(head, "%Y-%m-%dT%H:%M:%S")
    return calendar.timegm(dt.timetuple()) * 1_000_000_000 + int((frac + "000000000")[:9])


def raw_prints(files, symbols) -> dict:
    """(symbol, maker book side, price) -> {µs: [total qty, count]}, and the same keyed by the wrong side."""
    out: dict = defaultdict(lambda: defaultdict(lambda: [Decimal(0), 0]))
    seen = set()
    for f in files:
        with gzip.open(f, "rt") as fh:
            for line in fh:
                if '"trade"' not in line:
                    continue
                rec = json.loads(line, parse_float=Decimal)
                msg = rec.get("msg") or {}
                if msg.get("channel") != "trade":
                    continue
                for t in msg.get("data", ()):
                    if t.get("symbol") not in symbols or t.get("side") not in ("buy", "sell"):
                        continue
                    key_id = (t["symbol"], t.get("trade_id"))
                    if t.get("trade_id") is not None and key_id in seen:
                        continue  # a duplicate of a print already counted (snapshot/resend)
                    seen.add(key_id)
                    maker = "bids" if t["side"] == "sell" else "asks"
                    cell = out[(t["symbol"], maker, Decimal(t["price"]))][_ts_ns(t["timestamp"]) // US * US]
                    cell[0] += Decimal(t["qty"])
                    cell[1] += 1
    return out


def lines_up(prints, sym, side, price: Decimal, ts: int, qty: Decimal) -> str:
    """'ok', 'wrong_side' (prints there, but only from takers on our own side), 'short' (prints, too little), 'none'."""
    us = ts // US * US
    def vol(s):
        cells = prints.get((sym, s, price), {})
        return sum((cells[u][0] for u in (us, us + US) if u in cells), Decimal(0))
    v = vol(side)
    if v >= qty:
        return "ok"
    if v > 0:
        return "short"
    return "wrong_side" if vol("asks" if side == "bids" else "bids") > 0 else "none"


# -- scoring ----------------------------------------------------------------------------------------------------

def score(res: dict, prints) -> dict:
    orders = res["orders"]
    scored = [o for o in orders if not o["ambiguous"]]
    per = {}
    for sym in sorted({o["symbol"] for o in orders}):
        for b in BUCKETS:
            g = [o for o in scored if o["symbol"] == sym and o["outcome"] == b]
            filled = [o for o in g if Decimal(o["true_filled"]) > 0]
            unfilled = [o for o in g if Decimal(o["true_filled"]) == 0]
            time_bad = [o for o in filled if o["pred_first"] != o["true_first"]]
            us_bad = [o for o in filled if o["pred_first"] is None or o["pred_first"] // US != o["true_first"] // US]
            per[f"{sym}|{b}"] = {
                "n": len(g), "with_real_fill": len(filled),
                "fill_time_disagreements": len(time_bad),
                "fill_time_disagreements_us": len(us_bad),
                "fill_msg_disagreements": sum(o["pred_pos"] != o["true_pos"] for o in filled),
                "fill_qty_disagreements": sum(Decimal(o["pred_filled"]) != Decimal(o["true_filled"]) for o in filled),
                "missed_fills": sum(o["pred_first"] is None for o in filled),
                "predicted_early": sum(o["pred_first"] is not None and o["pred_first"] < o["true_first"]
                                       for o in time_bad),
                "predicted_late": sum(o["pred_first"] is not None and o["pred_first"] > o["true_first"]
                                      for o in time_bad),
                "without_real_fill": len(unfilled),
                "false_fills": sum(o["pred_first"] is not None for o in unfilled),
            }
    filled = [o for o in scored if Decimal(o["true_filled"]) > 0]
    agree = sum(o["pred_first"] == o["true_first"] for o in filled)
    agree_us = sum(o["pred_first"] is not None and o["pred_first"] // US == o["true_first"] // US for o in filled)
    raw = {"true": Counter(), "pred": Counter()}
    claims = defaultdict(Decimal)  # several tracked orders claiming the same prints
    for o in scored:
        price = Decimal(o["price"])
        for kind, fills in (("true", o["true_fills"]), ("pred", o["pred_fills"])):
            for ts, _, q in fills:
                raw[kind][lines_up(prints, o["symbol"], o["side"], price, ts, Decimal(q))] += 1
                if kind == "pred":
                    claims[(o["symbol"], o["side"], price, ts // US * US)] += Decimal(q)
    over = 0
    for (sym, side, price, us), q in claims.items():
        cells = prints.get((sym, side, price), {})
        if q > sum((cells[u][0] for u in (us, us + US) if u in cells), Decimal(0)):
            over += 1
    return {
        "variant": res["variant"], "seconds": res["seconds"], "orders": len(orders),
        "excluded_ambiguous": len(orders) - len(scored), "scored": len(scored), "buckets": per,
        "filled_orders": len(filled), "fill_time_agreement": agree / len(filled) if filled else None,
        "fill_time_disagreements": len(filled) - agree,
        "fill_time_agreement_us": agree_us / len(filled) if filled else None,
        "fill_time_disagreements_us": len(filled) - agree_us,
        "fill_qty_agreement": (sum(Decimal(o["pred_filled"]) == Decimal(o["true_filled"]) for o in filled)
                               / len(filled)) if filled else None,
        "qty_ahead_checks": sum(o["checks"] for o in scored),
        "qty_ahead_divergences": sum(o["divergences"] for o in scored),
        "orders_with_qty_ahead_divergence": sum(o["divergences"] > 0 for o in scored),
        "orders_with_unexplained_prints": sum(o["unexplained_prints"] > 0 for o in scored),
        "raw_feed_true_fills": dict(raw["true"]), "raw_feed_pred_fills": dict(raw["pred"]),
        "raw_feed_overclaimed_keys": over,
        "end_reasons": dict(Counter(o["end_reason"] for o in orders)),
        "stats": res["stats"],
    }


# -- report ----------------------------------------------------------------------------------------------------

def _pct(x) -> str:
    return "-" if x is None else f"{x:.2%}"


def markdown(scores: dict) -> str:
    b, d = scores["blind"], scores["default"]
    L = ["# Shadow validation audit", ""]
    L += ["Truth in every variant: the real order's own reductions, labeled fill/cancel by the trade matcher "
          "(`Attributor`, D29). Fill-time agreement: the predicted first fill is in the same L3 item timestamp as the "
          "real first fill (exchange time, µs; no tolerance). Quantity agreement: the predicted filled quantity equals "
          "the real one exactly.", ""]
    L += ["## Headline", "", "| variant | scored orders | with a real fill | fill-time agreement, same µs (disagreements) | "
          "same L3 item (disagreements) | fill-qty agreement | false fills (no real fill) | "
          "qty_ahead divergences (checks) |", "|---|---|---|---|---|---|---|---|"]
    for k, s in scores.items():
        ff = sum(v["false_fills"] for v in s["buckets"].values())
        L.append(f"| {k} | {s['scored']:,} | {s['filled_orders']:,} | {_pct(s['fill_time_agreement_us'])} "
                 f"({s['fill_time_disagreements_us']:,}) | {_pct(s['fill_time_agreement'])} "
                 f"({s['fill_time_disagreements']:,}) | {_pct(s['fill_qty_agreement'])} | {ff:,} | "
                 f"{s['qty_ahead_divergences']:,} ({s['qty_ahead_checks']:,}) |")
    L += ["", "## Per bar (blind)", ""]
    L += _bars(b)
    L += ["", "## Per bar (default, the M6 gate as built)", ""]
    L += _bars(d)
    L += ["", "## Exclusions before scoring", "", "| reason | count |", "|---|---|"]
    st = b["stats"]
    for k in sorted(st):
        if k.startswith("excluded_"):
            L.append(f"| {k.removeprefix('excluded_').replace('_', ' ')} | {st[k]:,} |")
    L.append(f"| own reduction the matcher could not label (trade feed unhealthy) | {b['excluded_ambiguous']:,} |")
    L += ["", f"Adds seen {st.get('adds', 0):,}; new orders {st.get('new_adds', 0):,}; tracked {st.get('shadows', 0):,}; "
          f"scored {b['scored']:,}. Tracking ends: " + ", ".join(f"{k} {v:,}" for k, v in sorted(b["end_reasons"].items(),
                                                                                         key=lambda kv: -kv[1])) + ".",
          f"Blind only: orders whose add-µs prints at their price were set aside "
          f"{st.get('blind_prints_set_aside_orders', 0):,}; orders that saw prints at their price beyond the visible "
          f"reduction of the queue ahead while orders were still ahead (hidden liquidity or misallocation) "
          f"{b['orders_with_unexplained_prints']:,}.", ""]
    L += ["## Raw trade feed check (independent parser)", "",
          "Each fill against raw prints on the order's maker side at its own price, in the fill's µs or the next.", "",
          "| variant | fills | ok | short | wrong aggressor side only | no print | shared prints over-claimed |",
          "|---|---|---|---|---|---|---|"]
    for k, s in scores.items():
        for kind in ("true", "pred"):
            c = s[f"raw_feed_{kind}_fills"]
            n = sum(c.values())
            L.append(f"| {k}, {'real' if kind == 'true' else 'predicted'} | {n:,} | {c.get('ok', 0):,} | "
                     f"{c.get('short', 0):,} | {c.get('wrong_side', 0):,} | {c.get('none', 0):,} | "
                     f"{s['raw_feed_overclaimed_keys'] if kind == 'pred' else '-'} |")
    return "\n".join(L) + "\n"


def _bars(s) -> list[str]:
    L = ["| symbol | bucket | N | with real fill | fill-time disagreements, same µs | "
         "same L3 item (early / late / missed) | "
         "fill-qty disagreements | without real fill | predicted no fill |", "|---|---|---|---|---|---|---|---|---|"]
    for key, v in s["buckets"].items():
        sym, b = key.split("|")
        nf = v["without_real_fill"]
        no = f"{nf - v['false_fills']:,} of {nf:,} ({(nf - v['false_fills']) / nf:.2%})" if nf else "-"
        L.append(f"| {sym} | {b} | {v['n']:,} | {v['with_real_fill']:,} | {v['fill_time_disagreements_us']:,} | "
                 f"{v['fill_time_disagreements']:,} "
                 f"({v['predicted_early']:,} / {v['predicted_late']:,} / {v['missed_fills']:,}) | "
                 f"{v['fill_qty_disagreements']:,} | {nf:,} | {no} |")
    return L


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT)
    ap.add_argument("--symbols", nargs="*", default=list(SYMBOLS))
    args = ap.parse_args(argv)
    l3, pub = build_event_log.raw_files()
    valid_intervals.run(l3, pub, valid_intervals.DEFAULT_OUT, args.symbols, quiet=True)
    t0 = time.time()
    with ProcessPoolExecutor(max_workers=len(VARIANTS)) as ex:
        futs = {v: ex.submit(replay, v, args.symbols) for v in VARIANTS}
        prints = raw_prints(pub, set(args.symbols))
        results = {v: f.result() for v, f in futs.items()}
    scores = {v: score(r, prints) for v, r in results.items()}
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "audit.json").write_text(json.dumps(scores, indent=2, sort_keys=True, default=str) + "\n")
    (args.out / "orders.json").write_text(json.dumps({v: r["orders"] for v, r in results.items()}, default=str))
    (args.out / "audit.md").write_text(markdown(scores))
    write_provenance(args.out, {"symbols": args.symbols, "variants": list(VARIANTS), "conventions": CONFIG.as_dict()},
                     [*l3, *pub, valid_intervals.DEFAULT_OUT], stage=STAGE, code=[__file__],
                     extra={"seconds": round(time.time() - t0)})
    print(markdown(scores))


if __name__ == "__main__":
    main()
