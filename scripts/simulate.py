"""Pipeline stage `sim`: simulated passive orders, queue-aware and naive, at every latency (M7).

    python scripts/simulate.py                 # D7 latency sweep, D8 Poisson placements, both symbols
    python scripts/simulate.py --latencies-ms 100 --force

Writes data/sim/<run_id>/ (run_id = poisson_<seed>_<mean ms>ms):

    orders.parquet       one row per order per mode (queue_aware, naive) per latency
    fill_slices.parquet  one row per fill slice; queue_aware slices once per rule (cross_fills = D10 headline,
                         stop = the conservative bound), naive slices with rule "naive"
    summary.json         per symbol and latency: placements, fills per mode, fill / censoring / rejection
                         rates, headline-vs-stop differences, invariant check counts, distribution checks
    provenance.json

Each latency is one replay of the whole capture, run in parallel processes. Invariants are asserted on every
order inside the run; the distribution checks are asserted here (the script fails if one does not hold).
"""

import argparse
import json
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e
sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_event_log
import valid_intervals
from toxicflow import simulate as sim
from toxicflow.bookquery import Books
from toxicflow.conventions import CONFIG, GAP_NS, LATENCY_SWEEP_NS, MS, ORDER_QTY, SYMBOLS, TIMEOUT_NS
from toxicflow.kraken.config import DATA_DIR
from toxicflow.parquet_io import content_hash, write_table
from toxicflow.provenance import is_current, write_provenance

STAGE = "sim"
SIM_ROOT = DATA_DIR / "sim"


def run_id(seed: int = CONFIG.placement_seed, mean_ns: int = CONFIG.placement_mean_ns) -> str:
    return f"poisson_{seed}_{mean_ns // MS}ms"


def stage_config(symbols, latencies, seed, mean_ns) -> dict:
    return {"symbols": list(symbols), "latencies_ns": list(latencies), "seed": seed, "placement_mean_ns": mean_ns,
            "timeout_ns": TIMEOUT_NS, "order_qty": {s: str(ORDER_QTY[s]) for s in symbols}, "gap_ns": GAP_NS,
            "strategy": "join_best", "headline": [sim.HEADLINE_POLICY, sim.HEADLINE_CROSS_RULE],
            "conventions": CONFIG.as_dict()}


def add_book_columns(slices: pd.DataFrame, books: Books) -> pd.DataFrame:
    """spread_ticks: spread just before the fill (D5 state: before the fill's message for queue-aware slices,
    strictly before the print for naive ones). cleared_level: after everything stamped at the fill time, our
    side's touch is worse than our price (our level and everything better is gone)."""
    out = []
    for sym, g in slices.groupby("symbol", sort=False):
        bq = books[sym]
        g = g.copy()
        tick = 10.0 ** -bq.pair.price_precision
        has_msg = g["msg_pos"].notna().to_numpy()
        pre = bq.quote_pre(g["msg_pos"].fillna(-1).astype("int64").to_numpy())
        before = bq.quote_before(g["ts_ns"].to_numpy())
        bid = np.where(has_msg, pre["bid_ticks"], before["bid_ticks"])
        ask = np.where(has_msg, pre["ask_ticks"], before["ask_ticks"])
        g["spread_ticks"] = pd.array(np.where((bid >= 0) & (ask >= 0), ask - bid, -1), dtype="Int64")
        g.loc[g["spread_ticks"] < 0, "spread_ticks"] = pd.NA
        after = bq.best_at(g["ts_ns"].to_numpy())
        ours = np.rint(g["price"].to_numpy() / tick)
        own = np.where(g["side"].to_numpy() == 1, after["bid_price"].to_numpy(), after["ask_price"].to_numpy())
        own_t = np.rint(own / tick)
        g["cleared_level"] = np.where(np.isnan(own), True,
                                      np.where(g["side"].to_numpy() == 1, own_t < ours, own_t > ours))
        out.append(g)
    return pd.concat(out).sort_index() if out else slices.assign(spread_ticks=pd.Series(dtype="Int64"),
                                                                  cleared_level=pd.Series(dtype=bool))


def run(l3, pub, symbols=SYMBOLS, latencies=LATENCY_SWEEP_NS, seed=CONFIG.placement_seed,
        mean_ns=CONFIG.placement_mean_ns, force=False, quiet=False, out: Path | None = None) -> dict:
    build_event_log.run(l3, pub, symbols=symbols, quiet=quiet)
    validity = valid_intervals.run(l3, pub, valid_intervals.DEFAULT_OUT, symbols, quiet=True)
    out = out or SIM_ROOT / run_id(seed, mean_ns)
    cfg = stage_config(symbols, latencies, seed, mean_ns)
    inputs = [*l3, *pub, valid_intervals.DEFAULT_OUT, build_event_log.DEFAULT_OUT]
    if not force and (out / "summary.json").exists() and is_current(out, STAGE, cfg, inputs, code=[__file__]):
        if not quiet:
            print(f"sim: up to date in {out}", file=sys.stderr)
        return json.loads((out / "summary.json").read_text())
    t0 = time.time()
    jobs = [(list(map(str, l3)), list(map(str, pub)), str(valid_intervals.DEFAULT_OUT), list(symbols), lat, seed, mean_ns)
            for lat in latencies]
    with ProcessPoolExecutor(max_workers=len(jobs)) as ex:
        results = list(ex.map(sim.run_latency, jobs))
    orders = pd.concat([r.orders for r in results], ignore_index=True)
    slices = pd.concat([r.slices for r in results], ignore_index=True)
    slices = add_book_columns(slices, Books.from_dirs())
    orders = orders.sort_values(["latency_ns", "symbol", "decision_ts_ns", "order_id", "mode"], ignore_index=True)
    slices = slices.sort_values(["latency_ns", "mode", "rule", "symbol", "ts_ns", "order_id"], ignore_index=True)
    out.mkdir(parents=True, exist_ok=True)
    ot, st = pa.Table.from_pandas(orders, preserve_index=False), pa.Table.from_pandas(slices, preserve_index=False)
    write_table(ot, out / "orders.parquet")
    write_table(st, out / "fill_slices.parquet")
    checks = sim.distribution_checks(orders)
    summary = {"run_id": out.name, "runs": sim.run_summary(orders, slices), "distribution_checks": checks,
               "per_latency": [r.summary for r in results], "schedule_sha256": results[0].summary["schedule_sha256"],
               "content_hash": {"orders": content_hash(ot), "fill_slices": content_hash(st)},
               "seconds": round(time.time() - t0)}
    (out / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True, default=str) + "\n")
    write_provenance(out, cfg, inputs, stage=STAGE, code=[__file__], extra={"content_hash": summary["content_hash"],
                                                           "seconds": summary["seconds"]})
    failed = [k for k, v in checks.items() if not (v["monotone_ok"] and v["naive_ge_queue_aware"])]
    if failed:
        raise AssertionError(f"distribution checks failed for {failed}: see {out / 'summary.json'}")
    if not quiet:
        print(f"sim: built in {time.time() - t0:.0f}s -> {out}", file=sys.stderr)
    return summary


def format_summary(summary: dict) -> str:
    lines = ["| symbol, latency | placements | queue-aware fills (orders) | fill rate | naive fills (orders) | "
             "naive fill rate | censored (qa) | rejected | headline vs stop differ |", "|---|---|---|---|---|---|---|---|---|"]
    for k, r in summary["runs"].items():
        qa, nv = r["queue_aware"], r["naive"]
        hv = r["headline_vs_stop"]
        lines.append(f"| {k} | {r['placements']:,} | {qa['fill_slices']:,} ({qa['filled_orders']:,}) | "
                     f"{qa['fill_rate']:.2%} | {nv['fill_slices']:,} ({nv['filled_orders']:,}) | {nv['fill_rate']:.2%} | "
                     f"{qa['censoring_rate']:.2%} | {r['rejection_rate']:.2%} | "
                     f"{hv['differ']:,} of {hv['orders_with_fills']:,} ({(hv['share_differ'] or 0):.2%}) |")
    return "\n".join(lines)


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbols", nargs="*", default=list(SYMBOLS))
    ap.add_argument("--latencies-ms", nargs="*", type=int, default=[x // MS for x in LATENCY_SWEEP_NS])
    ap.add_argument("--seed", type=int, default=CONFIG.placement_seed)
    ap.add_argument("--mean-ms", type=int, default=CONFIG.placement_mean_ns // MS)
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args(argv)
    l3, pub = build_event_log.raw_files()
    summary = run(l3, pub, args.symbols, [x * MS for x in args.latencies_ms], args.seed, args.mean_ms * MS,
                  args.force)
    print(format_summary(summary))
    print(json.dumps(summary["distribution_checks"], indent=1))


if __name__ == "__main__":
    main()
