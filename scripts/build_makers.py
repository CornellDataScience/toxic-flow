"""Pipeline stage `makers`: the real maker population from the event log (M9).

    python scripts/build_makers.py [--force]

Writes data/derived/makers/: maker_orders.parquet, maker_fills.parquet, cancels.parquet (toxicflow/makers.py
documents every column), summary.json (counts, outcome and flag shares, reconciliation of maker fill volume
against trade volume minus hidden liquidity) and provenance.json. Fails if the reconciliation is off by more
than 0.5 %.
"""

import argparse
import json
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e
sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_event_log
import valid_intervals
from toxicflow import makers
from toxicflow.bookquery import Books
from toxicflow.conventions import CONFIG, SYMBOLS
from toxicflow.kraken.config import DATA_DIR
from toxicflow.parquet_io import content_hash, write_table
from toxicflow.provenance import is_current, write_provenance
from toxicflow.validity import Validity

STAGE = "makers"
DEFAULT_OUT = DATA_DIR / "derived" / "makers"
FILES = {"orders": "maker_orders.parquet", "fills": "maker_fills.parquet", "cancels": "cancels.parquet"}
TOLERANCE = 0.005


def shares(df: pd.DataFrame, cols) -> dict:
    return {c: float(df[c].mean()) if len(df) else None for c in cols}


def run(l3, pub, out: Path = DEFAULT_OUT, symbols=SYMBOLS, force=False, quiet=False) -> dict:
    build_event_log.run(l3, pub, symbols=symbols, quiet=quiet)
    cfg = {"symbols": list(symbols), "tolerance": TOLERANCE, "conventions": CONFIG.as_dict()}
    inputs = [build_event_log.DEFAULT_OUT, valid_intervals.DEFAULT_OUT]
    if not force and (out / "summary.json").exists() and is_current(out, STAGE, cfg, inputs, code=[__file__]):
        if not quiet:
            print(f"makers: up to date in {out}", file=sys.stderr)
        return json.loads((out / "summary.json").read_text())
    t0 = time.time()
    validity = Validity.read(valid_intervals.DEFAULT_OUT)
    books = Books.from_dirs()
    parts = {k: [] for k in FILES}
    summary = {"symbols": {}}
    for sym in symbols:
        p = books.meta["pairs"][sym]
        ev = makers.read_events(build_event_log.DEFAULT_OUT, sym)
        tr = makers.read_trades(build_event_log.DEFAULT_OUT, sym)
        pop = makers.build(ev, tr, makers.interval_of_msg(validity, sym), int(p["price_precision"]),
                           int(p["qty_precision"]), books=books[sym])
        del ev
        for k in FILES:
            parts[k].append(pop[k])
        o, f, c = pop["orders"], pop["fills"], pop["cancels"]
        rec = makers.reconcile(f, tr)
        summary["symbols"][sym] = {
            "orders": len(o), "fills": len(f), "cancels_at_touch": len(c),
            "outcomes": {k: int(v) for k, v in o["outcome"].value_counts().items()},
            "order_flags": shares(o, ["present_at_start", "entered_as_refill", "add_old_ts", "joined_best"]),
            "fill_flags": shares(f, ["present_at_start", "ambiguous", "completed", "joined_best"]),
            "fills_with_event": float(f["event_id"].notna().mean()) if len(f) else None,
            "events_clearing_best": float(f.drop_duplicates("event_id")["event_cleared_best"].mean()) if len(f) else None,
            "reconciliation": rec,
        }
    out.mkdir(parents=True, exist_ok=True)
    hashes = {}
    for k, name in FILES.items():
        t = pa.Table.from_pandas(pd.concat(parts[k], ignore_index=True), preserve_index=False)
        write_table(t, out / name)
        hashes[k] = content_hash(t)
    summary["content_hash"] = hashes
    summary["seconds"] = round(time.time() - t0)
    (out / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True, default=str) + "\n")
    write_provenance(out, cfg, inputs, stage=STAGE, code=[__file__], extra={"content_hash": hashes})
    bad = {s: v["reconciliation"]["rel_diff"] for s, v in summary["symbols"].items()
           if v["reconciliation"]["rel_diff"] is None or abs(v["reconciliation"]["rel_diff"]) > TOLERANCE}
    if bad:
        raise AssertionError(f"maker fill volume does not reconcile with trades minus hidden liquidity: {bad}")
    if not quiet:
        print(f"makers: built in {summary['seconds']}s -> {out}", file=sys.stderr)
    return summary


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbols", nargs="*", default=list(SYMBOLS))
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args(argv)
    l3, pub = build_event_log.raw_files()
    print(json.dumps(run(l3, pub, symbols=args.symbols, force=args.force)["symbols"], indent=1, default=str))


if __name__ == "__main__":
    main()
