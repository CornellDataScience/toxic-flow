"""Pipeline stage `toxicity`: pre-fill features and a first walk-forward toxicity model (Phase 3, D41).

    python scripts/toxicity.py [--force] [--no-depth] [--folds 6]

Needs the markouts stage (it runs it, and everything upstream, if its outputs are stale). Reads
data/derived/markouts/sim_fills.parquet, data/sim/<run_id>/orders.parquet and the event log, and writes
data/derived/toxicity/:

    features.parquet     one row per headline queue-aware fill: ids, label, net(1 s) and every feature
    predictions.parquet  out-of-sample probabilities from the model and the baseline, per fill
    results.json         AUCs (pooled, per fold, per symbol), the AUC difference with its block-bootstrap CI,
                         permutation importance, the screening table
    report.md            the same, readable
    provenance.json
"""

import argparse
import json
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e
sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_event_log
import markouts as markouts_stage
import simulate
from toxicflow import features as ft
from toxicflow import toxicity as tx
from toxicflow.bookquery import Books
from toxicflow.conventions import CONFIG, LATENCY_NS, SYMBOLS
from toxicflow.kraken.config import DATA_DIR
from toxicflow.parquet_io import content_hash, write_table
from toxicflow.provenance import is_current, write_provenance

STAGE = "toxicity"
DEFAULT_OUT = DATA_DIR / "derived" / "toxicity"
ID_COLUMNS = ["symbol", "side", "ts_ns", "order_id", "price", "qty", tx.LABEL, tx.NET, tx.ADVERSE]
EVENT_COLUMNS = ["symbol", "exchange_ts_ns", "valid", "at_touch", "delete_kind", "reduction_kind"]


def run(l3, pub, out: Path = DEFAULT_OUT, symbols=SYMBOLS, n_folds: int = tx.N_FOLDS, depth: bool = True,
        force: bool = False, quiet: bool = False) -> dict:
    markouts_stage.run(l3, pub, symbols=symbols, quiet=quiet)
    sim_dir = simulate.SIM_ROOT / simulate.run_id()
    cfg = {"symbols": list(symbols), "latency_ns": LATENCY_NS, "n_folds": n_folds, "embargo_ns": tx.EMBARGO_NS,
           "depth": depth, "features": ft.FEATURES, "baseline": ft.BASELINE_FEATURES, "seed": tx.SEED,
           "conventions": CONFIG.as_dict()}
    inputs = [markouts_stage.DEFAULT_OUT, sim_dir, build_event_log.DEFAULT_OUT]
    if not force and (out / "results.json").exists() and is_current(out, STAGE, cfg, inputs, code=[__file__]):
        if not quiet:
            print(f"toxicity: up to date in {out}", file=sys.stderr)
        return json.loads((out / "results.json").read_text())
    t0 = time.time()
    sim = pq.read_table(markouts_stage.DEFAULT_OUT / "sim_fills.parquet").to_pandas()
    fills = tx.headline_fills(sim)
    fills = fills[fills["symbol"].isin(symbols)]
    orders = pq.read_table(sim_dir / "orders.parquet").to_pandas()
    orders = orders[(orders["mode"] == "queue_aware") & (orders["latency_ns"] == LATENCY_NS)]
    events = pq.read_table(build_event_log.DEFAULT_OUT / "events.parquet", columns=EVENT_COLUMNS).to_pandas()
    books = Books.from_dirs()
    feats = ft.build_features(fills, books, orders, cancel_ts=ft.touch_cancel_times(events), depth=depth)
    table = pd.concat([fills[ID_COLUMNS], feats], axis=1).sort_values("ts_ns", kind="stable").reset_index(drop=True)
    res = tx.evaluate(table, n_folds=n_folds)
    preds = res.pop("predictions", None)
    out.mkdir(parents=True, exist_ok=True)
    hashes = {}
    for name, df in (("features", table), ("predictions", preds)):
        if df is None:
            continue
        t = pa.Table.from_pandas(df.reset_index(drop=True), preserve_index=False)
        write_table(t, out / f"{name}.parquet")
        hashes[name] = content_hash(t)
    res["content_hash"] = hashes
    res["seconds"] = round(time.time() - t0)
    (out / "results.json").write_text(json.dumps(res, indent=2, sort_keys=True, default=float) + "\n")
    (out / "report.md").write_text(tx.report_md(res))
    write_provenance(out, cfg, inputs, stage=STAGE, code=[__file__], extra={"content_hash": hashes})
    if not quiet:
        print(f"toxicity: built in {res['seconds']}s -> {out}", file=sys.stderr)
    return res


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbols", nargs="*", default=list(SYMBOLS))
    ap.add_argument("--folds", type=int, default=tx.N_FOLDS)
    ap.add_argument("--no-depth", action="store_true", help="skip the 5-level depth feature (one book walk)")
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args(argv)
    l3, pub = build_event_log.raw_files()
    res = run(l3, pub, symbols=args.symbols, n_folds=args.folds, depth=not args.no_depth, force=args.force)
    keys = ("n_rows", "toxic_share", "auc_baseline", "auc_model", "auc_diff")
    print(json.dumps({k: res.get(k) for k in keys}, indent=1, default=float))


if __name__ == "__main__":
    main()
