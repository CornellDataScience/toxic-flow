"""Pipeline stage `markouts`: markout columns on every fill population, from BookQuery only (M8).

    python scripts/markouts.py [--force]

Reads the simulator run (data/sim/<run_id>/fill_slices.parquet, orders.parquet) and the maker population
(data/derived/makers/), adds toxicflow.markouts columns, and writes data/derived/markouts/:

    sim_fills.parquet     every simulated fill slice (all latencies, modes and rules) with markouts
    maker_fills.parquet   real maker fills with markouts
    cancels.parquet       real cancels at the touch, marked like a fill at the cancelled price
    placebo.parquet       markouts from the placement decision times (same Poisson schedule, same sides), no fill
    (each also gets pre_vol_bps: realized volatility of 1 s mid changes over the 60 s before the fill)
    drops.csv             per population, symbol and horizon: rows without a markout (window left valid data)
    checks.json           the M8 checks, each with its numbers; the stage fails if one does not hold:
        sanity   volume-weighted mean adverse of headline queue-aware fills (D7 latency) is negative at 1 s
        placebo  the placebo mean's 95 % block-bootstrap CI contains 0 at every horizon (per symbol)
        shift    moving every headline fill 1 s later changes the mean adverse: the joint-bootstrap CI of
                 (shifted - original) excludes 0 at some horizon <= 1 s (an unchanged curve suggests lookahead)
    provenance.json

Drift adjustment: adverse_dadj_bps_<h> = adverse - placebo mean at h for the symbol and side.
"""

import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e
sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_event_log
import build_makers
import simulate
import valid_intervals
from toxicflow import markouts as mk
from toxicflow.bookquery import Books
from toxicflow.bootstrap import bootstrap_for
from toxicflow.conventions import CONFIG, HORIZONS_NS, LATENCY_NS, S, SYMBOLS, horizon_label
from toxicflow.kraken.config import DATA_DIR
from toxicflow.parquet_io import content_hash, write_table
from toxicflow.provenance import is_current, write_provenance
from toxicflow.simulate import HEADLINE_CROSS_RULE, QUEUE_AWARE

STAGE = "markouts"
DEFAULT_OUT = DATA_DIR / "derived" / "markouts"
SHIFT_NS = S


def headline(sim: pd.DataFrame) -> pd.DataFrame:
    return sim[(sim["mode"] == QUEUE_AWARE) & (sim["rule"] == HEADLINE_CROSS_RULE) & (sim["latency_ns"] == LATENCY_NS)]


def checks(sim: pd.DataFrame, plac: pd.DataFrame, books, symbols) -> dict:
    out = {"sanity": {}, "placebo": {}, "shift": {}}
    h1 = horizon_label(S)
    head = headline(sim)
    for sym in symbols:
        d = head[head["symbol"] == sym]
        bs = bootstrap_for(d["ts_ns"])
        est = {horizon_label(h): bs.mean(d["ts_ns"], d[f"adverse_bps_{horizon_label(h)}"], d["qty"]).as_dict()
               for h in HORIZONS_NS if h <= S}
        out["sanity"][sym] = {"mean_adverse_bps": est, "pass": bool(est[h1]["value"] < 0)}
        p = plac[plac["symbol"] == sym]
        pb = bootstrap_for(p["ts_ns"])
        pe = {horizon_label(h): pb.mean(p["ts_ns"], p[f"adverse_bps_{horizon_label(h)}"]).as_dict() for h in HORIZONS_NS}
        out["placebo"][sym] = {"mean_bps": pe, "pass": bool(all(not np.isfinite(v["low"]) or v["low"] <= 0 <= v["high"]
                                                                for v in pe.values()))}
        shifted = mk.add_markouts(d.assign(ts_ns=d["ts_ns"] + SHIFT_NS, msg_pos=pd.NA)[
            ["symbol", "side", "ts_ns", "price", "qty", "msg_pos"]].astype({"msg_pos": "Int64"}), books,
            [h for h in HORIZONS_NS if h <= S])
        jb = bootstrap_for(d["ts_ns"], d["ts_ns"])
        diffs = {}
        for h in HORIZONS_NS:
            if h > S:
                continue
            c = f"adverse_bps_{horizon_label(h)}"
            diffs[horizon_label(h)] = jb.diff(d["ts_ns"], shifted[c], d["ts_ns"], d[c], d["qty"], d["qty"]).as_dict()
        out["shift"][sym] = {"shift_ns": SHIFT_NS, "shifted_minus_original_bps": diffs,
                             "pass": bool(any(np.isfinite(v["low"]) and (v["low"] > 0 or v["high"] < 0)
                                              for v in diffs.values()))}
    out["pass"] = all(v["pass"] for part in ("sanity", "placebo", "shift") for v in out[part].values())
    return out


def run(l3, pub, out: Path = DEFAULT_OUT, symbols=SYMBOLS, force=False, quiet=False) -> dict:
    simulate.run(l3, pub, symbols=symbols, quiet=quiet)
    build_makers.run(l3, pub, symbols=symbols, quiet=quiet)
    sim_dir = simulate.SIM_ROOT / simulate.run_id()
    cfg = {"symbols": list(symbols), "horizons_ns": list(HORIZONS_NS), "fee_bps": CONFIG.fee_bps,
           "shift_ns": SHIFT_NS, "conventions": CONFIG.as_dict()}
    inputs = [build_event_log.DEFAULT_OUT, valid_intervals.DEFAULT_OUT, sim_dir, build_makers.DEFAULT_OUT]
    if not force and (out / "checks.json").exists() and is_current(out, STAGE, cfg, inputs, code=[__file__]):
        if not quiet:
            print(f"markouts: up to date in {out}", file=sys.stderr)
        return json.loads((out / "checks.json").read_text())
    t0 = time.time()
    books = Books.from_dirs()
    sim = pq.read_table(sim_dir / "fill_slices.parquet").to_pandas()
    orders = pq.read_table(sim_dir / "orders.parquet").to_pandas()
    mf = pq.read_table(build_makers.DEFAULT_OUT / build_makers.FILES["fills"]).to_pandas()
    cx = pq.read_table(build_makers.DEFAULT_OUT / build_makers.FILES["cancels"]).to_pandas()
    pops = {"sim_fills": sim, "maker_fills": mf, "cancels": cx}
    times = orders[(orders["mode"] == QUEUE_AWARE) & (orders["latency_ns"] == LATENCY_NS)]
    times = times[["symbol", "side", "decision_ts_ns"]].rename(columns={"decision_ts_ns": "ts_ns"}).reset_index(drop=True)
    plac = mk.placebo(times, books)
    out.mkdir(parents=True, exist_ok=True)
    drops, hashes = [], {}
    for name, df in pops.items():
        m = mk.drift_adjust(mk.add_markouts(df, books), plac)
        m["pre_vol_bps"] = mk.pre_fill_volatility(m, books)
        pops[name] = m
        d = mk.drop_counts(m, by=["symbol"])
        d.insert(0, "population", name)
        drops.append(d)
        t = pa.Table.from_pandas(m, preserve_index=False)
        write_table(t, out / f"{name}.parquet")
        hashes[name] = content_hash(t)
    t = pa.Table.from_pandas(plac, preserve_index=False)
    write_table(t, out / "placebo.parquet")
    hashes["placebo"] = content_hash(t)
    pd.concat(drops, ignore_index=True).to_csv(out / "drops.csv", index=False)
    res = checks(pops["sim_fills"], plac, books, symbols)
    res["content_hash"] = hashes
    res["seconds"] = round(time.time() - t0)
    (out / "checks.json").write_text(json.dumps(res, indent=2, sort_keys=True, default=float) + "\n")
    write_provenance(out, cfg, inputs, stage=STAGE, code=[__file__], extra={"content_hash": hashes})
    if not res["pass"]:
        raise AssertionError(f"markout checks failed: see {out / 'checks.json'}")
    if not quiet:
        print(f"markouts: built in {res['seconds']}s -> {out}", file=sys.stderr)
    return res


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbols", nargs="*", default=list(SYMBOLS))
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args(argv)
    l3, pub = build_event_log.raw_files()
    res = run(l3, pub, symbols=args.symbols, force=args.force)
    print(json.dumps({k: res[k] for k in ("sanity", "placebo", "shift", "pass")}, indent=1, default=float))


if __name__ == "__main__":
    main()
