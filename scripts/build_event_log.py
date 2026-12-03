"""Pipeline stage `eventlog`: every L3 order event and every trade, matched to each other.

    python scripts/build_event_log.py            # every file under data/raw/{l3,public}
    python scripts/build_event_log.py --force    # rebuild even if the output is current

Writes, under --out (default data/derived/eventlog/), the tables documented in
toxicflow/kraken/eventlog.py:

    events.parquet       one row per L3 order event (snapshot orders included), labeled
    trades.parquet       one row per trade, with the reductions it explains and hidden_liquidity
    top_of_book.parquet  best bid/ask, sizes, mid, spread, microprice on every change
    summary.json         reconciliation checks; warns when the unknown or hidden share is above 3%
    provenance.json      inputs, config, code, row counts and content hashes

Validity comes from the `validity` stage (scripts/valid_intervals.py), built first if missing or stale.
"""

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e
sys.path.insert(0, str(Path(__file__).resolve().parent))

import valid_intervals
from toxicflow.conventions import CONFIG, GAP_NS, SYMBOLS
from toxicflow.execsim.reader import RecordingReader
from toxicflow.execsim.trades import DEFAULT_TOLERANCE, TradeIndex
from toxicflow.kraken.config import DATA_DIR
from toxicflow.kraken.eventlog import EVENTS_FILE, READD_WINDOW_NS, REENTRY_AGE_NS, SUMMARY_FILE, build
from toxicflow.provenance import is_current, write_provenance

STAGE = "eventlog"
DEFAULT_OUT = DATA_DIR / "derived" / "eventlog"


def stage_config(symbols) -> dict:
    return {"symbols": list(symbols), "gap_ns": GAP_NS, "reentry_age_ns": REENTRY_AGE_NS,
            "readd_window_ns": READD_WINDOW_NS, "match_before_ns": DEFAULT_TOLERANCE.before_ns,
            "match_after_ns": DEFAULT_TOLERANCE.after_ns, "conventions": CONFIG.as_dict()}


def raw_files(raw: Path = DATA_DIR / "raw") -> tuple[list[Path], list[Path]]:
    l3 = sorted((raw / "l3").glob("*/*.jsonl.gz"), key=lambda p: p.name)
    pub = sorted((raw / "public").glob("*/*.jsonl.gz"), key=lambda p: p.name)
    return l3, pub


def run(l3_files, public_files, out: Path = DEFAULT_OUT, symbols=SYMBOLS, force: bool = False,
        validity_dir: Path = valid_intervals.DEFAULT_OUT, quiet: bool = False) -> dict:
    """Build (or reuse) the event log. Returns the summary dict."""
    validity = valid_intervals.run(l3_files, public_files, validity_dir, symbols, force=False, quiet=quiet)
    inputs = [*l3_files, *public_files, validity_dir / valid_intervals.TABLE_FILE]
    cfg = stage_config(symbols)
    if not force and (out / EVENTS_FILE).exists() and is_current(out, STAGE, cfg, inputs, code=[__file__]):
        if not quiet:
            print(f"eventlog: up to date in {out}", file=sys.stderr)
        return json.loads((out / SUMMARY_FILE).read_text())
    t0 = time.time()
    trades = TradeIndex.from_files(public_files, symbols, gap_ns=GAP_NS)
    res = build(RecordingReader(files=l3_files, stream="l3", gap_ns=GAP_NS), trades, validity, out, symbols)
    summary = res["summary"]
    rows = {s: v["rows"]["events"] for s, v in summary["symbols"].items()}
    write_provenance(out, cfg, inputs, stage=STAGE, code=[__file__], extra={"rows": rows, "content_hash": summary["content_hash"],
                                                           "seconds": round(time.time() - t0)})
    if not quiet:
        print(f"eventlog: built in {time.time() - t0:.0f}s -> {out}", file=sys.stderr)
    return summary


def format_summary(summary: dict) -> str:
    lines = []
    for sym, s in summary["symbols"].items():
        r = s["reductions_valid"]
        rt = s["reductions_valid_at_touch"]
        t = s["trades"]
        lines.append(f"{sym}: {s['rows']['events']:,} events ({s['rows']['valid']:,} valid); "
                     f"rows == raw events: {s['rows'].get('rows_equal_raw_events')}")
        lines.append("  reductions (valid)   n {:>10,}  ".format(r["n"]) + "  ".join(
            f"{k} {v:.2%}" for k, v in r["share_count"].items()))
        lines.append("  ... at the touch     n {:>10,}  ".format(rt["n"]) + "  ".join(
            f"{k} {v:.2%}" for k, v in rt["share_count"].items()))
        lines.append(f"  trades in valid L3: {t['l3_valid']:,}; hidden liquidity {t['hidden_liquidity']:,} "
                     f"({(t['hidden_share'] or 0):.2%}); unmatched volume {(t['unmatched_volume_share'] or 0):.2%}")
        lines.append(f"  adds: {s['add_evidence_valid']}")
    for w in summary["warnings"]:
        lines.append(f"WARNING {w}")
    return "\n".join(lines)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--symbols", nargs="*", default=list(SYMBOLS))
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--validity", type=Path, default=valid_intervals.DEFAULT_OUT)
    parser.add_argument("--force", action="store_true", help="rebuild even if the output is current")
    args = parser.parse_args(argv)
    l3, pub = raw_files()
    if not l3:
        sys.exit(f"no L3 files found under {DATA_DIR / 'raw' / 'l3'}")
    summary = run(l3, pub, args.out, args.symbols, args.force, args.validity)
    print(format_summary(summary))


if __name__ == "__main__":
    main()
