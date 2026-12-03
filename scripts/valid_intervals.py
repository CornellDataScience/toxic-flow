"""Pipeline stage `validity`: when can the recorded data be trusted?

    python scripts/valid_intervals.py                 # every file under data/raw/{l3,public}
    python scripts/valid_intervals.py --list          # also print every interval
    python scripts/valid_intervals.py --force         # rebuild even if the output is current

Runs toxicflow.validity (the one implementation, DECISIONS.md D1 to D4) over the L3 and
public recordings and writes, under --out (default data/derived/validity/):

    valid_intervals.parquet  one row per valid interval: symbol, feed (l3 | l2 | trades), start_ns,
                             end_ns (exchange time, inclusive), start_reason, end_reason,
                             start_recv_ns, end_recv_ns, start_pos, end_pos, items, resyncs
    coverage.json            checksum pass rates, desyncs, gaps, reconnects, continuous vs breaking
                             resyncs, % valid time, interval-length distribution
    provenance.json          inputs, config and code that produced them

The output is skipped when provenance.json shows the same inputs, config and code.
"""

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e

from toxicflow.conventions import CONFIG, GAP_NS, S, SYMBOLS
from toxicflow.kraken.config import DATA_DIR
from toxicflow.provenance import is_current, write_provenance
from toxicflow.validity import TABLE_FILE, Validity, format_coverage

STAGE = "validity"
DEFAULT_OUT = DATA_DIR / "derived" / "validity"


def utc(ns: int) -> str:
    return datetime.fromtimestamp(ns / 1e9, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def stage_config(symbols) -> dict:
    return {"symbols": list(symbols), "gap_ns": GAP_NS, "conventions": CONFIG.as_dict()}


def run(l3_files, public_files, out: Path, symbols=SYMBOLS, force: bool = False, quiet: bool = False) -> Validity:
    """Build (or reuse) the validity table for these recordings. Returns it."""
    inputs = [*l3_files, *public_files]
    cfg = stage_config(symbols)
    if not force and (out / TABLE_FILE).exists() and is_current(out, STAGE, cfg, inputs, code=[__file__]):
        if not quiet:
            print(f"validity: up to date in {out}", file=sys.stderr)
        return Validity.read(out)
    t0 = time.time()
    v = Validity.from_files(l3_files, public_files, symbols=symbols, gap_ns=GAP_NS)
    v.write(out)
    write_provenance(out, cfg, inputs, stage=STAGE, code=[__file__],
                     extra={"rows": len(v.table), "content_hash": v.content_hash(), "seconds": round(time.time() - t0)})
    if not quiet:
        print(f"validity: built in {time.time() - t0:.0f}s -> {out}", file=sys.stderr)
    return v


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--l3", nargs="*", type=Path, help="L3 .jsonl.gz files (default: all under data/raw/l3/)")
    parser.add_argument("--public", nargs="*", type=Path,
                        help="public .jsonl.gz files (default: all under data/raw/public/)")
    parser.add_argument("--symbols", nargs="*", default=list(SYMBOLS))
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--force", action="store_true", help="rebuild even if the output is current")
    parser.add_argument("--list", action="store_true", help="print every interval")
    args = parser.parse_args(argv)

    raw = DATA_DIR / "raw"
    l3 = sorted(args.l3 if args.l3 is not None else (raw / "l3").glob("*/*.jsonl.gz"), key=lambda p: p.name)
    pub = sorted(args.public if args.public is not None else (raw / "public").glob("*/*.jsonl.gz"),
                 key=lambda p: p.name)
    if not l3:
        sys.exit(f"no L3 files found under {raw / 'l3'}")
    v = run(l3, pub, args.out, args.symbols, args.force)
    if args.list:
        for r in v.table.itertuples():
            print(f"{r.feed:6} {r.symbol:8} {utc(r.start_ns)} {utc(r.end_ns)} {(r.end_ns - r.start_ns) / S:10.1f}s "
                  f"{r.start_reason:>14} -> {r.end_reason:<14} items {r.items:>8} resyncs {r.resyncs}")
    print(format_coverage(v.coverage))


if __name__ == "__main__":
    main()
