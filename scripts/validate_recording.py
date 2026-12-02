"""Replay recorded files offline and report data quality.

    python scripts/validate_recording.py data/raw/public/2026-10-14/*.jsonl.gz
    python scripts/validate_recording.py data/raw/l3/**/*.jsonl.gz

A quick health check for a new capture: files of either stream (l3 or public, told apart by their
directory) are run through toxicflow.validity, the one implementation of validity, and its coverage
summary is printed: per symbol and feed, checksum failures (the <0.1% desync OKR), resyncs, desyncs,
valid time, plus receive gaps (disconnects / downtime) and reconnects per stream. For the pipeline's
stored table use scripts/valid_intervals.py.
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e

from toxicflow.conventions import GAP_S, S
from toxicflow.validity import Validity, format_coverage


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("files", nargs="+", type=Path)
    parser.add_argument("--gap", type=float, default=GAP_S, help="receive silence that breaks validity (s)")
    args = parser.parse_args()
    files = sorted(args.files, key=lambda p: p.name)
    l3 = [p for p in files if p.name.startswith("l3_")]
    public = [p for p in files if p.name.startswith("public_")]
    other = [p for p in files if p not in l3 and p not in public]
    if other:
        sys.exit(f"not an l3_* or public_* recording: {', '.join(p.name for p in other)}")
    v = Validity.from_files(l3, public, gap_ns=int(args.gap * S))
    print(f"{len(l3)} l3 file(s), {len(public)} public file(s)\n")
    print(format_coverage(v.coverage))


if __name__ == "__main__":
    main()
