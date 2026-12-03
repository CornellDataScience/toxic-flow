"""Time BookQuery on the stored event log (M4 benchmark).

    python scripts/bench_bookquery.py                      # BTC/USD and ETH/USD, whole capture
    python scripts/bench_bookquery.py --symbols BTC/USD --checkpoint-every 500

Needs the `eventlog` and `validity` stages (scripts/build_event_log.py). For each symbol: load time
(Parquet read + one replay), peak RSS, then 10k random mid_at / mid_after / best_at / microprice_at
queries (vectorized and one at a time), 1k book_at and queue_ahead queries, and a 10-minute iter_book scan.
"""

import argparse
import resource
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # import toxicflow without pip install -e

from toxicflow.bookquery.adapter import load
from toxicflow.conventions import SYMBOLS


def timed(label: str, fn, n: int | None = None):
    t = time.perf_counter()
    out = fn()
    dt = time.perf_counter() - t
    per = f"  ({dt / n * 1e6:.2f} us/query)" if n else ""
    print(f"  {label:<40} {dt * 1e3:10.1f} ms{per}")
    return out


def peak_mb() -> float:
    r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return r / 2**20 if sys.platform == "darwin" else r / 2**10  # bytes on macOS, KiB on Linux


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--symbols", nargs="*", default=list(SYMBOLS))
    parser.add_argument("--checkpoint-every", type=int, default=2000)
    args = parser.parse_args()
    for sym in args.symbols:
        print(f"{sym} (checkpoint_every={args.checkpoint_every})")
        bq = timed("load (Parquet + replay + checkpoints)", lambda: load(sym, checkpoint_every=args.checkpoint_every))
        iv = np.array(bq.valid_intervals)
        print(f"  {len(bq.events):,} events, {len(bq._tob['ts']):,} messages, {len(bq.trades):,} trades, "
              f"{len(iv)} intervals covering {(iv[:, 1] - iv[:, 0]).sum() / 1e9 / 3600:.2f} h; "
              f"peak RSS so far {peak_mb():,.0f} MB")
        rng = np.random.default_rng(0)
        lo, hi = int(iv[0, 0]), int(iv[-1, 1])
        t10k = rng.integers(lo, hi, 10_000)
        t1k = rng.integers(lo, hi, 1_000)
        timed("mid_at x10k, one array call", lambda: bq.mid_at(t10k), 10_000)
        timed("mid_at x10k, scalar loop", lambda: [bq.mid_at(int(t)) for t in t10k], 10_000)
        timed("mid_after x10k (11 horizons)", lambda: bq.mid_after(t10k), 10_000)
        timed("best_at x10k, one array call", lambda: bq.best_at(t10k), 10_000)
        timed("microprice_at x10k, one array call", lambda: bq.microprice_at(t10k), 10_000)
        msgs = rng.choice(bq._tob["msg"], 10_000)
        timed("mid_pre x10k, one array call", lambda: bq.mid_pre(msgs), 10_000)
        timed("book_at x1k", lambda: [bq.book_at(int(t)) for t in t1k], 1_000)
        timed("queue_ahead x1k (whole best bid level)",
              lambda: [bq.queue_ahead("bid", b.bid_price, int(t)) for t in t1k if (b := bq.best_at(int(t)))], 1_000)
        steps = timed("iter_book over 10 minutes", lambda: sum(1 for _ in bq.iter_book(lo, lo + 600 * 10**9)))
        print(f"  ({steps:,} steps); peak RSS {peak_mb():,.0f} MB")
        del bq


if __name__ == "__main__":
    main()
