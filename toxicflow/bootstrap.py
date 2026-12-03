"""Block bootstrap on exchange-time blocks (D14): the one way this project puts a confidence interval on a number.

Observations are grouped into blocks of `block_ns` exchange time (default 5 minutes). A replicate draws as many
blocks as there are non-empty blocks, with replacement, and keeps every observation of each drawn block, so
dependence inside a block (fills from one sweep, overlapping orders, a trending minute) stays intact. B = 1000
replicates with a fixed seed; the interval is the 2.5 % / 97.5 % percentile of the replicates.

    bs = BlockBootstrap(ts_ns)                           # blocks from the observations' times
    bs.mean(x, w=None)                                   # weighted mean
    bs.share(flag)                                       # share of True (a mean of 0/1)
    bs.diff(x_a, ts_a, x_b, ts_b)                        # mean(a) - mean(b), blocks resampled jointly
    bs.stat(fn, *columns)                                # any statistic of the resampled rows

Comparisons between populations resample the same blocks for both (`diff`, or `Joint`): a block drawn twice
counts twice in both populations. Every result is an `Estimate` (value, low, high, n, blocks); `thin` flags fewer
than 200 observations or 20 blocks (M10).
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass

import numpy as np

from toxicflow.conventions import CONFIG

BLOCK_NS = CONFIG.bootstrap_block_ns
N_BOOT = CONFIG.bootstrap_n
SEED = CONFIG.bootstrap_seed
LEVEL = 0.95
THIN_N, THIN_BLOCKS = 200, 20


@dataclass(frozen=True)
class Estimate:
    value: float
    low: float
    high: float
    n: int
    blocks: int

    @property
    def thin(self) -> bool:
        return self.n < THIN_N or self.blocks < THIN_BLOCKS

    @property
    def excludes_zero(self) -> bool:
        return bool(self.low > 0 or self.high < 0)

    def as_dict(self) -> dict:
        return {"value": self.value, "low": self.low, "high": self.high, "n": self.n, "blocks": self.blocks,
                "thin": self.thin}


NAN = Estimate(float("nan"), float("nan"), float("nan"), 0, 0)


def block_ids(ts_ns, block_ns: int = BLOCK_NS) -> np.ndarray:
    return np.asarray(ts_ns, dtype=np.int64) // block_ns


class BlockBootstrap:
    """Resampling plan over the blocks of one or more populations (blocks are absolute time windows, so two
    populations on the same clock share them)."""

    def __init__(self, ts_ns, block_ns: int = BLOCK_NS, n_boot: int = N_BOOT, seed: int = SEED):
        self.block_ns, self.n_boot = block_ns, n_boot
        self.blocks = np.unique(block_ids(ts_ns, block_ns))
        rng = np.random.default_rng(seed)
        k = len(self.blocks)
        # counts[b, j]: how many times block j is drawn in replicate b (multinomial = k draws with replacement)
        self.counts = rng.multinomial(k, np.full(k, 1.0 / k), size=n_boot) if k else np.zeros((n_boot, 0))

    def _index(self, ts_ns) -> np.ndarray:
        j = np.searchsorted(self.blocks, block_ids(ts_ns, self.block_ns))
        if len(j) and (j.max(initial=0) >= len(self.blocks) or (self.blocks[j] != block_ids(ts_ns, self.block_ns)).any()):
            raise ValueError("observations outside the bootstrap's blocks: build it from all populations' times")
        return j

    def _sums(self, ts_ns, values: np.ndarray) -> np.ndarray:
        return np.bincount(self._index(ts_ns), weights=values, minlength=len(self.blocks))

    def ratio_reps(self, ts_ns, num, den) -> tuple[float, np.ndarray]:
        """Point value and replicates of sum(num) / sum(den)."""
        num, den = np.asarray(num, float), np.asarray(den, float)
        sn, sd = self._sums(ts_ns, num), self._sums(ts_ns, den)
        with np.errstate(invalid="ignore", divide="ignore"):
            reps = (self.counts @ sn) / (self.counts @ sd)
            point = sn.sum() / sd.sum() if sd.sum() else np.nan
        return float(point), reps

    def _estimate(self, point, reps, n, ts_ns) -> Estimate:
        if n == 0 or not np.isfinite(point):
            return Estimate(float(point) if n else np.nan, np.nan, np.nan, int(n), 0)
        a = (1 - LEVEL) / 2
        lo, hi = np.nanpercentile(reps, [100 * a, 100 * (1 - a)])
        return Estimate(float(point), float(lo), float(hi), int(n), int(len(np.unique(block_ids(ts_ns, self.block_ns)))))

    def mean(self, ts_ns, x, w=None) -> Estimate:
        x = np.asarray(x, float)
        w = np.ones_like(x) if w is None else np.asarray(w, float)
        keep = np.isfinite(x) & np.isfinite(w)
        ts, x, w = np.asarray(ts_ns)[keep], x[keep], w[keep]
        if not len(x):
            return NAN
        point, reps = self.ratio_reps(ts, x * w, w)
        return self._estimate(point, reps, len(x), ts)

    def share(self, ts_ns, flag, w=None) -> Estimate:
        return self.mean(ts_ns, np.asarray(flag, float), w)

    def diff(self, ts_a, x_a, ts_b, x_b, w_a=None, w_b=None) -> Estimate:
        """mean(a) - mean(b) with the same blocks drawn for both populations."""
        xa, xb = np.asarray(x_a, float), np.asarray(x_b, float)
        wa = np.ones_like(xa) if w_a is None else np.asarray(w_a, float)
        wb = np.ones_like(xb) if w_b is None else np.asarray(w_b, float)
        ka, kb = np.isfinite(xa) & np.isfinite(wa), np.isfinite(xb) & np.isfinite(wb)
        ta, tb = np.asarray(ts_a)[ka], np.asarray(ts_b)[kb]
        if not ka.any() or not kb.any():
            return NAN
        pa, ra = self.ratio_reps(ta, xa[ka] * wa[ka], wa[ka])
        pb, rb = self.ratio_reps(tb, xb[kb] * wb[kb], wb[kb])
        return self._estimate(pa - pb, ra - rb, int(ka.sum() + kb.sum()), np.concatenate([ta, tb]))

    def stat(self, fn: Callable[..., float], ts_ns, *columns: Sequence) -> Estimate:
        """Any statistic of the rows: fn(*resampled columns) on every replicate (slower: one call per replicate)."""
        ts = np.asarray(ts_ns)
        cols = [np.asarray(c) for c in columns]
        j = self._index(ts)
        order = np.argsort(j, kind="stable")
        starts = np.searchsorted(j[order], np.arange(len(self.blocks) + 1))
        rows_of = [order[starts[b]:starts[b + 1]] for b in range(len(self.blocks))]
        point = fn(*cols)
        reps = np.empty(self.n_boot)
        for r in range(self.n_boot):
            idx = np.concatenate([np.tile(rows_of[b], c) for b, c in enumerate(self.counts[r]) if c and len(rows_of[b])]
                                 or [np.array([], dtype=int)])
            reps[r] = fn(*(c[idx] for c in cols)) if len(idx) else np.nan
        return self._estimate(point, reps, len(ts), ts)


def bootstrap_for(*ts_arrays, **kw) -> BlockBootstrap:
    """One plan over the union of several populations' times (for joint comparisons)."""
    return BlockBootstrap(np.concatenate([np.asarray(t, dtype=np.int64) for t in ts_arrays]), **kw)
