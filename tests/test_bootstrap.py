"""Block bootstrap (D14, §4.6): intervals widen under autocorrelation, joint resampling for comparisons."""

import numpy as np
import pytest

from toxicflow.bootstrap import BlockBootstrap, bootstrap_for

S = 1_000_000_000


def ar1(n, phi, seed=0):
    rng = np.random.default_rng(seed)
    e = rng.normal(size=n)
    x = np.empty(n)
    x[0] = e[0]
    for i in range(1, n):
        x[i] = phi * x[i - 1] + e[i]
    return x


def test_autocorrelated_data_gets_a_wider_interval_than_iid():
    """One observation a second for 10 hours, AR(1) with phi = 0.98: 5-minute blocks keep the dependence, an
    i.i.d. bootstrap (one block per observation) does not, so its interval is far too narrow."""
    n = 36_000
    ts = np.arange(n, dtype=np.int64) * S
    x = ar1(n, 0.98)
    block = BlockBootstrap(ts).mean(ts, x)
    iid = BlockBootstrap(ts, block_ns=1).mean(ts, x)
    assert block.blocks == 120 and iid.blocks == n
    assert block.value == pytest.approx(iid.value)
    assert (block.high - block.low) > 3 * (iid.high - iid.low)
    # with independent data both widths agree
    y = np.random.default_rng(1).normal(size=n)
    wb, wi = BlockBootstrap(ts).mean(ts, y), BlockBootstrap(ts, block_ns=1).mean(ts, y)
    assert (wb.high - wb.low) == pytest.approx(wi.high - wi.low, rel=0.25)


def test_weighted_mean_share_and_determinism():
    ts = np.arange(1000, dtype=np.int64) * S
    x = np.where(np.arange(1000) % 2 == 0, 1.0, 3.0)
    w = np.where(np.arange(1000) % 2 == 0, 3.0, 1.0)
    bs = BlockBootstrap(ts)
    assert bs.mean(ts, x, w).value == pytest.approx((1 * 3 + 3 * 1) / 4)
    assert bs.share(ts, x > 2).value == pytest.approx(0.5)
    a, b = BlockBootstrap(ts).mean(ts, x), BlockBootstrap(ts).mean(ts, x)
    assert (a.low, a.high) == (b.low, b.high)  # fixed seed
    assert BlockBootstrap(ts, seed=8).mean(ts, ar1(1000, 0.5)).low != BlockBootstrap(ts).mean(ts, ar1(1000, 0.5)).low


def test_difference_resamples_the_same_blocks_for_both_populations():
    """b = a + 1 at the same times: the shared shocks cancel, so the joint interval of the difference is a point."""
    ts = np.arange(5000, dtype=np.int64) * S
    a = ar1(5000, 0.95)
    bs = bootstrap_for(ts, ts)
    d = bs.diff(ts, a + 1, ts, a)
    assert d.value == pytest.approx(1.0) and d.low == pytest.approx(1.0) and d.high == pytest.approx(1.0)
    assert bs.mean(ts, a).high - bs.mean(ts, a).low > 0.1


def test_any_statistic_and_thin_flags():
    ts = np.arange(3000, dtype=np.int64) * S
    x = np.random.default_rng(2).normal(size=3000)
    bs = BlockBootstrap(ts, n_boot=200)
    med = bs.stat(np.median, ts, x)
    assert med.low < med.value < med.high and med.blocks == 10
    assert med.thin  # fewer than 20 blocks
    assert not BlockBootstrap(np.arange(30_000) * S).mean(np.arange(30_000) * S, np.ones(30_000)).thin
    with pytest.raises(ValueError):
        bs.mean(np.array([10**15]), np.array([1.0]))  # a time outside the plan's blocks
