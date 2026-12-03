"""Placement schedules, generated from the clock only (never from book state or outcomes, §11.4)."""

from collections.abc import Iterable

import numpy as np

from .models import PlacementRequest, Side


class PlacementSchedule:
    """`poisson` is the study's schedule (D8); `regular` is kept for tests and examples."""

    @staticmethod
    def regular(
        symbols: Iterable[str],
        start_ns: int,
        end_ns: int,
        spacing_ns: int,
        sides: Iterable[Side] = (Side.BUY, Side.SELL),
    ) -> list[PlacementRequest]:
        """One request per (symbol, side) every `spacing_ns` in [start_ns, end_ns), sorted by time."""
        if spacing_ns <= 0 or end_ns < start_ns:
            raise ValueError(f"need spacing_ns > 0 and end_ns >= start_ns, got {spacing_ns}, {start_ns}..{end_ns}")
        symbols, sides = tuple(symbols), tuple(sides)
        return [
            PlacementRequest(f"{symbol}|{side.value}|{ts}", symbol, side, ts)
            for ts in range(start_ns, end_ns, spacing_ns)
            for symbol in symbols
            for side in sides
        ]

    @staticmethod
    def poisson(
        symbols: Iterable[str],
        start_ns: int,
        end_ns: int,
        mean_ns: int,
        seed: int,
        sides: Iterable[Side] = (Side.BUY, Side.SELL),
    ) -> list[PlacementRequest]:
        """Independent Poisson arrivals per (symbol, side) in [start_ns, end_ns) with mean gap `mean_ns` (D8).

        Each stream has its own generator, seeded by (seed, symbol index, side index), so adding a symbol or
        a side leaves the other streams' times unchanged. Placements may overlap. Sorted by time; ties keep
        the (symbol, side) order. Request ids are `<symbol>|<side>|<k>`.
        """
        if mean_ns <= 0 or end_ns < start_ns:
            raise ValueError(f"need mean_ns > 0 and end_ns >= start_ns, got {mean_ns}, {start_ns}..{end_ns}")
        symbols, sides = tuple(symbols), tuple(sides)
        out = []
        for i, symbol in enumerate(symbols):
            for j, side in enumerate(sides):
                rng = np.random.default_rng([seed, i, j])
                n_guess = int((end_ns - start_ns) / mean_ns * 1.2) + 100
                ts, t = [], start_ns
                while True:
                    gaps = np.ceil(rng.exponential(mean_ns, n_guess)).astype(np.int64)
                    times = t + np.cumsum(gaps)
                    keep = times[times < end_ns]
                    ts.extend(keep.tolist())
                    if len(keep) < len(times):
                        break
                    t = int(times[-1])
                out.extend(PlacementRequest(f"{symbol}|{side.value}|{k}", symbol, side, ts_)
                           for k, ts_ in enumerate(ts))
        out.sort(key=lambda r: r.ts_ns)  # stable: ties keep (symbol, side, k) order
        return out
