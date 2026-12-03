"""Simulated passive orders on the recorded book (M7): queue-aware and naive fills on the same placements.

One run = one latency. Placements are Poisson per side per symbol (D8); every placement joins our side's best
price (D9: JoinBestStrategy, fixed size, 60 s timeout) after the latency (D7). The replay is execsim's
HistoricalReplayEngine (SimL3Book, the shared validity table, QueueTracker). Trade evidence comes from the one
matcher (D29) run inline, in stream order, on every plausible execution of every trusted item: exactly what
the event log does, so a simulated fill is backed by the same labels as `events.parquet`.

Modes on the identical orders:

    queue_aware  settle(order, HEADLINE_POLICY, with_trades=True, cross_rule=HEADLINE_CROSS_RULE) (D10, D38):
                 trade-confirmed or trade-plausible volume that reaches us after the queue ahead is gone, plus
                 a crossing arrival up to its own size. The `stop` bound is settled alongside (stop_* columns,
                 and its slices with rule="stop").
    naive        D11: the first trade at or through our price on our side after arrival fills the whole order.
                 Same window as the queue-aware order (arrival to timeout, cut at a data break).

Outputs (one table per run directory, all latencies in one file):

    orders.parquet       one row per order per mode
    fill_slices.parquet  one row per fill slice (per settlement rule for queue_aware)

Invariants are asserted on every order (InvariantError). A run is deterministic: same seed, same inputs,
same tables (content hash in the summary).
"""

from __future__ import annotations

import bisect
import hashlib
from collections import Counter
from dataclasses import dataclass
from decimal import Decimal

import numpy as np
import pandas as pd

from toxicflow.conventions import MS, S
from toxicflow.validity import L3, Validity

from .execsim.config import SimConfig
from .execsim.execution import FillRecorder, HEADLINE_CROSS_RULE, settle
from .execsim.models import EndReason, Evidence, EvidencePart, Mechanism, PlacementRequest, Side, SkipReason
from .execsim.queue_tracker import _ref
from .execsim.replay import HistoricalReplayEngine
from .execsim.strategies import JoinBestStrategy
from .execsim.trades import Attributor, TradeIndex, is_plausible_execution

QUEUE_AWARE, NAIVE = "queue_aware", "naive"
MODES = (QUEUE_AWARE, NAIVE)
STOP_RULE = "stop"
# D38: the queue-aware headline counts trade-confirmed and trade-plausible slices: exactly the reductions the
# event log labels `fill`. L3-only labels (MODIFY_DOWN, DELETE_AMBIGUOUS) never count when trades are known.
HEADLINE_POLICY = "balanced"
OUTCOMES = ("filled", "partial", "timeout", "rejected", "censored")


class InvariantError(AssertionError):
    pass


# ----------------------------------------------------------------------------------------------- engine


class _ItemAttribution:
    """TradeAttribution-compatible `parts_for` over the item being routed (filled by SimEngine._route)."""

    def __init__(self):
        self.current: dict[tuple, tuple[str, Decimal, tuple[EvidencePart, ...]]] = {}

    def parts_for(self, ref, ev, volume, mechanism):
        if mechanism is Mechanism.CROSS_ARRIVAL:
            return (EvidencePart(volume, Evidence.L3_CROSS_ARRIVAL),)
        order_id, vol, parts = self.current[ref]
        if order_id != ev.order_id or vol != volume:
            raise InvariantError(f"reach {ref} is not the attributed reduction ({order_id}, {vol})")
        return parts


class SimEngine(HistoricalReplayEngine):
    """The replay engine plus inline trade attribution and the per-item queue invariant."""

    def __init__(self, cfg: SimConfig, schedule, trades: TradeIndex, validity: Validity):
        self.attributor = Attributor(trades)
        self.item_parts = _ItemAttribution()
        self.recorder = FillRecorder(self.item_parts)
        self.reach_info: dict[tuple[str, tuple], int] = {}  # (order id, event ref) -> message position
        self.checks = Counter()
        super().__init__(cfg, [JoinBestStrategy()], schedule, on_reach=self._on_reach, validity=validity)

    def _on_reach(self, order, reach, ev):
        self.recorder(order, reach, ev)
        self.reach_info[(order.order_id, reach.ref)] = ev.position.pos

    def _route(self, s, book, ts):
        cur = self.item_parts.current = {}
        for ev in book.last_events:  # every plausible execution, in stream order, live orders or not (D29)
            if is_plausible_execution(ev):
                cur[_ref(ev)] = (ev.order_id, ev.reduction, self.attributor.attribute(ev, s.symbol, ts))
        before = [(o, o.tracker.ahead_qty) for o in s.live.values()]
        super()._route(s, book, ts)
        for o, q in before:  # invariant: queue ahead never increases and never goes negative
            t = o.tracker
            if t.invalidated is not None:
                continue
            self.checks["ahead"] += 1
            if t.ahead_qty > q or t.ahead_qty < 0:
                raise InvariantError(f"{o.order_id}: queue ahead went from {q} to {t.ahead_qty} at {ts}")


# ----------------------------------------------------------------------------------------------- schedule


def poisson_schedule(symbols, start_ns: int, end_ns: int, mean_ns: int, seed: int) -> list[PlacementRequest]:
    """PlacementSchedule.poisson (D8), re-exported for the stage."""
    from .execsim.schedule import PlacementSchedule
    return PlacementSchedule.poisson(symbols, start_ns, end_ns, mean_ns, seed)


# ----------------------------------------------------------------------------------------------- one run


@dataclass
class RunResult:
    orders: pd.DataFrame
    slices: pd.DataFrame
    summary: dict


ORDER_COLUMNS = ["order_id", "request_id", "symbol", "side", "latency_ns", "decision_ts_ns", "arrival_ts_ns", "price",
                 "qty", "skip_reason", "end_reason", "queue_ahead_qty", "queue_ahead_orders", "touch_qty", "end_ts_ns",
                 "mode", "outcome", "filled_qty", "first_fill_ts_ns", "full_fill_ts_ns", "stop_filled_qty",
                 "stop_first_fill_ts_ns", "cross_ts_ns"]
ORDER_INT_COLUMNS = ("end_ts_ns", "first_fill_ts_ns", "full_fill_ts_ns", "stop_first_fill_ts_ns", "cross_ts_ns")
SLICE_COLUMNS = ["mode", "latency_ns", "rule", "order_id", "symbol", "side", "ts_ns", "msg_pos", "price", "qty",
                 "mechanism", "evidence", "trade_ids", "trade_qty", "through"]


def frame(rows: list[dict], columns, int_columns=()) -> pd.DataFrame:
    """DataFrame from row dicts; nullable integer columns go straight to Int64 (never through float, which
    would lose nanoseconds)."""
    df = pd.DataFrame(rows, columns=columns)
    for c in int_columns:
        df[c] = pd.array([r.get(c) for r in rows], dtype="Int64")
    return df


def _naive_fill(o, trades, times):
    """D11: first trade on our book side at or through our price in [arrival, window end)."""
    stop = o.end_ts
    sign = o.side.sign
    for i in range(bisect.bisect_left(times, o.inserted_ts), len(trades)):
        t = trades[i]
        if t.ts_ns >= stop:
            return None
        if t.maker_book_side == o.book_side and sign * (t.price - o.price) <= 0:
            return t
    return None


def _outcome(filled: Decimal, qty: Decimal, observed_to_timeout: bool) -> str:
    if filled == qty:
        return "filled"
    if filled > 0:
        return "partial"
    return "timeout" if observed_to_timeout else "censored"


def simulate(cfg: SimConfig, schedule, l3_files, trades: TradeIndex, validity: Validity) -> RunResult:
    """One latency: replay, settle both rules, naive fills, invariants. Tables use float prices/quantities."""
    eng = SimEngine(cfg, schedule, trades, validity)
    result = eng.run(l3_files)
    lat = cfg.latency_ns
    by_id = {sym: {t.trade_id: t for t in ts if t.trade_id is not None} for sym, ts in trades.trades.items()}
    times = {sym: [t.ts_ns for t in ts] for sym, ts in trades.trades.items()}
    order_rows, slice_rows = [], []
    checks = Counter(eng.checks)
    not_placed = Counter(f"{s.reason.value}" for s in result.skips)

    def slice_row(o, mode, rule, ts, qty, mech, evidence, trade_ids, trade_qty, msg_pos, through):
        if ts < o.inserted_ts:
            raise InvariantError(f"{o.order_id}: fill at {ts} before arrival {o.inserted_ts}")
        if validity.interval_at(L3, o.request.symbol, ts) is None:
            raise InvariantError(f"{o.order_id}: fill at {ts} outside a valid interval")
        checks["slices"] += 1
        slice_rows.append({
            "mode": mode, "latency_ns": lat, "rule": rule, "order_id": o.order_id, "symbol": o.request.symbol,
            "side": o.side.sign, "ts_ns": ts, "msg_pos": msg_pos, "price": float(o.price), "qty": float(qty),
            "mechanism": mech, "evidence": evidence, "trade_ids": list(trade_ids), "trade_qty": trade_qty,
            "through": through,
        })

    for o in result.orders:
        sym = o.request.symbol
        base = {"order_id": o.order_id, "request_id": o.request.request_id, "symbol": sym, "side": o.side.sign,
                "latency_ns": lat, "decision_ts_ns": o.decided_ts, "arrival_ts_ns": o.decided_ts + lat,
                "price": float(o.price), "qty": float(o.qty), "skip_reason": None, "end_reason": None,
                "queue_ahead_qty": float(o.queue_ahead_qty0), "queue_ahead_orders": o.queue_ahead_orders0,
                "touch_qty": float(o.touch_qty0), "end_ts_ns": o.end_ts}
        if o.inserted_ts is None:  # rejected at arrival (post-only cross) or lost to a data break
            reason = o.skip_reason
            out = "rejected" if reason in (SkipReason.CROSSED_AT_INSERT, SkipReason.OUT_OF_DEPTH) else "censored"
            for mode in MODES:
                order_rows.append({**base, "mode": mode, "outcome": out, "skip_reason": reason.value,
                                   "filled_qty": 0.0, "first_fill_ts_ns": None, "full_fill_ts_ns": None,
                                   "stop_filled_qty": None, "stop_first_fill_ts_ns": None, "cross_ts_ns": None})
            continue
        base["end_reason"] = o.end_reason.value
        to_timeout = o.end_reason is EndReason.HORIZON

        # queue-aware: the headline and the stop bound from the same candidates
        head = settle(o, HEADLINE_POLICY, with_trades=True, cross_rule=HEADLINE_CROSS_RULE)
        stop = settle(o, HEADLINE_POLICY, with_trades=True, cross_rule=STOP_RULE)
        for rule, out in ((HEADLINE_CROSS_RULE, head), (STOP_RULE, stop)):
            per_trade = Counter()
            for sf in out.fills:
                c = sf.candidate
                ids = tuple(i for p in sf.by_evidence for i in p.trade_ids)
                if c.mechanism is Mechanism.CROSS_ARRIVAL:
                    cr = o.cross
                    if cr is None or o.side.sign * (cr.price - o.price) > 0:
                        raise InvariantError(f"{o.order_id}: crossing fill without a crossing at our price")
                    tqty = float(c.qty)
                else:
                    if sum((p.qty for p in sf.by_evidence), Decimal(0)) != sf.qty or not ids:
                        raise InvariantError(f"{o.order_id}: settled qty {sf.qty} not backed by trades")
                    if sf.qty > c.qty:
                        raise InvariantError(f"{o.order_id}: fill {sf.qty} above the volume that reached us")
                    tqty = 0.0
                    for i in ids:
                        t = by_id[sym][i]
                        if t.maker_book_side != o.book_side or o.side.sign * (t.price - o.price) > 0:
                            raise InvariantError(f"{o.order_id}: trade {i} at {t.price} is not at or through "
                                                 f"our {o.price}")
                        tqty += float(t.qty)
                    for p in sf.by_evidence:
                        for i in p.trade_ids:
                            per_trade[i] += p.qty
                slice_row(o, QUEUE_AWARE, rule, c.ts_ns, sf.qty, c.mechanism.value,
                          max(p.evidence for p in sf.by_evidence).name, ids, tqty,
                          eng.reach_info.get((o.order_id, c.event_ref)), c.mechanism is not Mechanism.LEVEL)
            for i, q in per_trade.items():
                if q > by_id[sym][i].qty:
                    raise InvariantError(f"{o.order_id}: {q} filled from trade {i} of {by_id[sym][i].qty}")
        observed = to_timeout and not head.resolved_by_cross
        order_rows.append({
            **base, "mode": QUEUE_AWARE, "outcome": _outcome(head.filled_qty, o.qty, observed),
            "filled_qty": float(head.filled_qty), "first_fill_ts_ns": head.first_fill_ts,
            "full_fill_ts_ns": head.complete_ts, "stop_filled_qty": float(stop.filled_qty),
            "stop_first_fill_ts_ns": stop.first_fill_ts, "cross_ts_ns": head.cross_ts})

        # naive (D11)
        t = _naive_fill(o, trades.trades.get(sym, []), times.get(sym, []))
        if t is not None:
            slice_row(o, NAIVE, NAIVE, t.ts_ns, o.qty, "trade", "NAIVE", (t.trade_id,), float(t.qty), None,
                      t.price != o.price)
        order_rows.append({
            **base, "mode": NAIVE, "outcome": _outcome(o.qty if t else Decimal(0), o.qty, to_timeout),
            "filled_qty": float(o.qty) if t else 0.0, "first_fill_ts_ns": t.ts_ns if t else None,
            "full_fill_ts_ns": t.ts_ns if t else None, "stop_filled_qty": None, "stop_first_fill_ts_ns": None,
            "cross_ts_ns": None})
        checks["orders"] += 1

    orders = frame(order_rows, ORDER_COLUMNS, ORDER_INT_COLUMNS)
    slices = frame(slice_rows, SLICE_COLUMNS, ("msg_pos",))
    summary = {"latency_ns": lat, "requests": len({r.request_id for r in schedule}),
               "not_placed": dict(not_placed), "invariant_checks": dict(checks),
               "audit_counters": {sym: dict(c) for sym, c in result.counters.items()}}
    return RunResult(orders, slices, summary)


# ----------------------------------------------------------------------------------------------- checks


def queue_buckets(orders: pd.DataFrame, n: int = 5) -> pd.DataFrame:
    """Fill rate by queue-ahead-at-arrival quantile bucket, per symbol (queue-aware, placed orders)."""
    d = orders[(orders["mode"] == QUEUE_AWARE) & (orders["outcome"] != "rejected")
               & orders["end_reason"].notna()].copy()
    rows = []
    for sym, g in d.groupby("symbol"):
        q = g["queue_ahead_qty"].rank(method="first", pct=True)
        b = np.minimum((q * n).astype(int), n - 1)
        for k, gg in g.groupby(b):
            filled = (gg["filled_qty"] > 0)
            p = filled.mean()
            rows.append({"symbol": sym, "bucket": int(k), "orders": len(gg),
                         "ahead_median": float(gg["queue_ahead_qty"].median()), "fill_rate": float(p),
                         "se": float(np.sqrt(p * (1 - p) / len(gg)))})
    return pd.DataFrame(rows)


def distribution_checks(orders: pd.DataFrame) -> dict:
    """Fill probability falls with queue ahead (no rise beyond 2 SE between neighbours, first > last bucket);
    naive fill rate >= queue-aware fill rate. Per symbol and latency."""
    out = {}
    for (sym, lat), g in orders.groupby(["symbol", "latency_ns"]):
        b = queue_buckets(g)
        rates = b["fill_rate"].to_numpy()
        ses = b["se"].to_numpy()
        rises = [int(k) for k in range(1, len(rates))
                 if rates[k] - rates[k - 1] > 2 * np.hypot(ses[k], ses[k - 1])]
        placed = g[g["end_reason"].notna()]
        qa = (placed[placed["mode"] == QUEUE_AWARE]["filled_qty"] > 0).mean()
        nv = (placed[placed["mode"] == NAIVE]["filled_qty"] > 0).mean()
        out[f"{sym}|{lat // MS}ms"] = {
            "bucket_fill_rates": [round(float(x), 6) for x in rates], "significant_rises": rises,
            "monotone_ok": bool(not rises and len(rates) > 1 and rates[0] > rates[-1]),
            "fill_rate_queue_aware": float(qa), "fill_rate_naive": float(nv), "naive_ge_queue_aware": bool(nv >= qa),
        }
    return out


def run_summary(orders: pd.DataFrame, slices: pd.DataFrame) -> dict:
    """Placements, fills per mode, fill/censoring/rejection rates, headline vs stop differences."""
    out = {}
    for (sym, lat), g in orders.groupby(["symbol", "latency_ns"]):
        key = f"{sym}|{lat // MS}ms"
        s = slices[(slices["symbol"] == sym) & (slices["latency_ns"] == lat)]
        r = {"placements": int((g["mode"] == QUEUE_AWARE).sum())}
        for mode in MODES:
            m = g[g["mode"] == mode]
            oc = m["outcome"].value_counts()
            placed = m[m["outcome"] != "rejected"]
            rule = HEADLINE_CROSS_RULE if mode == QUEUE_AWARE else NAIVE
            r[mode] = {
                "outcomes": {k: int(oc.get(k, 0)) for k in OUTCOMES},
                "fill_slices": int((s["rule"] == rule).sum()),
                "filled_orders": int((m["filled_qty"] > 0).sum()),
                "fill_rate": float((placed["filled_qty"] > 0).mean()) if len(placed) else None,
                "censoring_rate": float((placed["outcome"] == "censored").mean()) if len(placed) else None,
            }
        r["rejection_rate"] = float((g[g["mode"] == QUEUE_AWARE]["outcome"] == "rejected").mean())
        qa = g[g["mode"] == QUEUE_AWARE]
        filled_any = qa[(qa["filled_qty"] > 0) | (qa["stop_filled_qty"] > 0)]
        differ = (filled_any["filled_qty"] != filled_any["stop_filled_qty"])
        r["headline_vs_stop"] = {"orders_with_fills": int(len(filled_any)), "differ": int(differ.sum()),
                                 "share_differ": float(differ.mean()) if len(filled_any) else None,
                                 "slices_headline": int((s["rule"] == HEADLINE_CROSS_RULE).sum()),
                                 "slices_stop": int((s["rule"] == STOP_RULE).sum())}
        out[key] = r
    return out


def schedule_hash(schedule) -> str:
    h = hashlib.sha256()
    for r in schedule:
        h.update(f"{r.request_id}|{r.symbol}|{r.side.value}|{r.ts_ns}\n".encode())
    return h.hexdigest()


def capture_span(validity: Validity, symbols) -> tuple[int, int]:
    """[first valid L3 start, last valid L3 end] over the symbols: the placement window."""
    spans = [validity.intervals(L3, s) for s in symbols]
    return (int(min(d["start_ns"].min() for d in spans if len(d))),
            int(max(d["end_ns"].max() for d in spans if len(d))))


def run_latency(job) -> RunResult:
    """Process-pool entry point: (l3 files, public files, validity dir, symbols, latency ns, seed, mean ns)."""
    from pathlib import Path

    from toxicflow.conventions import GAP_NS, ORDER_QTY, TIMEOUT_NS

    l3, pub, validity_dir, symbols, latency_ns, seed, mean_ns = job
    validity = Validity.read(Path(validity_dir))
    start, end = capture_span(validity, symbols)
    schedule = poisson_schedule(symbols, start, end, mean_ns, seed)
    trades = TradeIndex.from_files([Path(p) for p in pub], symbols, gap_ns=GAP_NS)
    cfg = SimConfig(symbols=tuple(symbols), order_qty={s: ORDER_QTY[s] for s in symbols}, horizon_ns=TIMEOUT_NS,
                    latency_ns=latency_ns, gap_ns=GAP_NS)
    res = simulate(cfg, schedule, [Path(p) for p in l3], trades, validity)
    res.summary["schedule_sha256"] = schedule_hash(schedule)
    res.summary["window_ns"] = [start, end]
    return res
