"""Real maker population (M9): order lifetimes, fill-labeled reductions and cancels at the touch, from the event
log's valid rows. The market-wide benchmark for the simulated fills.

maker_orders   one row per order lifetime: an order ID from its first valid row to its delete, or to the end of
               its valid interval. A new lifetime starts at an ID's first row, in each new valid interval, and
               after a delete (a re-added ID is a new order).
  entry_ts_ns, entry_msg_id, side (+1 bid / -1 ask), price, orig_qty (at entry), joined_best (level rank 1 at
  entry), queue_pos and qty_ahead at entry, amend_count (amend + size_up), filled_qty, fill_count, outcome,
  first_fill_ts_ns, end_ts_ns, lifetime_ns, and the flags present_at_start (first seen in a snapshot listing, so its entry is not
  observed), entered_as_refill (its first row is a depth re-entry, D30) and add_old_ts
  outcome: filled          deleted by a fill (the fill took what was left)
           partial_canceled  some fill, then cancelled (or deleted unexplained)
           canceled        deleted with no fill
           resting         still on the book when its interval or the data ended (or it scrolled out of depth)

maker_fills    one row per fill-labeled reduction (a delete or modify_down whose trades cover it, D29/D31)
  ts_ns, msg_pos (= msg_id, for D5), in_msg_idx, order_id, side, price, qty, order_age_ns (NA when
  present_at_start), qty_ahead_entry, queue_pos_entry, joined_best, completed (a delete), ambiguous (matched only
  at +1 µs: trade_plausible), present_at_start, entered_as_refill, add_old_ts, and the aggressive event: event_id, event_qty (the taker's total
  printed size), event_levels (prices swept), event_rank (1 = first maker hit, in stream order), event_makers,
  event_cleared_best (after the event's last fill the maker side's touch is worse than the event's first price)

cancels        one row per cancel-labeled delete of an order at the touch: ts_ns, msg_pos, order_id, side, price,
               qty, order_age_ns, qty_ahead_entry, present_at_start, joined_best

Aggressive events: Kraken prints one trade per maker hit; the prints of one taker order share the exchange
microsecond and the taker side. An event is a run of such prints; a fill belongs to the event of its first trade.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from toxicflow.conventions import US
from toxicflow.validity import L3

EVENT_COLUMNS = ["symbol", "msg_id", "in_msg_idx", "exchange_ts_ns", "event", "order_id", "side", "price_ticks",
                 "qty_lots", "prev_qty_lots", "qty_delta_lots", "queue_pos", "qty_ahead_lots", "level_rank", "at_touch",
                 "action", "is_refill", "delete_kind", "reduction_kind", "evidence", "trade_ids"]
TRADE_COLUMNS = ["symbol", "trade_id", "exchange_ts_ns", "taker_side", "maker_side", "price_ticks", "qty", "l3_valid",
                 "hidden_liquidity", "matched_qty_lots", "qty_lots"]


def read_events(eventlog_dir: Path, symbol: str) -> pd.DataFrame:
    t = pq.read_table(Path(eventlog_dir) / "events.parquet", columns=EVENT_COLUMNS,
                      filters=[("symbol", "==", symbol), ("valid", "==", True)])
    return t.to_pandas()


def read_trades(eventlog_dir: Path, symbol: str) -> pd.DataFrame:
    t = pq.read_table(Path(eventlog_dir) / "trades.parquet", columns=TRADE_COLUMNS, filters=[("symbol", "==", symbol)])
    return t.to_pandas()


def interval_of_msg(validity, symbol: str):
    """msg_id -> index of the valid L3 interval holding it (validity start_pos / end_pos)."""
    iv = validity.intervals(L3, symbol).sort_values("start_pos")
    starts, ends = iv["start_pos"].to_numpy(np.int64), iv["end_pos"].to_numpy(np.int64)

    def f(msg):
        j = np.searchsorted(starts, np.asarray(msg, np.int64), "right") - 1
        ok = (j >= 0) & (np.asarray(msg) <= ends[np.maximum(j, 0)])
        return np.where(ok, j, -1)
    return f


def lifetimes(ev: pd.DataFrame, interval) -> np.ndarray:
    """Lifetime number per row (rows in stream order): see the module docstring."""
    oid = ev["order_id"].astype(str).to_numpy()
    iv = interval(ev["msg_id"].to_numpy())
    order = np.lexsort((np.arange(len(ev)), oid))  # by order id, then stream order
    o_sorted, iv_sorted = oid[order], iv[order]
    deleted = ev["event"].to_numpy()[order] == "delete"
    new = np.ones(len(ev), bool)
    if len(ev) > 1:
        same = o_sorted[1:] == o_sorted[:-1]
        new[1:] = ~same | (iv_sorted[1:] != iv_sorted[:-1]) | deleted[:-1]
    life_sorted = np.cumsum(new) - 1  # a global lifetime number
    out = np.empty(len(ev), np.int64)
    out[order] = life_sorted
    return out


def build(ev: pd.DataFrame, trades: pd.DataFrame, interval, price_precision: int, qty_precision: int,
          books=None) -> dict[str, pd.DataFrame]:
    """ev: one symbol's valid event rows in stream order; trades: its trades.parquet rows; books: an optional
    BookQuery for the event_cleared_best column."""
    tick, lot = 10.0 ** -price_precision, 10.0 ** -qty_precision
    ev = ev.reset_index(drop=True).copy()
    ev["life"] = lifetimes(ev, interval)
    is_del = ev["event"].eq("delete").to_numpy()
    is_down = ev["action"].eq("modify_down").to_numpy()
    red = np.where(is_del, ev["prev_qty_lots"].fillna(0).to_numpy(),
                   np.where(is_down, -ev["qty_delta_lots"].fillna(0).to_numpy(), 0)).astype(np.int64)
    kind = np.where(is_del, ev["delete_kind"].astype(object).to_numpy(), ev["reduction_kind"].astype(object).to_numpy())
    ev["red_lots"] = red
    ev["is_fill"] = (kind == "fill") & (red > 0)
    ev["is_cancel"] = (kind == "cancel") & (red > 0)
    ev["is_amend"] = ev["action"].isin(["amend", "size_up"]).to_numpy()
    ev["fill_lots"] = np.where(ev["is_fill"], red, 0)
    ev["fill_ts"] = np.where(ev["is_fill"], ev["exchange_ts_ns"].to_numpy(np.int64), np.iinfo(np.int64).max)

    g = ev.groupby("life", sort=True)
    first = g.head(1).set_index("life").sort_index()
    last = g.tail(1).set_index("life").sort_index()
    agg = g.agg(filled_lots=("fill_lots", "sum"), fill_count=("is_fill", "sum"), amend_count=("is_amend", "sum"),
                first_fill=("fill_ts", "min"))
    agg["first_fill_ts_ns"] = pd.array(np.where(agg["first_fill"] == np.iinfo(np.int64).max, 0, agg["first_fill"]),
                                       dtype="Int64")
    agg.loc[agg["first_fill"] == np.iinfo(np.int64).max, "first_fill_ts_ns"] = pd.NA
    agg = agg.drop(columns=["first_fill"])
    deleted = last["event"].eq("delete")
    full = deleted & last["delete_kind"].astype(object).eq("fill")
    orders = pd.DataFrame({
        "symbol": first["symbol"].astype(str), "order_id": first["order_id"].astype(str),
        "entry_ts_ns": first["exchange_ts_ns"], "entry_msg_id": first["msg_id"], "side": first["side"],
        "price": first["price_ticks"] * tick, "orig_qty": first["qty_lots"] * lot,
        "joined_best": first["level_rank"].eq(1), "queue_pos": first["queue_pos"],
        "qty_ahead": first["qty_ahead_lots"] * lot,
        "present_at_start": first["action"].astype(object).eq("snapshot"),
        "entered_as_refill": first["is_refill"].fillna(False).astype(bool),
        "add_old_ts": first["action"].astype(object).eq("add_old_ts"),
        "end_ts_ns": pd.array(np.where(deleted, last["exchange_ts_ns"], 0), dtype="Int64"),
    })
    orders.loc[~deleted.to_numpy(), "end_ts_ns"] = pd.NA
    orders = orders.join(agg)
    orders["filled_qty"] = orders.pop("filled_lots") * lot
    has_fill = orders["fill_count"] > 0
    orders["outcome"] = np.select([full, deleted & has_fill, deleted], ["filled", "partial_canceled", "canceled"],
                                  "resting")
    orders["lifetime_ns"] = orders["end_ts_ns"] - orders["entry_ts_ns"]
    orders = orders.reset_index()

    ctx = orders.set_index("life")
    fills = _rows(ev[ev["is_fill"]], ctx, tick, lot)
    fills["completed"] = fills.pop("_delete")
    fills["ambiguous"] = ev.loc[ev["is_fill"], "evidence"].astype(object).eq("trade_plausible").to_numpy()
    first_tid = ev.loc[ev["is_fill"], "trade_ids"].map(lambda x: int(min(x)) if x is not None and len(x) else -1)
    fills = _aggressive_events(fills, first_tid.to_numpy(), trades, books, tick)
    cx = ev[ev["is_cancel"] & ev["event"].eq("delete") & ev["at_touch"].fillna(False).astype(bool)]
    cancels = _rows(cx, ctx, tick, lot).drop(columns=["_delete", "in_msg_idx"])
    return {"orders": orders, "fills": fills, "cancels": cancels}


def _rows(rows: pd.DataFrame, ctx: pd.DataFrame, tick: float, lot: float) -> pd.DataFrame:
    c = ctx.loc[rows["life"].to_numpy()]
    ts = rows["exchange_ts_ns"].to_numpy(np.int64)
    age = pd.array(ts - c["entry_ts_ns"].to_numpy(np.int64), dtype="Int64")
    age[c["present_at_start"].to_numpy()] = pd.NA
    return pd.DataFrame({
        "symbol": rows["symbol"].astype(str).to_numpy(), "ts_ns": ts, "msg_pos": rows["msg_id"].to_numpy(np.int64),
        "in_msg_idx": rows["in_msg_idx"].to_numpy(), "order_id": rows["order_id"].astype(str).to_numpy(),
        "side": rows["side"].to_numpy(np.int64), "price": rows["price_ticks"].to_numpy() * tick,
        "qty": rows["red_lots"].to_numpy() * lot, "order_age_ns": age,
        "qty_ahead_entry": c["qty_ahead"].to_numpy(), "queue_pos_entry": c["queue_pos"].to_numpy(),
        "joined_best": c["joined_best"].to_numpy(), "present_at_start": c["present_at_start"].to_numpy(),
        "entered_as_refill": c["entered_as_refill"].to_numpy(), "add_old_ts": c["add_old_ts"].to_numpy(),
        "_delete": rows["event"].eq("delete").to_numpy(),
    })


def _aggressive_events(fills: pd.DataFrame, first_tid: np.ndarray, trades: pd.DataFrame, books, tick: float):
    tr = trades.sort_values(["exchange_ts_ns", "trade_id"]).reset_index(drop=True)
    us = tr["exchange_ts_ns"].to_numpy(np.int64) // US
    side = tr["taker_side"].to_numpy()
    new = np.ones(len(tr), bool)
    new[1:] = (us[1:] != us[:-1]) | (side[1:] != side[:-1])
    tr["event_id"] = np.cumsum(new) - 1
    stats = tr.groupby("event_id").agg(event_ts_ns=("exchange_ts_ns", "first"), event_qty=("qty", "sum"),
                                       event_levels=("price_ticks", "nunique"),
                                       event_first_px=("price_ticks", "first"), maker_side=("maker_side", "first"))
    by_trade = pd.Series(tr["event_id"].to_numpy(), index=tr["trade_id"].to_numpy())
    fills = fills.copy()
    fills["event_id"] = pd.array(by_trade.reindex(first_tid).to_numpy(), dtype="Int64")
    fills = fills.join(stats[["event_qty", "event_levels"]], on="event_id")
    key = fills["event_id"].fillna(-1)
    fills["event_rank"] = fills.groupby(key).cumcount() + 1  # fills are in stream order
    fills["event_makers"] = fills.groupby(key)["ts_ns"].transform("size")
    fills.loc[fills["event_id"].isna(), ["event_rank", "event_makers"]] = 0
    fills["event_cleared_best"] = pd.array([pd.NA] * len(fills), dtype="boolean")
    if books is not None and len(fills):
        last = fills.groupby("event_id")["ts_ns"].max()
        st = stats.loc[last.index]
        after = books.best_at(last.to_numpy())
        own = np.where(st["maker_side"].to_numpy() == 1, after["bid_price"].to_numpy(), after["ask_price"].to_numpy())
        own_t = np.rint(own / tick)
        first_px = st["event_first_px"].to_numpy()
        cleared = np.where(np.isnan(own), True,
                           np.where(st["maker_side"].to_numpy() == 1, own_t < first_px, own_t > first_px))
        fills["event_cleared_best"] = pd.array(
            pd.Series(cleared, index=last.index).reindex(fills["event_id"]).to_numpy(), dtype="boolean")
    return fills


def reconcile(fills: pd.DataFrame, trades: pd.DataFrame) -> dict:
    """Maker fill volume vs trade volume minus hidden liquidity, over trades in valid L3 time."""
    tr = trades[trades["l3_valid"]]
    traded = float(tr["qty"].sum())
    hidden = float(((tr["qty_lots"] - tr["matched_qty_lots"]) * (tr["qty"] / tr["qty_lots"])).sum())
    filled = float(fills["qty"].sum())
    expected = traded - hidden
    return {"trade_qty": traded, "hidden_qty": hidden, "maker_fill_qty": filled, "expected": expected,
            "rel_diff": (filled - expected) / expected if expected else None}
