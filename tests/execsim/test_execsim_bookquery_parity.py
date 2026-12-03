"""M5 option (b), D34: the simulator's SimL3Book and BookQuery (built from the event log) agree on the best prices
and the full queue at our level, at every order arrival and every fill candidate, on recorded hours."""

import sys
from decimal import Decimal
from pathlib import Path

import pytest

from toxicflow.execsim.config import SimConfig
from toxicflow.execsim.execution import FillRecorder
from toxicflow.execsim.models import PlacementRequest, Side
from toxicflow.execsim.replay import HistoricalReplayEngine
from toxicflow.execsim.strategies import JoinBestStrategy, QuoteDeeperStrategy
from toxicflow.conventions import ORDER_QTY, parse_ts_ns
from toxicflow.validity import Validity

ROOT = Path(__file__).resolve().parents[2]
L3 = sorted(ROOT.glob("data/raw/l3/*/*.jsonl.gz"), key=lambda p: p.name)
PUB = sorted(ROOT.glob("data/raw/public/*/*.jsonl.gz"), key=lambda p: p.name)
HOURS = [p for p in L3 if p.name[3:16] in ("2026-10-18T03", "2026-10-18T04")]
S = 10**9

pytestmark = [pytest.mark.realdata, pytest.mark.skipif(len(HOURS) < 2, reason="hours 03-04 not under data/raw")]


def ticks_state(book, side_code, price_ticks):
    """(best bid ticks, best ask ticks, [(order_id, lots)] at the level) of a bookquery Book."""
    bb, _, ba, _ = book.best_ticks()
    level = (book.bids if side_code == 1 else book.asks).get(price_ticks, {})
    return bb, ba, list(level.items())


@pytest.fixture(scope="module")
def books():
    sys.path.insert(0, str(ROOT / "scripts"))
    import build_event_log
    from toxicflow.bookquery import Books
    build_event_log.run(L3, PUB, quiet=True)
    return Books.from_dirs(checkpoint_every=2000)


@pytest.mark.parametrize("symbol", ["BTC/USD", "ETH/USD"])
def test_sim_book_equals_bookquery_at_arrivals_and_fills(books, symbol):
    bq = books[symbol]
    pair = bq.pair
    tick = Decimal(1).scaleb(-pair.price_precision)
    lot = Decimal(1).scaleb(-pair.qty_precision)
    # the engine starts at hour 03's own first snapshot (its validity from these files only); BookQuery holds the
    # whole capture. After that snapshot both books are reset from the same data, so they must agree.
    validity = Validity.from_files(HOURS, symbols=[symbol])
    start = parse_ts_ns("2026-10-18T03:01:00Z")
    # one placement per side every 2 s with a 10 s horizon (~20 live orders): every arrival and fill is checked;
    # denser schedules (a placement every 0.5 s, 60 s horizon) took 5.5 h for the same guarantee
    schedule = [PlacementRequest(f"{s.value}@{k}", symbol, s, start + 2 * k * S)
                for k in range(1, 3550) for s in (Side.BUY, Side.SELL)]
    cfg = SimConfig(symbols=(symbol,), order_qty={symbol: ORDER_QTY[symbol]}, horizon_ns=10 * S)
    checks = {"arrival": [], "fill": []}

    class Probe(HistoricalReplayEngine):
        def _insert(self, s, a):
            super()._insert(s, a)
            o = a.order
            if o.inserted_ts is not None:
                book = s.book
                checks["arrival"].append((o.inserted_ts, o.side, o.price, book.best_bid(), book.best_ask(),
                                          book.level_orders(o.book_side, o.price)))

    def on_reach(order, reach, ev):
        book = eng.state[symbol].book  # post-item state
        checks["fill"].append((ev.position.pos, order.side, order.price, book.best_bid(), book.best_ask(),
                               book.level_orders(order.book_side, order.price)))

    eng = Probe(cfg, [JoinBestStrategy(), QuoteDeeperStrategy()], schedule, validity=validity)
    eng.on_reach = lambda o, r, ev: (FillRecorder()(o, r, ev), on_reach(o, r, ev))
    eng.run(HOURS)
    assert len(checks["arrival"]) > 5_000 and len(checks["fill"]) > 500

    def ours(side, price, bid, ask, level):
        return (int(bid / tick), int(ask / tick), [(oid, int(q / lot)) for oid, q in level])

    for ts, side, price, bid, ask, level in checks["arrival"]:
        ref = bq.book_at(ts - 1)  # the engine inserts before applying items stamped at the arrival time
        assert ref is not None, ts
        assert ticks_state(ref, 1 if side is Side.BUY else -1, int(price / tick)) == ours(side, price, bid, ask, level), ts
    for pos, side, price, bid, ask, level in checks["fill"]:
        ref = bq.book_after(pos)
        assert ref is not None, pos
        assert ticks_state(ref, 1 if side is Side.BUY else -1, int(price / tick)) == ours(side, price, bid, ask, level), pos
