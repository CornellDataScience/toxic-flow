import random
import warnings
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from toxicflow.bookquery import BookQuery, Books, InvalidTimeError, OutsideDepthWarning
from toxicflow.bookquery.units import decimal_to_ticks, parse_iso_ns
from toxicflow.kraken.book import L3Book, PairInfo
from toxicflow.kraken.recorder import read_recording

PAIR = PairInfo("TEST/USD", price_precision=1, qty_precision=0)
D = Decimal


def make_events(rows):
    """rows: (ts, order_id, side, price, qty, event); seq = row order, one message per row."""
    df = pd.DataFrame(rows, columns=["ts", "order_id", "side", "price", "qty", "event"])
    df["seq"] = np.arange(len(df))
    return df


def book_state(book):
    """Comparable full state: per side, levels best first, each an ordered list of (oid, lots)."""
    return [[(p, list(lvl.items())) for p, lvl in side.items()] for side in (book.bids, book.asks)]


# A known sequence: B sits behind A at 100.0, then A is partly filled,
# cancelled, D joins, B is enlarged (loses its place), then the level empties.
SEQ = [
    (10, "A", "bid", "100.0", 5, "snapshot"),
    (10, "B", "bid", "100.0", 3, "snapshot"),
    (10, "C", "bid", "99.5", 2, "snapshot"),
    (10, "X", "ask", "101.0", 4, "snapshot"),
    (20, "A", "bid", "100.0", 2, "modify"),   # partial fill: A keeps the front
    (30, "A", "bid", "100.0", 2, "delete"),   # cancel ahead of B
    (35, "D", "bid", "100.0", 1, "add"),
    (40, "B", "bid", "100.0", 6, "modify"),   # size up: B goes behind D
    (50, "B", "bid", "100.0", 6, "delete"),
    (50, "D", "bid", "100.0", 1, "delete"),   # level gone -> best bid 99.5
]


@pytest.fixture
def bq():
    return BookQuery.load(make_events(SEQ), pair=PAIR)


def test_partial_fill_keeps_queue_position(bq):
    assert bq.queue_at("bid", "100.0", 10) == [("A", D(5)), ("B", D(3))]
    assert bq.queue_at("bid", "100.0", 20) == [("A", D(2)), ("B", D(3))]
    assert bq.queue_ahead("bid", "100.0", 10, "B") == D(5)
    assert bq.queue_ahead("bid", "100.0", 20, "B") == D(2)  # fill shrank the size ahead
    assert bq.queue_ahead("bid", "100.0", 20, "A") == D(0)


def test_snapshot_message_inside_an_interval_replaces_the_book():
    """A continuous resync (D4) puts a snapshot message inside a valid interval: the book is replaced by
    it, never merged with it, in the one-pass build and in checkpoint replays alike."""
    rows = [
        (10, "A", "bid", "100.0", 5, "snapshot"), (10, "B", "bid", "100.0", 3, "snapshot"),
        (10, "X", "ask", "101.0", 4, "snapshot"),
        (20, "C", "bid", "100.0", 1, "add"),
        (30, "B", "bid", "100.0", 3, "snapshot"), (30, "C", "bid", "100.0", 1, "snapshot"),
        (30, "X", "ask", "101.0", 4, "snapshot"),
        (40, "D", "bid", "100.0", 2, "add"),
    ]
    ev = make_events(rows)
    ev["msg_id"] = [0, 0, 0, 1, 2, 2, 2, 3]
    for every in (1, 500):
        bq = BookQuery.load(ev, pair=PAIR, checkpoint_every=every)
        assert bq.queue_at("bid", "100.0", 20) == [("A", D(5)), ("B", D(3)), ("C", D(1))]
        assert bq.queue_at("bid", "100.0", 30) == [("B", D(3)), ("C", D(1))]  # A is gone, not kept
        assert bq.queue_at("bid", "100.0", 40) == [("B", D(3)), ("C", D(1)), ("D", D(2))]
        steps = [(s.ts, [o for o, _ in s.book.queue("bid", "100.0")]) for s in bq.iter_book(10, 40)]
        assert steps[-2:] == [(30, ["B", "C"]), (40, ["B", "C", "D"])]


def test_cancel_ahead_shrinks_size_ahead(bq):
    assert bq.queue_ahead("bid", "100.0", 30, "B") == D(0)
    assert bq.queue_ahead("bid", "100.0", 30) == D(3)  # a new order would join behind B


def test_size_increase_moves_to_back(bq):
    assert bq.queue_at("bid", "100.0", 35) == [("B", D(3)), ("D", D(1))]
    assert bq.queue_at("bid", "100.0", 40) == [("D", D(1)), ("B", D(6))]
    assert bq.queue_ahead("bid", "100.0", 40, "B") == D(1)


def test_full_removal_moves_best(bq):
    assert bq.best_at(40).bid_price == D("100.0")
    best = bq.best_at(50)
    assert best.bid_price == D("99.5") and best.bid_qty == D(2)
    assert bq.mid_at(50) == pytest.approx(100.25)
    assert bq.spread_at(50) == pytest.approx(1.5)
    assert bq.queue_at("bid", "100.0", 50) == []


def test_queue_ahead_unknown_order_raises(bq):
    with pytest.raises(KeyError):
        bq.queue_ahead("bid", "100.0", 30, "A")


def test_equal_timestamps_apply_in_seq_order():
    rows = SEQ[:4] + [(20, "E", "bid", "100.5", 1, "add"), (20, "E", "bid", "100.5", 1, "delete")]
    bq = BookQuery.load(make_events(rows), pair=PAIR)
    assert bq.best_at(20).bid_price == D("100.0")  # add then delete -> gone
    rows = SEQ[:4] + [(20, "E", "bid", "100.5", 1, "delete"), (20, "E", "bid", "100.5", 1, "add")]
    bq = BookQuery.load(make_events(rows), pair=PAIR)
    assert bq.best_at(20).bid_price == D("100.5")  # delete (no-op) then add -> present


def test_seq_not_row_order_decides():
    df = make_events(SEQ).iloc[::-1]  # rows shuffled; seq still says the real order
    bq = BookQuery.load(df, pair=PAIR)
    assert bq.queue_at("bid", "100.0", 40) == [("D", D(1)), ("B", D(6))]


@pytest.mark.parametrize("t,expected_front_qty", [(19, 5), (20, 2), (21, 2)])
def test_as_of_boundary(bq, t, expected_front_qty):
    # the modify at ts=20 is visible exactly at 20, not 1 ns before
    assert bq.queue_at("bid", "100.0", t)[0] == ("A", D(expected_front_qty))
    assert bq.best_at(t).bid_qty == D(expected_front_qty + 3)
    assert bq.book_at(t).ts == (10 if t < 20 else 20)


def test_vectorized_matches_scalar(bq):
    ts = np.array([9, 10, 19, 20, 21, 35, 50, 51])
    mids = bq.mid_at(ts)
    for t, m in zip(ts, mids):
        s = bq.mid_at(int(t))
        assert (np.isnan(m) and np.isnan(s)) or m == s
    df = bq.best_at(ts)
    assert list(df["bid_qty"].iloc[2:5]) == [8.0, 5.0, 5.0]


# -------------------------------------------------------------- validity

TWO_INTERVALS = SEQ + [
    (70, "Z", "ask", "90.0", 1, "add"),       # garbage between intervals: must be ignored
    (100, "P", "bid", "200.0", 1, "snapshot"),
    (100, "Q", "ask", "201.0", 1, "snapshot"),
    (150, "P", "bid", "200.0", 1, "delete"),
]
INTERVALS = pd.DataFrame({"start": [10, 100], "end": [55, 200]})


@pytest.fixture
def bq2():
    return BookQuery.load(make_events(TWO_INTERVALS), valid_intervals=INTERVALS, pair=PAIR)


def test_outside_intervals_is_none_or_nan(bq2):
    for t in (9, 56, 70, 99, 201):
        assert not bq2.is_valid(t)
        assert bq2.book_at(t) is None and bq2.best_at(t) is None and bq2.queue_at("bid", "100.0", t) is None
        assert np.isnan(bq2.mid_at(t)) and np.isnan(bq2.spread_at(t))
    assert list(bq2.is_valid([9, 10, 55, 56, 100, 200, 201])) == [False, True, True, False, True, True, False]
    assert np.isnan(bq2.best_at(np.array([56, 70])).to_numpy()).all()


def test_valid_end_is_inclusive_and_stays_as_of(bq2):
    # no events between 50 and 55, still valid and shows the ts=50 state
    assert bq2.best_at(55).bid_price == D("99.5")


def test_strict_raises(bq2):
    strict = BookQuery.load(make_events(TWO_INTERVALS), valid_intervals=INTERVALS, pair=PAIR, strict=True)
    with pytest.raises(InvalidTimeError):
        strict.mid_at(70)
    with pytest.raises(InvalidTimeError):
        strict.book_at(70)
    with pytest.raises(InvalidTimeError):
        strict.mid_at(np.array([50, 70]))
    assert strict.is_valid(70) is False  # is_valid never raises


def test_book_rebuilt_fresh_per_interval(bq2):
    book = bq2.book_at(100)
    assert set(book.orders) == {"P", "Q"}  # nothing from the first interval, nor the ts=70 event
    assert bq2.best_at(150).bid_price is None and np.isnan(bq2.mid_at(150))  # empty bid side


def test_mid_after_does_not_bridge_gaps(bq2):
    out = bq2.mid_after(np.array([20, 50, 120, 60]), horizons=[5, 10, 80])
    assert out.loc[50, "5"] == pytest.approx(100.25)       # 55 is still inside
    assert np.isnan(out.loc[50, "10"])                      # 60 is in the gap
    assert np.isnan(out.loc[50, "80"])                      # 130 is valid, but another interval
    assert out.loc[20, "10"] == pytest.approx(bq2.mid_at(30))
    assert np.isnan(out.loc[120, "80"])                     # 200 is valid, but the bid side is empty by then
    assert out.loc[120, "10"] == pytest.approx(200.5)
    assert out.loc[60].isna().all()                         # t itself invalid
    scalar = bq2.mid_after(20, horizons=("10ns",))
    assert scalar["10ns"] == pytest.approx(bq2.mid_at(30))


def test_iter_book_skips_gaps_and_resets(bq2):
    steps = list(bq2.iter_book(0, 1000))
    assert [s.ts for s in steps] == [10, 20, 30, 35, 40, 50, 100, 150]
    assert [s.reset for s in steps] == [True] + [False] * 5 + [True, False]
    assert [s.interval for s in steps] == [0] * 6 + [1] * 2


def test_iter_book_starts_as_of_t0(bq2):
    steps = list(bq2.iter_book(25, 45))
    assert steps[0].ts == 20 and steps[0].reset
    assert [s.ts for s in steps[1:]] == [30, 35, 40]
    assert book_state(steps[-1].book) == book_state(bq2.book_at(45))


# ----------------------------------------------------------------- depth

def test_depth_truncation_and_warning():
    rows = [
        (10, "B1", "bid", "100.0", 1, "snapshot"),
        (10, "B2", "bid", "99.0", 1, "snapshot"),
        (10, "A1", "ask", "101.0", 1, "snapshot"),
        (20, "B3", "bid", "100.5", 1, "add"),  # pushes 99.0 past depth=2
    ]
    bq = BookQuery.load(make_events(rows), pair=PAIR, depth=2)
    assert "B2" not in bq.book_at(20).orders
    with pytest.warns(OutsideDepthWarning):
        assert bq.queue_at("bid", "99.0", 20) == []
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        bq.queue_at("bid", "100.0", 20)   # inside the visible depth
        bq.queue_at("ask", "105.0", 20)   # ask side has < depth levels: fully visible


# ----------------------------------------------- checkpoints vs full replay

def random_events(n, seed):
    rng = random.Random(seed)
    rows, live, ts = [], {}, 0
    for k in range(n):
        ts += rng.choice([0, 0, 1, 3])  # plenty of equal timestamps
        r = rng.random()
        if not live or r < 0.45:
            side = rng.choice(["bid", "ask"])
            price = rng.randint(990, 1000) if side == "bid" else rng.randint(1001, 1011)
            oid = f"o{k}"
            live[oid] = (side, price)
            rows.append((ts, oid, side, D(price).scaleb(-1), rng.randint(1, 9), "add"))
        else:
            oid = rng.choice(sorted(live))
            side, price = live[oid]
            if r < 0.7:
                rows.append((ts, oid, side, D(price).scaleb(-1), rng.randint(1, 9), "modify"))
            else:
                del live[oid]
                rows.append((ts, oid, side, D(price).scaleb(-1), 0, "delete"))
    return make_events(rows)


@pytest.mark.parametrize("depth", [None, 5])
def test_checkpoints_equal_full_replay(depth):
    ev = random_events(3000, seed=1)
    fast = BookQuery.load(ev, pair=PAIR, depth=depth, checkpoint_every=37)
    slow = BookQuery.load(ev, pair=PAIR, depth=depth, checkpoint_every=10**9)
    assert sum(len(c) for c in fast._ckpts) > 10 and not any(slow._ckpts)
    rng = random.Random(2)
    t_max = int(ev["ts"].max())
    for t in [rng.randint(0, t_max) for _ in range(200)] + [0, t_max]:
        a, b = fast.book_at(t), slow.book_at(t)
        assert book_state(a) == book_state(b) and a.ts == b.ts
        assert fast.best_at(t) == a.best()


def test_cache_roundtrip(tmp_path):
    ev = random_events(500, seed=3)
    first = BookQuery.load(ev, pair=PAIR, checkpoint_every=50, cache_dir=tmp_path)
    assert len(list(tmp_path.glob("bookquery_*.pkl"))) == 1
    second = BookQuery.load(ev, pair=PAIR, checkpoint_every=50, cache_dir=tmp_path)
    for k in first._tob:
        np.testing.assert_array_equal(first._tob[k], second._tob[k])
    assert book_state(first.book_at(200)) == book_state(second.book_at(200))
    BookQuery.load(ev.iloc[:-1], pair=PAIR, checkpoint_every=50, cache_dir=tmp_path)
    assert len(list(tmp_path.glob("bookquery_*.pkl"))) == 2  # different input -> different key


def test_load_rejects_bad_input():
    bad = make_events(SEQ)
    bad.loc[5, "ts"] = 5  # goes backwards in seq order
    with pytest.raises(ValueError):
        BookQuery.load(bad, pair=PAIR)
    with pytest.raises(ValueError):
        BookQuery.load(make_events(SEQ), valid_intervals=pd.DataFrame({"start": [10, 30], "end": [40, 50]}), pair=PAIR)


def test_units():
    assert parse_iso_ns("2026-10-16T21:07:35.159647442Z") == pd.Timestamp("2026-10-16T21:07:35.159647442Z").value
    assert parse_iso_ns("2026-10-16T21:07:38.790402Z") == pd.Timestamp("2026-10-16T21:07:38.790402Z").value
    assert decimal_to_ticks(81537.4, 1) == 815374
    assert decimal_to_ticks(D("0.00045992"), 8) == 45992
    with pytest.raises(ValueError):
        decimal_to_ticks(D("1.05"), 1)


# ------------------------------------------------- pre-message mid, microprice, level helpers

def _two_messages_same_ts():
    """Two messages stamped 20: the as-of state at 20 is after both; mid_pre(msg) is before each one."""
    rows = [
        (10, "A", "bid", "100.0", 5, "snapshot"), (10, "X", "ask", "101.0", 4, "snapshot"),
        (20, "A", "bid", "100.0", 5, "delete"),                     # msg 1: bid empties
        (20, "B", "bid", "99.0", 2, "add"),                         # msg 2: new best bid 99.0
        (30, "Y", "ask", "100.5", 1, "add"),                        # msg 3
    ]
    ev = make_events(rows)
    ev["msg_id"] = [0, 0, 1, 2, 3]
    return BookQuery.load(ev, pair=PAIR)


def test_equal_timestamps_as_of_is_after_the_last_message():
    bq = _two_messages_same_ts()
    assert bq.mid_at(20) == pytest.approx(100.0)  # (99.0 + 101.0) / 2: after both messages at 20
    assert bq.mid_at(19) == pytest.approx(100.5)
    assert bq.mid_before(20) == pytest.approx(100.5)  # strictly before 20
    assert bq.mid_before(21) == pytest.approx(100.0)


def test_mid_pre_is_the_state_just_before_the_message():
    bq = _two_messages_same_ts()
    assert np.isnan(bq.mid_pre(0))  # the snapshot opens the interval: no pre-state
    assert bq.mid_pre(1) == pytest.approx(100.5)
    assert np.isnan(bq.mid_pre(2))  # after msg 1 the bid side is empty
    assert bq.mid_pre(3) == pytest.approx(100.0)
    assert np.isnan(bq.mid_pre(99))  # not a message of this symbol
    np.testing.assert_allclose(bq.mid_pre(np.array([1, 3])), [100.5, 100.0])


def test_quote_pre_and_quote_before_give_the_pre_fill_state():
    """The states mid_pre / mid_before read, as ticks and sizes (-1 / NaN for an empty or unknown side)."""
    bq = _two_messages_same_ts()
    q = bq.quote_pre(np.array([1, 2, 0, 99]))
    assert q["bid_ticks"].tolist() == [1000, -1, -1, -1] and q["ask_ticks"].tolist() == [1010, 1010, -1, -1]
    assert q["bid_qty"].iloc[0] == 5 and np.isnan(q["bid_qty"].iloc[1]) and q["ask_qty"].iloc[1] == 4
    b = bq.quote_before(np.array([20, 21]))
    assert b["bid_ticks"].tolist() == [1000, 990] and b["ask_ticks"].tolist() == [1010, 1010]


def test_microprice(bq):
    # t=20: bid 100.0 x (2 + 3), ask 101.0 x 4
    assert bq.microprice_at(20) == pytest.approx((100.0 * 4 + 101.0 * 5) / 9)


def test_level_cleared_and_crossed(bq):
    assert bq.first_cleared("bid", "100.0", 10, 60) == 50  # the 100.0 level empties at 50
    assert bq.level_cleared("bid", "100.0", 10, 49) is False
    assert bq.first_cleared("bid", "99.5", 10, 60) is None
    assert bq.first_crossed("bid", "100.0", 10, 60) is None
    # an ask at 100.0 meets the bid touch (100.0) at the first state after t0: the window is (t0, t1]
    assert bq.first_crossed("ask", "100.0", 10, 60) == 20
    assert bq.first_crossed("ask", "100.5", 10, 60) is None


# --------------------------------------------------------- real recordings (via the pipeline stages)

ROOT = Path(__file__).resolve().parents[1]
L3_FILES = sorted(ROOT.glob("data/raw/l3/*/*.jsonl.gz"))
PUBLIC_FILES = sorted(ROOT.glob("data/raw/public/*/*.jsonl.gz"))
SYMBOL = "BTC/USD"


def needs_data(fn):
    """Reads data/raw/: realdata marker (skipped without --realdata) and skipped if no files."""
    return pytest.mark.realdata(pytest.mark.skipif(not L3_FILES, reason="no L3 recordings under data/raw/l3")(fn))


@pytest.fixture(scope="module")
def books():
    """The validity and event log stages over the whole capture (reused when their provenance is current)."""
    import sys
    sys.path.insert(0, str(ROOT / "scripts"))
    import build_event_log
    build_event_log.run(L3_FILES, PUBLIC_FILES, quiet=True)
    return Books.from_dirs(checkpoint_every=2000)


@pytest.fixture(scope="module")
def real(books):
    return books[SYMBOL]


def raw_messages(sample=frozenset()):
    """(exchange ts, exchange checksum, levels) per L3 message, in feed order.

    levels: for message indices in `sample`, the existing L3Book's aggregated
    (price, size) per level after that message, or None if it was unsynced.
    """
    meta, book, k = None, None, 0
    for path in L3_FILES:
        for _, kind, payload in read_recording(path):
            if kind == "meta":
                meta, book = payload, None
                continue
            if payload.get("channel") != "level3" or payload.get("type") not in ("snapshot", "update"):
                continue
            for item in payload["data"]:
                if item["symbol"] != SYMBOL:
                    continue
                if book is None:
                    p = meta["pairs"][SYMBOL]
                    book = L3Book(PairInfo(SYMBOL, p["price_precision"], p["qty_precision"]), meta["depth"])
                book.apply(payload["type"], item)
                levels = None
                if k in sample and book.synced:
                    levels = [[(p, sum(lvl.values())) for p, lvl in book.side(n).items()] for n in ("bids", "asks")]
                yield parse_iso_ns(item["timestamp"]), item["checksum"], levels
                k += 1


@needs_data
def test_real_loads_only_trusted_rows(books, real):
    # The capture has 28 BTC/USD checksum failures (the review's count); the event log keeps their items
    # as valid=False and BookQuery never sees them.
    import json
    cov = json.loads((ROOT / "data/derived/validity/coverage.json").read_text())
    assert cov["feeds"]["l3"][SYMBOL]["checksum_fail"] == 28
    assert len(real.events) > 0 and set(books) == {"BTC/USD", "ETH/USD"}


@needs_data
def test_real_book_matches_exchange_checksum_and_existing_replay(real):
    """At sampled message times, book_at must match Kraken's checksum exactly, and
    level sizes must match the existing L3Book (which differs only in queue order
    after a size increase)."""
    bq = real
    last_at_ts = {}
    for k, (ts, _, _) in enumerate(raw_messages()):
        last_at_ts[ts] = k  # the as-of state at ts is after the last message with that ts
    sampled = set(sorted(last_at_ts.values())[::400])
    compared = 0
    for k, (ts, checksum, ref_levels) in enumerate(raw_messages(frozenset(sampled))):
        if k not in sampled or not bq.is_valid(ts):
            continue
        ours = bq.book_at(ts)
        assert ours.checksum() == checksum
        if ref_levels is not None:
            our_levels = [[(ours.px(p), ours.qty(sum(lvl.values()))) for p, lvl in side.items()]
                          for side in (ours.bids, ours.asks)]
            assert our_levels == ref_levels
            compared += 1
    assert compared > 1000


@needs_data
def test_real_top_of_book_series_matches_book_at(real):
    bq = real
    rng = np.random.default_rng(0)
    lo, hi = bq.valid_intervals[0][0], bq.valid_intervals[-1][1]
    for t in rng.integers(lo, hi, 300):
        book = bq.book_at(int(t))
        if book is None:
            assert np.isnan(bq.mid_at(int(t)))
            continue
        assert bq.best_at(int(t)) == book.best()
        assert bq.mid_at(int(t)) == pytest.approx(float(book.best().mid), abs=1e-9)


@needs_data
@pytest.mark.parametrize("symbol", ["BTC/USD", "ETH/USD"])
def test_real_mid_equals_event_log_top_of_book(books, symbol):
    """Parity at 10,000 random valid times per symbol: BookQuery's replay (bookquery.Book over the stored
    events) equals the event log's own top_of_book (SimL3Book, an independent book implementation)."""
    import pyarrow.parquet as pq
    bq = books[symbol]
    tob = pq.read_table(ROOT / "data/derived/eventlog/top_of_book.parquet",
                        filters=[("symbol", "==", symbol), ("valid", "==", True)]).to_pandas()
    rng = np.random.default_rng(7)
    iv = np.array(bq.valid_intervals)
    w = (iv[:, 1] - iv[:, 0]).astype(float)
    j = rng.choice(len(iv), 10_000, p=w / w.sum())
    t = iv[j, 0] + (rng.random(10_000) * (iv[j, 1] - iv[j, 0])).astype(np.int64)
    k = np.searchsorted(tob["exchange_ts_ns"].to_numpy(), t, "right") - 1
    ref = tob.iloc[k]
    best = bq.best_at(t)
    assert (best["bid_price"].to_numpy() == ref["bid"].to_numpy()).all()
    assert (best["ask_price"].to_numpy() == ref["ask"].to_numpy()).all()
    assert (best["bid_qty"].to_numpy() == pytest.approx(ref["bid_size"].to_numpy()))
    assert (best["ask_qty"].to_numpy() == pytest.approx(ref["ask_size"].to_numpy()))
    np.testing.assert_allclose(bq.microprice_at(t), ref["microprice"].to_numpy(), rtol=1e-12)


@needs_data
@pytest.mark.parametrize("symbol", ["BTC/USD", "ETH/USD"])
def test_real_book_is_sane_inside_valid_intervals(books, symbol):
    """Every top-of-book state inside a valid interval: both sides present, never crossed, spread >= 1 tick."""
    tob = books[symbol]._tob
    assert (tob["bid_px"] >= 0).all() and (tob["ask_px"] >= 0).all()  # so no NaN mid
    assert ((tob["ask_px"] - tob["bid_px"]) >= 1).all()


@pytest.fixture(scope="module")
def l2_top(books):
    """The public L2 feed's best bid/ask (float) at the last L2 message of each exchange timestamp, for items
    whose checksum passed inside a valid L2 interval: symbol -> (ts, bid, ask)."""
    from toxicflow.execsim.reader import KIND_META, KIND_MSG, RecordingReader
    from toxicflow.kraken.book import L2Book
    from toxicflow.validity import L2, Validity
    validity = Validity.read(ROOT / "data/derived/validity")
    l2, meta, last = {}, None, {"BTC/USD": {}, "ETH/USD": {}}
    for rec in RecordingReader(files=sorted(PUBLIC_FILES, key=lambda p: p.name), stream="public"):
        if rec.kind == KIND_META:
            meta, l2 = rec.payload, {}
            continue
        m = rec.payload
        if rec.kind != KIND_MSG or m.get("channel") != "book" or m.get("type") not in ("snapshot", "update"):
            continue
        for item in m["data"]:
            sym = item["symbol"]
            if sym not in last:
                continue
            b = l2.get(sym)
            if b is None:
                p = meta["pairs"][sym]
                b = l2[sym] = L2Book(PairInfo(sym, p["price_precision"], p["qty_precision"]), meta["depth"])
            if (b.apply(m["type"], item) and b.timestamp and b.bids and b.asks
                    and validity.item_interval(L2, sym, rec.pos) is not None):
                last[sym][parse_iso_ns(b.timestamp)] = (float(b.best_bid()), float(b.best_ask()))
    out = {}
    for sym, d in last.items():
        ts = np.array(sorted(d), dtype=np.int64)
        out[sym] = (ts, np.array([d[t][0] for t in ts]), np.array([d[t][1] for t in ts]))
    return out


@needs_data
@pytest.mark.parametrize("symbol", ["BTC/USD", "ETH/USD"])
def test_real_l3_mid_equals_l2_feed_mid(books, l2_top, symbol):
    """At every exchange timestamp where the L2 feed's book is checksum-valid and the L3 book is valid, the L3
    best bid/ask equals the L2 feed's. The L2 feed stamps whole microseconds while L3 items carry nanoseconds,
    so an L2 update stamped at µs U already includes the L3 events stamped inside U: the L3 state to compare is
    the one as of the END of that microsecond (U + 999 ns). Compared at U itself, 0.8% (BTC) / 1.9% (ETH) of
    states differ, all of them resolved by this rule (PROGRESS.md M4)."""
    bq = books[symbol]
    ts, bid, ask = l2_top[symbol]
    assert (ts % 1000 == 0).all()  # the L2 clock is whole µs
    t = ts + 999
    ok = bq.is_valid(t)
    t, bid, ask = t[ok], bid[ok], ask[ok]
    best = bq.best_at(t)
    tick = 10.0 ** -bq.pair.price_precision
    same = ((np.abs(best["bid_price"].to_numpy() - bid) < tick / 2)
            & (np.abs(best["ask_price"].to_numpy() - ask) < tick / 2))
    print(f"{symbol}: {len(t):,} L2 timestamps compared, top-of-book mismatches {(~same).sum()}")
    assert len(t) > 1_000_000 and same.all()


@needs_data
def test_real_checkpoints_equal_full_replay(real):
    bq = real
    rng = np.random.default_rng(1)
    lo, hi = bq.valid_intervals[0][0], bq.valid_intervals[-1][1]
    times = rng.integers(lo, hi, 100)
    slow = BookQuery.load(bq.events, valid_intervals=pd.DataFrame(bq.valid_intervals, columns=["start", "end"]),
                          pair=bq.pair, depth=bq.depth, checkpoint_every=10**9)
    for t in times:
        a, b = bq.book_at(int(t)), slow.book_at(int(t))
        assert (a is None and b is None) or book_state(a) == book_state(b)


@needs_data
def test_real_iter_book_ends_at_book_at(real):
    bq = real
    t0 = bq.valid_intervals[0][0]
    t1 = t0 + 20 * 10**9
    last = None
    for step in bq.iter_book(t0, t1):
        last = step
    assert book_state(last.book) == book_state(bq.book_at(t1))


@needs_data
def test_real_recv_clock(books):
    from toxicflow.bookquery.adapter import load
    bq = load(SYMBOL, clock="recv", checkpoint_every=5000)
    t = int(bq.events["ts_recv"].iloc[5000])
    assert bq.is_valid(t)
    tr = bq.trades
    assert len(bq.trades_between(t, t + 10**10)) == ((tr["ts_recv"] > t) & (tr["ts_recv"] <= t + 10**10)).sum()


def test_queue_tracker_for_a_real_order(bq):
    """M5: a QueueTracker placed where a real order stands, from BookQuery.queue_at."""
    from toxicflow.execsim.models import Side
    from toxicflow.execsim.queue_tracker import QueueTracker
    t = QueueTracker.for_real_order(bq, "B", Side.BUY, D("100.0"), 20)
    assert list(t.ahead_ids.items()) == [("A", D(2))] and t.ahead_qty == D(2)
    front = QueueTracker.for_real_order(bq, "A", Side.BUY, D("100.0"), 20)
    assert front.at_front
    with pytest.raises(LookupError):
        QueueTracker.for_real_order(bq, "C", Side.BUY, D("100.0"), 20)  # C rests at 99.5
    with pytest.raises(LookupError):
        QueueTracker.for_real_order(bq, "A", Side.BUY, D("100.0"), 5)  # before any valid data


def test_book_after_a_message_ignores_later_messages_with_the_same_time():
    bq = _two_messages_same_ts()
    after1 = bq.book_after(1)  # bid side emptied, msg 2 (same ts) not applied
    assert after1.best().bid_price is None and after1.best().ask_price == D("101.0")
    assert book_state(bq.book_after(2)) == book_state(bq.book_at(20))
    assert bq.book_after(99) is None
    for every in (1, 2):
        alt = BookQuery.load(bq.events, pair=PAIR, checkpoint_every=every)
        assert book_state(alt.book_after(1)) == book_state(after1)
