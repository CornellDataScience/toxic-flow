from decimal import Decimal

import numpy as np
import pytest

from toxicflow import conventions as cv
from toxicflow.execsim.models import Side


def test_side_encodings_round_trip():
    for name in ("bid", "bids", "buy", "b", "BID"):
        assert cv.side_sign(name) == cv.BID == 1
    for name in ("ask", "asks", "sell", "s", "a"):
        assert cv.side_sign(name) == cv.ASK == -1
    assert cv.side_sign(Side.BUY) == 1 and cv.side_sign(Side.SELL) == -1
    assert Side.BUY.sign == 1 and Side.SELL.book_side == "asks"
    assert cv.side_name(-1) == "ask" and cv.book_side("buy") == "bids"
    for bad in ("x", 0, 2, True):
        with pytest.raises(ValueError):
            cv.side_sign(bad)


def test_maker_side_is_opposite_of_taker():
    assert cv.maker_sign_of_taker("buy") == cv.ASK and cv.maker_sign_of_taker("sell") == cv.BID


def test_markout_sign_d6():
    # bid fill: mid rising is favorable; ask fill: mid falling is favorable
    assert cv.markout_sign("bid", 101, 100) == 1 and cv.markout_sign("ask", 101, 100) == -1
    sides = np.array([1, -1])
    assert list(cv.markout_sign(sides, np.array([99.0, 99.0]), np.array([100.0, 100.0]))) == [-1.0, 1.0]


def test_grid_and_parameters():
    assert cv.HORIZONS_NS == tuple(x * cv.MS for x in (10, 50, 100, 250, 500, 1000, 2000, 5000, 10000, 30000, 60000))
    assert cv.LATENCY_NS == 100 * cv.MS and cv.LATENCY_SWEEP_NS == (0, 50 * cv.MS, 100 * cv.MS, 250 * cv.MS)
    assert cv.TIMEOUT_NS == 60 * cv.S and cv.FEE_BPS == 0.0 and cv.GAP_NS == 5 * cv.S
    assert cv.ORDER_QTY["BTC/USD"] == Decimal("0.001") and set(cv.SYMBOLS) == {"BTC/USD", "ETH/USD"}
    assert cv.CONFIG.bootstrap_block_ns == 300 * cv.S and cv.CONFIG.bootstrap_n == 1000
    assert cv.tick_size(1) == Decimal("0.1")


def test_horizon_label_and_toxic():
    assert cv.horizon_label(10 * cv.MS) == "10ms" and cv.horizon_label(10 * cv.S) == "10s"
    assert cv.horizon_label(250 * cv.MS) == "250ms"
    assert cv.is_toxic(-0.06, 0.05) and not cv.is_toxic(-0.05, 0.05)


def test_load_config_from_other_file(tmp_path):
    text = cv.DEFAULT_CONFIG.read_text().replace("latency_ms = 100", "latency_ms = 50")
    path = tmp_path / "c.toml"
    path.write_text(text)
    assert cv.load_config(path).latency_ns == 50 * cv.MS
