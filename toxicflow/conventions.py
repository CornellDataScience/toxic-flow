"""Project-wide conventions: time, sides, signs and every shared parameter, in one place.

Every other module imports its constants from here (DECISIONS.md D1 to D16). Values come from
config/default.toml; `load_config(path)` reads another file with the same layout.

Time (D1)
    All analysis keys on Kraken *exchange* time as integer nanoseconds since the epoch (UTC).
    For L3 events that is the message (item) `timestamp`, never the per-order `timestamp`
    field, which is often the order's entry time. Local receive time (`recv_ns`) is kept only
    for latency and for detecting silence.

Event ordering
    Events keep their order inside a message (Kraken lists bids, then asks). Between messages,
    receive order on the connection decides (the recorder writes them in that order).

Sides
    bid = +1, ask = -1 (BID, ASK). `side_sign()` converts every encoding the code base uses:
    "bid"/"bids"/"buy"/"b" and "ask"/"asks"/"sell"/"s"/"a", +1/-1, and execsim's Side enum.
    A *maker* on the bid side was hit by a *sell* aggressor (maker_sign = -taker_sign).

Markout sign (D6)
    Positive = favorable to the passive order, negative = adverse:
        bid fill: markout = mid(t + h) - ref        ask fill: markout = ref - mid(t + h)
    i.e. markout = side * (mid(t + h) - ref). `markout_sign()` is the one implementation.
"""

import tomllib
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = REPO_ROOT / "config" / "default.toml"

NS = 1
US = 1_000
MS = 1_000_000
S = 1_000_000_000

# --- sides -----------------------------------------------------------------------------------------

BID, ASK = 1, -1
SIDE_NAME = {BID: "bid", ASK: "ask"}
BOOK_SIDE = {BID: "bids", ASK: "asks"}  # Kraken's message keys
_SIDE_ALIASES = {
    "bid": BID, "bids": BID, "buy": BID, "b": BID,
    "ask": ASK, "asks": ASK, "sell": ASK, "s": ASK, "a": ASK,
}


def side_sign(side) -> int:
    """Any side encoding -> +1 (bid / buy) or -1 (ask / sell)."""
    if isinstance(side, str):
        try:
            return _SIDE_ALIASES[side.lower()]
        except KeyError:
            raise ValueError(f"bad side {side!r}; use bid/ask, buy/sell or +1/-1") from None
    value = getattr(side, "value", side)  # execsim Side enum: "buy" / "sell"
    if isinstance(value, str):
        return side_sign(value)
    if value in (BID, ASK) and not isinstance(value, bool):
        return int(value)
    raise ValueError(f"bad side {side!r}; use bid/ask, buy/sell or +1/-1")


def side_name(side) -> str:
    return SIDE_NAME[side_sign(side)]


def book_side(side) -> str:
    """'bids' or 'asks': the key Kraken uses for this side."""
    return BOOK_SIDE[side_sign(side)]


def maker_sign_of_taker(taker_side) -> int:
    """Book side a taker hits: a buy aggressor executes against asks (-1), a sell against bids (+1)."""
    return -side_sign(taker_side)


def markout_sign(side, future, ref):
    """D6: side * (future - ref). Positive = favorable to a passive order on `side`.

    `side` is one side in any encoding, or an array of +1/-1 (then future/ref are arrays too).
    """
    if hasattr(side, "__len__") and not isinstance(side, str):
        return side * (future - ref)
    return side_sign(side) * (future - ref)


# --- config ----------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Config:
    symbols: tuple[str, ...]
    gap_ns: int
    horizons_ns: tuple[int, ...]
    fee_bps: float
    latency_ns: int
    latency_sweep_ns: tuple[int, ...]
    placement_mean_ns: int
    placement_seed: int
    timeout_ns: int
    exposure_horizons_s: tuple[int, ...]
    order_qty: dict[str, Decimal] = field(default_factory=dict)
    toxic_horizon_ns: int = S
    bootstrap_block_ns: int = 300 * S
    bootstrap_n: int = 1000
    bootstrap_seed: int = 7
    source: str = ""

    def as_dict(self) -> dict:
        """JSON-friendly view, for provenance."""
        out = {}
        for k, v in self.__dict__.items():
            if isinstance(v, dict):
                v = {kk: str(vv) for kk, vv in v.items()}
            elif isinstance(v, tuple):
                v = list(v)
            out[k] = v
        return out


def load_config(path: Path | str = DEFAULT_CONFIG) -> Config:
    with open(path, "rb") as fh:
        raw = tomllib.load(fh)
    t, m, sim, tox, bs = raw["time"], raw["markout"], raw["sim"], raw["toxic"], raw["bootstrap"]
    return Config(
        symbols=tuple(raw["symbols"]),
        gap_ns=int(t["gap_s"] * S),
        horizons_ns=tuple(int(h) * MS for h in m["horizons_ms"]),
        fee_bps=float(m["fee_bps"]),
        latency_ns=int(sim["latency_ms"]) * MS,
        latency_sweep_ns=tuple(int(x) * MS for x in sim["latency_sweep_ms"]),
        placement_mean_ns=int(sim["placement_mean_s"] * S),
        placement_seed=int(sim["placement_seed"]),
        timeout_ns=int(sim["timeout_s"]) * S,
        exposure_horizons_s=tuple(int(x) for x in sim["exposure_horizons_s"]),
        order_qty={k: Decimal(v) for k, v in sim["order_qty"].items()},
        toxic_horizon_ns=int(tox["horizon_ms"]) * MS,
        bootstrap_block_ns=int(bs["block_s"]) * S,
        bootstrap_n=int(bs["n_boot"]),
        bootstrap_seed=int(bs["seed"]),
        source=str(Path(path).resolve()),
    )


CONFIG = load_config()

# Module-level names for the common values (all derived from CONFIG).
SYMBOLS = CONFIG.symbols
GAP_NS = CONFIG.gap_ns
GAP_S = GAP_NS / S
HORIZONS_NS = CONFIG.horizons_ns
FEE_BPS = CONFIG.fee_bps
LATENCY_NS = CONFIG.latency_ns
LATENCY_SWEEP_NS = CONFIG.latency_sweep_ns
TIMEOUT_NS = CONFIG.timeout_ns
ORDER_QTY = CONFIG.order_qty
EXPOSURE_HORIZONS_S = CONFIG.exposure_horizons_s
TOXIC_HORIZON_NS = CONFIG.toxic_horizon_ns


def tick_size(price_precision: int) -> Decimal:
    """10 ** -price_precision. The recorder does not store Kraken's tick_size (TODO G5, OQ-6), so the
    tick is derived from the instrument's price precision."""
    return Decimal(1).scaleb(-price_precision)


def horizon_label(ns: int) -> str:
    if ns >= S:
        return f"{ns / S:g}s"
    if ns >= MS:
        return f"{ns / MS:g}ms"
    return f"{ns / US:g}us"


def is_toxic(adverse, half_spread):
    """D13: the mid moved against the fill by more than the half-spread it captured."""
    return adverse < -half_spread
