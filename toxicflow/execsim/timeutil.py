"""Exchange timestamps as integer nanoseconds, and tick helpers.

Kraken sends RFC 3339 strings with up to nine fractional digits
('2026-10-18T02:06:55.103101894Z'). Floats cannot hold that precision, so
parsing is done on the digits.
"""

from datetime import datetime, timezone
from decimal import Decimal

from toxicflow.conventions import MS, S, parse_ts_ns, tick_size

def parse_rfc3339_ns(ts: str) -> int:
    """'2026-10-18T02:06:55.103101894Z' -> ns since the epoch, exact (conventions.parse_ts_ns)."""
    return parse_ts_ns(ts)


def format_ns(ns: int) -> str:
    """Inverse of parse_rfc3339_ns for UTC: always nine fractional digits and 'Z'."""
    secs, frac = divmod(ns, S)
    return datetime.fromtimestamp(secs, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + f".{frac:09d}Z"


def default_tick(price_precision: int) -> Decimal:
    """10 ** -price_precision (conventions.tick_size). The recorder does not store tick_size (G5, OQ-6)."""
    return tick_size(price_precision)
