"""Position-stamped, in-order iteration over hourly recordings.

Yields StreamRecords for one stream across files sorted by name (= time). `seq`
is the clock: records are never sorted by timestamp. Besides the recorded
`meta` and `msg` lines it emits two synthetic markers so the replay engine sees
every discontinuity explicitly:

    gap        recv_ns jumped by more than `gap_ns` since the previous message
    truncated  the file ended early or its tail was corrupt; the rest of that
               file is skipped and iteration continues with the next file

read_recording() swallows EOFError/JSONDecodeError silently, which would hide a
truncated tail, so the line loop is repeated here with the same parsing.
"""

import gzip
import json
import re
import zlib
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path

from toxicflow.conventions import GAP_NS
from toxicflow.kraken.config import DATA_DIR
from toxicflow.kraken.ws import loads

KIND_META = "meta"
KIND_MSG = "msg"
KIND_GAP = "gap"
KIND_TRUNCATED = "truncated"

DEFAULT_GAP_NS = GAP_NS  # conventions: the one gap threshold

_SUFFIX = ".jsonl.gz"
# A killed writer leaves a short gzip member, a partial line, or (when restarted
# in the same hour) a new member glued onto garbage.
_CORRUPT_TAIL = (EOFError, gzip.BadGzipFile, zlib.error, UnicodeDecodeError, json.JSONDecodeError, KeyError)


@dataclass(frozen=True, slots=True)
class StreamRecord:
    file: Path
    line_no: int  # 1-based line in `file` (for markers: the line they precede)
    seq: int  # global position over everything this reader yields
    recv_ns: int  # local receive clock; only meaningful for gap detection
    kind: str  # KIND_*
    payload: dict

    @property
    def is_meta(self) -> bool:
        return self.kind == KIND_META

    @property
    def pos(self) -> int:
        """msg_pos(file, line_no): the record's global position (see msg_pos)."""
        return msg_pos(self.file, self.line_no)


def file_hour(path: Path, stream: str) -> datetime:
    stamp = path.name.removeprefix(f"{stream}_").removesuffix(_SUFFIX)
    return datetime.strptime(stamp, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)


def list_files(
    root: Path, stream: str, start: datetime | None = None, end: datetime | None = None
) -> list[Path]:
    """Hourly files of `stream` whose hour overlaps [start, end), oldest first."""
    hours = []
    for path in Path(root, stream).glob(f"*/{stream}_*{_SUFFIX}"):
        hour = file_hour(path, stream)
        if (start is None or hour + timedelta(hours=1) > start) and (end is None or hour < end):
            hours.append((hour, path))
    return [p for _, p in sorted(hours)]


class RecordingReader:
    def __init__(
        self,
        root: Path | None = None,
        stream: str = "l3",
        symbols: Iterable[str] | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        gap_ns: int = DEFAULT_GAP_NS,
        files: Iterable[Path] | None = None,
    ):
        """`start`/`end` are tz-aware datetimes selecting files by hour. `files` overrides discovery."""
        self.stream = stream
        self.symbols = frozenset(symbols) if symbols else None
        self.gap_ns = gap_ns
        root = Path(root) if root is not None else DATA_DIR / "raw"
        self.files = [Path(f) for f in files] if files is not None else list_files(root, stream, start, end)
        self.stats: Counter = Counter()

    def __iter__(self) -> Iterator[StreamRecord]:
        stamp = _Stamper(self)
        for path in self.files:
            line_no = 0
            try:
                with gzip.open(path, "rt", encoding="utf-8") as fh:
                    for line in fh:
                        rec = loads(line)
                        line_no += 1  # counts lines parsed, so a marker's line_no + 1 is the first bad line
                        kind = KIND_META if "meta" in rec else KIND_MSG
                        yield from stamp.line(path, line_no, rec["recv_ns"], kind, rec[kind])
            except _CORRUPT_TAIL as exc:
                yield stamp.truncated(path, line_no, f"{type(exc).__name__}: {exc}")

    def _filter(self, payload: dict) -> dict | None:
        """Keep only configured symbols' items; None if a data message had items but none match."""
        data = payload.get("data")
        if self.symbols is None or not isinstance(data, list):
            return payload
        kept = [it for it in data if not isinstance(it, dict) or "symbol" not in it or it["symbol"] in self.symbols]
        if data and not kept:
            return None
        return payload if len(kept) == len(data) else {**payload, "data": kept}


class _Stamper:
    """Turns parsed lines into StreamRecords: seq numbers, gap markers and the symbol filter.
    Shared by RecordingReader and records_from() so in-memory tapes behave exactly like files."""

    def __init__(self, reader: "RecordingReader"):
        self.reader = reader
        self.seq = 0
        self.last_recv: int | None = None
        self.last_in_file: dict[Path, int] = {}

    def _next(self, *args) -> StreamRecord:
        rec = StreamRecord(*args[:2], self.seq, *args[2:])
        self.seq += 1
        return rec

    def line(self, path: Path, line_no: int, recv_ns: int, kind: str, payload: dict) -> Iterator[StreamRecord]:
        r = self.reader
        self.last_in_file[path] = recv_ns
        if kind == KIND_MSG:
            if self.last_recv is not None and recv_ns - self.last_recv > r.gap_ns:
                r.stats[KIND_GAP] += 1
                info = {"gap_ns": recv_ns - self.last_recv, "prev_recv_ns": self.last_recv}
                yield self._next(path, line_no, recv_ns, KIND_GAP, info)
            self.last_recv = recv_ns
            payload = r._filter(payload)
            if payload is None:
                return
        r.stats[kind] += 1
        yield self._next(path, line_no, recv_ns, kind, payload)

    def truncated(self, path: Path, lines_read: int, error: str) -> StreamRecord:
        self.reader.stats[KIND_TRUNCATED] += 1
        info = {"error": error, "lines_read": lines_read}
        return self._next(path, lines_read + 1, self.last_in_file.get(path, 0), KIND_TRUNCATED, info)


SYNTHETIC_FILE = Path("synthetic_1970-01-01T00.jsonl.gz")


def records_from(lines: Iterable[tuple[int, str, dict]], file: Path = SYNTHETIC_FILE,
                 symbols: Iterable[str] | None = None, gap_ns: int = DEFAULT_GAP_NS) -> Iterator[StreamRecord]:
    """StreamRecords for in-memory (recv_ns, "meta" | "msg", payload) lines, exactly as RecordingReader
    would yield them from one file holding those lines (gap markers, seq, symbol filter)."""
    stamp = _Stamper(RecordingReader(files=[], symbols=symbols, gap_ns=gap_ns))
    for line_no, (recv_ns, kind, payload) in enumerate(lines, 1):
        yield from stamp.line(Path(file), line_no, recv_ns, kind, payload)


_HOUR = re.compile(r"_(\d{4}-\d{2}-\d{2}T\d{2})\.jsonl(?:\.gz)?$")
POS_PER_FILE = 10**9  # message positions: file hour * POS_PER_FILE + line number


@lru_cache(maxsize=4096)
def _file_base(name: str) -> int:
    m = _HOUR.search(name)
    if m is None:
        raise ValueError(f"cannot derive a message position from {name}: expected *_YYYY-MM-DDTHH.jsonl.gz")
    hour = int(datetime.strptime(m.group(1), "%Y-%m-%dT%H").replace(tzinfo=timezone.utc).timestamp()) // 3600
    return hour * POS_PER_FILE


def msg_pos(file: Path | str, line_no: int) -> int:
    """Global, order-preserving identity of a recorded line: (hours since the epoch of the file's
    hour) * 10**9 + line number. Independent of which files a run reads, so positions written by
    one stage can be looked up by another. Recordings are hourly, so positions of one stream
    increase in reading order."""
    if not 0 <= line_no < POS_PER_FILE:
        raise ValueError(f"line number {line_no} out of range")
    return _file_base(Path(file).name) + line_no


def record_pos(rec: StreamRecord) -> int:
    return msg_pos(rec.file, rec.line_no)


def book_items(record: StreamRecord, channel: str = "level3") -> Iterator[tuple[str, dict]]:
    """(msg_type, item) for each snapshot/update item of `channel` in a msg record."""
    if record.kind != KIND_MSG:
        return
    msg = record.payload
    if msg.get("channel") == channel and msg.get("type") in ("snapshot", "update"):
        for item in msg["data"]:
            yield msg["type"], item
