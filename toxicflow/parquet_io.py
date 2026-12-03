"""Deterministic Parquet output and content hashes for the pipeline's tables.

Every stage writes through here, so files from the same rows come out with the same writer settings,
and determinism is tested by content (content_hash), never by file bytes (which embed the writer's
version string).
"""

import hashlib
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

WRITE_OPTIONS = {"compression": "zstd", "compression_level": 3, "use_dictionary": True,
                 "write_statistics": True}
ROW_GROUP = 256 * 1024


class ChunkedWriter:
    """Append tables (or column dicts name -> list) to one Parquet file with a fixed schema."""

    def __init__(self, path: Path | str, schema: pa.Schema):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.schema = schema
        self.rows = 0
        self._writer = pq.ParquetWriter(self.path, schema, **WRITE_OPTIONS)

    def write(self, table: pa.Table | dict[str, list]) -> None:
        if not isinstance(table, pa.Table):
            table = pa.table({f.name: pa.array(table[f.name], type=f.type) for f in self.schema}, schema=self.schema)
        if table.num_rows:
            self._writer.write_table(table, row_group_size=ROW_GROUP)
            self.rows += table.num_rows

    def close(self) -> None:
        self._writer.close()


def write_table(table: pa.Table, path: Path | str) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path, row_group_size=ROW_GROUP, **WRITE_OPTIONS)
    return path


def content_hash(table_or_path: pa.Table | Path | str) -> str:
    """sha256 of the table's column names, types and values in a canonical form (null masks, then values
    with nulls filled), so equal rows hash alike whatever their chunking, buffers or file bytes. A file is
    read one column at a time, so memory stays at about one column."""
    if isinstance(table_or_path, pa.Table):
        names = table_or_path.column_names
        get = table_or_path.column
        n = table_or_path.num_rows
    else:
        pf = pq.ParquetFile(table_or_path)
        names = pf.schema_arrow.names
        n = pf.metadata.num_rows
        get = lambda name: pq.read_table(table_or_path, columns=[name]).column(0)  # noqa: E731
    h = hashlib.sha256()
    h.update(str(n).encode())
    for name in names:
        h.update(name.encode() + b"\0")
        col = get(name)
        _digest(h, col.combine_chunks() if isinstance(col, pa.ChunkedArray) else col)
    return h.hexdigest()


def _digest(h, arr: pa.Array) -> None:
    t = arr.type
    is_list = pa.types.is_list(t) or pa.types.is_large_list(t)
    # a list's child field name is not content (Parquet renames "item" to "element")
    h.update((f"list<{t.value_type}>" if is_list else str(t)).encode() + b"\0")
    h.update(np.packbits(arr.is_null().to_numpy(zero_copy_only=False)).tobytes())
    if is_list:
        h.update(pc.list_value_length(arr).fill_null(-1).to_numpy(zero_copy_only=False).astype(np.int64).tobytes())
        _digest(h, pc.list_flatten(arr))
    elif pa.types.is_dictionary(t):
        _digest(h, arr.dictionary_decode())
    elif pa.types.is_null(t):
        pass  # all null: the type and the null bitmap above are the content
    elif pa.types.is_string(t) or pa.types.is_binary(t) or pa.types.is_large_string(t) \
            or pa.types.is_large_binary(t) or pa.types.is_string_view(t) or pa.types.is_binary_view(t):
        text = pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t)
        if pa.types.is_string_view(t) or pa.types.is_binary_view(t):
            arr = arr.cast(pa.large_string() if text else pa.large_binary())
        filled = pa.concat_arrays([arr.fill_null("" if text else b"")])  # offset 0, fresh buffers
        wide = pa.types.is_large_string(filled.type) or pa.types.is_large_binary(filled.type)
        offsets = np.frombuffer(filled.buffers()[1], dtype=np.int64 if wide else np.int32)[: len(filled) + 1]
        h.update(np.diff(offsets).astype(np.int64).tobytes())
        data = filled.buffers()[2]
        if data is not None:
            h.update(memoryview(data)[offsets[0]:offsets[-1]])
    elif pa.types.is_boolean(t):
        h.update(np.packbits(arr.fill_null(False).to_numpy(zero_copy_only=False)).tobytes())
    else:
        h.update(arr.fill_null(0).to_numpy(zero_copy_only=False).tobytes())
