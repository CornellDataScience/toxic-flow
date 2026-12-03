"""Canonical content hashes (D32) for every column type the pipeline writes."""

import pandas as pd
import pyarrow as pa

from toxicflow.parquet_io import content_hash


def test_hash_covers_nullable_strings_from_pandas_and_all_null_columns():
    """Regression: pandas writes text as large_string; a nullable one (e.g. shadow's skip reasons) used to fail
    in fill_null(0). All-null object columns arrive as the null type."""
    df = pd.DataFrame({"reason": ["a", None, "bc"], "empty": [None, None, None], "n": [1, 2, 3]})
    t = pa.Table.from_pandas(df, preserve_index=False)
    assert t.schema.field("empty").type == pa.null()
    h = content_hash(t)
    assert h == content_hash(pa.Table.from_pandas(df.copy(), preserve_index=False))
    assert h != content_hash(pa.Table.from_pandas(df.assign(reason=["a", None, "bd"]), preserve_index=False))
    assert h != content_hash(pa.Table.from_pandas(df.assign(reason=["a", "", "bc"]), preserve_index=False))


def test_view_strings_hash_by_content():
    a, b = pa.array(["x", None, "yz"]), pa.array(["x", None, "yy"])
    v = lambda arr: content_hash(pa.table({"c": arr.cast(pa.string_view())}))  # noqa: E731
    assert v(a) == v(a) != v(b)
