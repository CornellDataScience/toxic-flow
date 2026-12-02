from toxicflow.provenance import is_current, read_provenance, stable_hash, write_provenance


def test_write_read_and_currency(tmp_path):
    src = tmp_path / "in.txt"
    src.write_text("hello")
    out = tmp_path / "out"
    doc = write_provenance(out, {"a": 1, "x": 0.5}, [src], stage="s1", extra={"n": 3})
    back = read_provenance(out)
    assert back["key"] == doc["key"] and back["stage"] == "s1" and back["inputs"][0]["bytes"] == 5
    assert back["code"]["commit"] and back["packages"]["numpy"] and back["created_utc"]
    assert is_current(out, "s1", {"a": 1, "x": 0.5}, [src])
    assert not is_current(out, "s1", {"a": 2, "x": 0.5}, [src])  # config changed
    assert not is_current(out, "s2", {"a": 1, "x": 0.5}, [src])  # other stage
    src.write_text("changed")
    assert not is_current(out, "s1", {"a": 1, "x": 0.5}, [src])  # input content changed


def test_directory_input_uses_its_key(tmp_path):
    up = tmp_path / "up"
    write_provenance(up, {}, [], stage="up")
    down = tmp_path / "down"
    write_provenance(down, {}, [up], stage="down")
    assert read_provenance(down)["inputs"][0]["provenance_key"] == read_provenance(up)["key"]


def test_stable_hash_ignores_key_order():
    assert stable_hash({"a": 1, "b": [1, 2]}) == stable_hash({"b": [1, 2], "a": 1})
