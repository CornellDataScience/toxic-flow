from toxicflow.provenance import code_hash, is_current, provenance_key, read_provenance, stable_hash, write_provenance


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


def test_key_follows_code_content_not_commits(tmp_path, monkeypatch):
    """D37: the code enters the key by content. Editing a code file (committed or not) changes the key; a file
    outside the code paths (notes) does not; the same content gives the same key whatever the commit."""
    import subprocess

    import toxicflow.provenance as prov

    repo = tmp_path / "repo"
    (repo / "toxicflow").mkdir(parents=True)
    (repo / "toxicflow" / "a.py").write_text("x = 1\n")
    (repo / "PROGRESS.md").write_text("notes\n")
    git = lambda *a: subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *a], cwd=repo,  # noqa: E731
                                    capture_output=True, check=True)
    git("init", "-q")
    h0 = code_hash(repo)
    (repo / "PROGRESS.md").write_text("more notes\n")
    assert code_hash(repo) == h0
    git("add", "-A")
    git("commit", "-qm", "c1")
    assert code_hash(repo) == h0  # committing changes nothing
    (repo / "toxicflow" / "a.py").write_text("x = 2\n")
    h1 = code_hash(repo)
    assert h1 != h0  # an uncommitted edit is a different code state
    (repo / "toxicflow" / "b.py").write_text("y = 1\n")
    assert code_hash(repo) != h1  # so is a new, untracked file
    monkeypatch.setattr(prov, "code_hash", lambda repo=None: h0)
    assert provenance_key("s", {}, []) == provenance_key("s", {}, [], h0) != provenance_key("s", {}, [], h1)
