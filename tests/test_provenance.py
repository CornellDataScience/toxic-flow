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


def test_stage_key_covers_only_the_code_the_stage_imports(tmp_path):
    """D37: a stage passes its script; the key covers the local modules it imports (transitively, including
    package __init__ files, relative imports and scripts imported by name) plus config/, nothing else."""
    from toxicflow.provenance import code_closure

    repo = tmp_path
    (repo / "toxicflow" / "pkg").mkdir(parents=True)
    (repo / "scripts").mkdir()
    (repo / "config").mkdir()
    (repo / "toxicflow" / "__init__.py").write_text("")
    (repo / "toxicflow" / "pkg" / "__init__.py").write_text("")
    (repo / "toxicflow" / "pkg" / "a.py").write_text("from .b import f\n")
    (repo / "toxicflow" / "pkg" / "b.py").write_text("def f(): return 1\n")
    (repo / "toxicflow" / "other.py").write_text("x = 1\n")
    (repo / "scripts" / "helper.py").write_text("def g():\n    from toxicflow.pkg import a\n")
    (repo / "scripts" / "stage.py").write_text("import helper\n")
    (repo / "config" / "default.toml").write_text("x = 1\n")
    entry = [repo / "scripts" / "stage.py"]
    names = {f.relative_to(repo.resolve()).as_posix() for f in code_closure(entry, repo)}
    assert names == {"scripts/stage.py", "scripts/helper.py", "toxicflow/__init__.py", "toxicflow/pkg/__init__.py",
                     "toxicflow/pkg/a.py", "toxicflow/pkg/b.py", "config/default.toml"}
    h0 = code_hash(repo, entries=entry)
    (repo / "toxicflow" / "other.py").write_text("x = 2\n")
    assert code_hash(repo, entries=entry) == h0  # not imported by the stage
    (repo / "toxicflow" / "pkg" / "b.py").write_text("def f(): return 2\n")
    assert code_hash(repo, entries=entry) != h0  # imported through a relative import, two levels down


def test_code_edited_while_a_stage_runs_marks_its_output_stale(tmp_path, monkeypatch):
    """A stage runs the code it imported at start but writes provenance at the end. If its code changed in between,
    the end-of-run hash describes code that never ran: the key must not match, so the next run rebuilds."""
    import toxicflow.provenance as prov
    from toxicflow.provenance import REPO

    entry = [REPO / "scripts" / "simulate.py"]
    write_provenance(tmp_path / "fresh", {}, [], stage="s", code=entry)
    assert is_current(tmp_path / "fresh", "s", {}, [], code=entry)
    newest = max(f.stat().st_mtime_ns for f in prov.code_closure(entry))
    monkeypatch.setattr(prov, "_STARTED_NS", newest - 1)  # the stage started just before its newest file was saved
    doc = write_provenance(tmp_path / "edited", {}, [], stage="s", code=entry)
    assert doc["stale_code"] and doc["key"].startswith("stale:")
    assert not is_current(tmp_path / "edited", "s", {}, [], code=entry)
