"""Provenance for every output directory: what produced it, from which inputs, with which code.

    write_provenance(out_dir, config, inputs, stage="event_log", extra={...})

writes `out_dir/provenance.json` holding:
    stage       the pipeline stage / script that wrote the directory
    config      the parameter values used (plain JSON)
    inputs      name, size and sha256 of every input file (or a directory's provenance key)
    code        content hash of the code (`code_hash`), plus git commit, branch, dirty flag and changed files
    packages    versions of python and the libraries that shape numbers
    created_utc when it was written (volatile: excluded from `key`)
    key         sha256 over stage + config + inputs + code_hash

`key` is what the pipeline compares to decide whether a stage's output is current
(`is_current(out_dir, key)`); two runs of the same code on the same inputs with the same config
have the same key. The code enters the key by content (D37): every file under _CODE_PATHS, committed or
not, by path and sha256. Committing changes nothing; editing any code or config file, even uncommitted,
changes the key. Docs and notes (PROGRESS.md, ...) are outside _CODE_PATHS and never force a rebuild.
"""

import hashlib
import json
import platform
import subprocess
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from importlib import metadata
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
FILENAME = "provenance.json"
_PACKAGES = ("numpy", "pandas", "pyarrow", "sortedcontainers", "matplotlib")
_CODE_PATHS = ("toxicflow/", "scripts/", "config/", "pyproject.toml", "Makefile")


def jsonable(v, strict: bool = True):
    """Plain JSON values: Decimal -> fixed-point string (never a float), Enum -> value, Path -> str.
    `strict` rejects floats, so a price or quantity can never lose precision on its way to a row."""
    if isinstance(v, Decimal):
        return format(v, "f")
    if isinstance(v, Enum):
        return v.value
    if isinstance(v, Path):
        return str(v)
    if isinstance(v, dict):
        return {str(jsonable(k, strict)): jsonable(x, strict) for k, x in v.items()}
    if isinstance(v, (list, tuple, set, frozenset)):
        return [jsonable(x, strict) for x in (sorted(v) if isinstance(v, (set, frozenset)) else v)]
    if isinstance(v, float) and strict:
        raise TypeError(f"float {v!r} in a result row: prices and quantities must stay Decimal")
    return v


def stable_hash(obj) -> str:
    """sha256 of the canonical JSON form (sorted keys), for configuration and run identity."""
    text = json.dumps(jsonable(obj, strict=False), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode()).hexdigest()


@lru_cache(maxsize=4096)
def _sha256(path: str, size: int, mtime_ns: int) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def file_info(path: Path | str) -> dict:
    """Identity of an input file: name, size and content hash (the path is informational)."""
    path = Path(path)
    st = path.stat()
    return {"name": path.name, "path": str(path), "bytes": st.st_size,
            "sha256": _sha256(str(path.resolve()), st.st_size, st.st_mtime_ns)}


def input_info(path: Path | str) -> dict:
    """A file -> file_info; a directory with a provenance.json -> its key (cheap, and exact)."""
    path = Path(path)
    if path.is_dir():
        prov = read_provenance(path)
        return {"name": path.name, "path": str(path), "provenance_key": prov.get("key") if prov else None}
    return file_info(path)


def git_state(repo: Path = REPO) -> dict:
    """Commit and working-tree state of the code that produced a run. `dirty` True means the
    results cannot be attributed to `commit` alone; None means git could not be asked."""
    def git(*args):
        try:
            out = subprocess.run(["git", *args], cwd=repo, capture_output=True, text=True, timeout=30)
        except (OSError, subprocess.SubprocessError):
            return None
        return out.stdout if out.returncode == 0 else None

    commit, branch, status = git("rev-parse", "HEAD"), git("rev-parse", "--abbrev-ref", "HEAD"), git(
        "status", "--porcelain")
    changed = None if status is None else sorted(line[3:] for line in status.splitlines() if line.strip())
    return {
        "commit": commit.strip() if commit else None,
        "branch": branch.strip() if branch else None,
        "dirty": None if changed is None else bool(changed),
        "changed_files": changed,
    }


def _code_files(repo: Path) -> list[Path]:
    """Every non-ignored file under _CODE_PATHS (tracked or not); a filesystem walk if git is unavailable."""
    try:
        out = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard", "--", *_CODE_PATHS],
                             cwd=repo, capture_output=True, text=True, timeout=30)
        if out.returncode == 0:
            return sorted({repo / f for f in out.stdout.splitlines() if (repo / f).is_file()})
    except (OSError, subprocess.SubprocessError):
        pass
    files = set()
    for p in _CODE_PATHS:
        path = repo / p
        if path.is_file():
            files.add(path)
        elif path.is_dir():
            files.update(f for f in path.rglob("*") if f.is_file() and "__pycache__" not in f.parts)
    return sorted(files)


def code_hash(repo: Path = REPO) -> str:
    """sha256 over (relative path, content sha256) of every code and config file: the code's identity."""
    rows = []
    for f in _code_files(repo):
        st = f.stat()
        rows.append([f.relative_to(repo).as_posix(), _sha256(str(f), st.st_size, st.st_mtime_ns)])
    return stable_hash(rows)


def package_versions() -> dict:
    out = {"python": platform.python_version()}
    for name in _PACKAGES:
        try:
            out[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            out[name] = None
    return out


def provenance_key(stage: str, config, inputs: list[dict], code_sha: str | None = None) -> str:
    """Identity of a stage's output: stage, config, input contents and code content (code_hash)."""
    return stable_hash({"stage": stage, "config": config,
                        "inputs": [[i.get("name"), i.get("sha256") or i.get("provenance_key")] for i in inputs],
                        "code": code_sha if code_sha is not None else code_hash()})


def write_provenance(out_dir: Path | str, config, inputs, stage: str = "", extra: dict | None = None) -> dict:
    """Write out_dir/provenance.json and return it. `inputs` are paths (files or stage directories)."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    cfg = config.as_dict() if hasattr(config, "as_dict") else config
    infos = [input_info(p) for p in inputs]
    code = {"code_hash": code_hash(), **git_state()}
    doc = {
        "stage": stage,
        "key": provenance_key(stage, jsonable(cfg, strict=False), infos, code["code_hash"]),
        "config": jsonable(cfg, strict=False),
        "inputs": infos,
        "code": code,
        "packages": package_versions(),
        "created_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    if extra:
        doc["extra"] = jsonable(extra, strict=False)
    (out_dir / FILENAME).write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return doc


def read_provenance(out_dir: Path | str) -> dict | None:
    path = Path(out_dir) / FILENAME
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def is_current(out_dir: Path | str, stage: str, config, inputs) -> bool:
    """True if out_dir holds output of this stage for exactly these inputs, config and code."""
    prov = read_provenance(out_dir)
    if prov is None:
        return False
    cfg = config.as_dict() if hasattr(config, "as_dict") else config
    return prov.get("key") == provenance_key(stage, jsonable(cfg, strict=False), [input_info(p) for p in inputs])
