# Progress log: `fix/markout-pipeline`

One section per milestone of `FIX_AND_MARKOUT_PLAN.md`: what changed, test results, numbers on the
12 h capture, and open items. Decisions are in `DECISIONS.md`.

## M0 + M1: environment, test hygiene, conventions, provenance

M0 and M1 were done in one working tree, so they land in one commit (each test run below was at a
milestone boundary).

**M0: environment and tests**
- `pyproject.toml`: added `pyarrow>=15` (Parquet outputs). Re-sync with `pip install -e ".[dev]"`
  (the repo `.venv` had no numpy, which caused collection errors). README setup section updated.
- `.gitignore`: `!.env.example` (the slash form did not re-include it); `.DS_Store`.
- Repo-root `conftest.py`: the `--realdata` flag and the `realdata` marker (D20). Every test that reads
  `data/raw/` is marked: `test_execsim_replay_real.py`, `test_execsim_parity.py` (module level),
  `test_markout_curve.py::test_report_end_to_end`, and the data tests in `test_bookquery.py`.
- `test_bookquery.py::test_real_every_checksum_matches` asserted zero checksum failures on the real
  capture, which is false. It now asserts that `build_tables` finds exactly the failures
  `IntervalTracker` finds (the test was wrong; it was not weakened).
- Results: `pytest` 404 passed / 12 skipped; `pytest --realdata` 416 passed (9 min 50 s).

**M1: conventions and provenance**
- `config/default.toml` holds every parameter. `toxicflow/conventions.py` loads it and is the only
  home of units, side encoding (bid = +1, ask = −1), `markout_sign` (D6), the horizon grid (D15), the
  gap threshold, latency (D7), order sizes (D9/D17), fee (D12), and `is_toxic` (D13).
- Removed duplicates. `bookquery.book` now uses ±1 side codes (previously 0/1) and the shared names.
  `execsim.timeutil` tick size, `execsim.models.Side`, the reader gap, `SimConfig.latency_ns` (now
  100 ms, D18), the execsim and bookquery horizon defaults, `markout_curve.log_horizons` (deleted,
  along with its test), and the gap/horizon literals in all scripts now import from conventions.
- `toxicflow/provenance.py`: `write_provenance` / `is_current`. The key covers stage + config +
  input hashes + code state (D19). `execsim.results` reuses it (its private copies were deleted).
  `build_event_log`, `valid_intervals`, `run_simulation` and `markout_report` write `provenance.json`.
- Tests: `tests/test_conventions.py`, `tests/test_provenance.py`. Tests written for zero latency now
  pass `latency_ns=0` explicitly; `test_execsim_results` expects `provenance.json` in a run dir.
- Grep check (`grep -rnE "1_000_000_000|5\.0|0\.001|horizons|BID *=|ASK *="`): only the conventions
  module, docstring examples, and the `phase0_audit.HORIZONS_S = EXPOSURE_HORIZONS_S` alias remain.
- Results: `pytest` 412 passed / 12 skipped; `pytest --realdata` on the M1 commit: see M2 section.

Open items: none.
