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
- Results: `pytest` 412 passed / 12 skipped; `pytest --realdata` on the M1 commit 424 passed.

Open items: none.

## M2: one validity implementation

**What changed**
- New `toxicflow/validity.py`: the only validity implementation (D1–D4, D21–D27).
  - `BookFeedTracker` covers the L3 and L2 feeds; `TradeFeedTracker` covers the trade feed (segments of the
    live public stream, cut at trade_id gaps, unusable prints and conflicting duplicates).
  - `Validity` holds the table (`valid_intervals.parquet`: one row per interval in exchange time, with
    receive times, message positions, items and resyncs) plus `coverage.json`.
  - Queries: `item_interval(feed, sym, pos)`, `interval_at(feed, sym, ts)`, `covers(...)`.
- Consumers now read only this table:
  - `execsim` (replay engine, `attribute_trades`, `TradeIndex.healthy`, `evaluate_modes`, `sample_mids`);
  - the event log (`valid`, trade-feed health, `l3_valid`);
  - `BookQuery`'s adapter (it keeps only trusted items and resets at a snapshot inside an interval);
  - `phase0_audit`, `validate_recording` (now a thin wrapper).
- Deleted: `toxicflow/kraken/intervals.py`, `tests/test_intervals.py` (its scenarios moved to
  `tests/test_validity.py`), the trade-segment logic in `execsim/trades.py`, the engine's
  "first checksum-valid item validates" path, and the three private timestamp parsers (D27).
- `scripts/valid_intervals.py` is the `validity` stage: `data/derived/validity/`, skipped when its
  provenance is current, `--force` to rebuild.
- `StreamRecord.pos` / `msg_pos(file, line)`: a message position that is stable across runs (D22).

**Tests.** New: `tests/test_validity.py`, 26 tests plus 2 realdata. Rewritten (each explained in the
commit message): replay engine tests for D3/D4 semantics, the invariant fuzzer (it now produces
breaking resyncs), the results tests (rotation is no longer a break), the trades tests (feed spans
replace segments), the event log test builder.
- `pytest`: 434 passed / 14 skipped.
- `pytest --realdata`: 448 passed (16 min 53 s).

**12 h capture** (`python scripts/valid_intervals.py --force`, 406 s, about 180 MB):

| feed | symbol | valid % | intervals | median length | median without D4 | share of valid time in intervals ≥ 2 min | checksum fails | resyncs continuous / breaking |
|---|---|---|---|---|---|---|---|---|
| L3 | BTC/USD | 99.78 | 285 | 73.2 s | 65.8 s | 84.0% | 28 | 47 / 254 |
| L3 | ETH/USD | 99.94 | 71 | 438.1 s | 425.5 s | 97.6% | 17 | 3 / 51 |
| L2 | BTC/USD | 99.96 | 15 | 3599 s | 3501 s | 100% | 0 | 1 / 11 |
| L2 | ETH/USD | 99.96 | 16 | 3502 s | 3502 s | 100% | 0 | 0 / 12 |
| trades | each | 99.89 | 4 | 10868 s | – | 100% | – | – |

- Streams. L3: 13 sessions, no receive gap, 2 reconnects. Public: 1 gap (5.23 s), 3 reconnects.
  Trades: 54,497 prints and 4 trade_id gaps.
- Checksum pass rate: 99.9990% for BTC, 99.9996% for ETH. Every failure is a desync, followed by a
  new snapshot within about a second.
- **What D4 bought.**
  - BTC's median interval goes from 65.8 s to 73.2 s; 47 of 301 resyncs were continuous.
  - The breaking ones really differ in content. The first differing rank is 1 for 132 of the 254,
    2–10 for 52, and ≥ 11 for 70. Only 2 differ in queue order alone. 11 breaks are file
    boundaries where the post-rotation snapshot differs.
  - Counterfactual: breaking only when the top 10 levels differ would give a median of 111 s.
    That relaxation is not taken; see D28 (OPEN).
- L2 breaks at every file boundary because the post-rotation L2 snapshot differs, mostly at rank 1.
  Updates are lost between unsubscribe and resubscribe. L2 is used only for parity checks.

**Open items**
- D28 (OPEN): BTC intervals stay short (median 73 s, 16% of valid time in intervals under 2 min), and
  that censors 60 s orders. Changing D4 to compare only the top 10 levels would lengthen them; it is
  recorded, not applied.

## M3: the event log

**What changed**
- **One matcher (D29).** `execsim.trades.Attributor` is the only fill/cancel matcher. It matches on the
  item µs (+1 µs for a sweep's later prints), on the same book side and price. `attribute_trades` and the
  event log both call it. The event log's own `TradeIndex`, `EventL3Book` and its ±100 ms
  order-timestamp matcher are deleted.
- **Rewrite.** `toxicflow/kraken/eventlog.py` runs one pass in stream order through `SimL3Book` (which now
  reports qty ahead, level rank and the IDs dropped by truncation). It writes typed Parquet:
  - `events.parquet` (msg_id, in_msg_idx, item/order/receive times, ±1 side, ticks and lots, queue
    position, qty ahead, level rank, labels, matched trades, valid);
  - `trades.parquet` (hidden_liquidity, matched_qty, the events each trade explains);
  - `top_of_book.parquet` (new: best bid/ask, sizes, mid, spread in ticks, microprice, valid);
  - `summary.json` (reconciliation checks).
- **Labels:** D30 (structural reentry, `is_refill`) and D31 (`delete_kind` / `reduction_kind`; the old
  `refill` is split into `size_up` and `readd`).
- **Determinism:** `toxicflow/parquet_io.py` holds the fixed writer settings and a canonical content hash
  (null masks and values, column by column). Tests compare hashes, not bytes.
- **The `eventlog` stage:** `scripts/build_event_log.py` writes `data/derived/eventlog/` and skips the
  build when its provenance is current.

**Tests.** `tests/test_eventlog.py` was rewritten for the new API (15 tests):
- the §4.1 regression (a delete stamped with its order's original time still matches its trade);
- a print outside the item µs is not a fill;
- a multi-order sweep in one message, and a multi-level sweep (+1 µs print → `trade_plausible`);
- ambiguous reductions resolve to `unknown` (partial trade cover; trade_id hole);
- structural reentry, and an old-timestamp add that is not one;
- queue state; readd and amend; validity; an earlier cancel does not steal a later fill;
- top of book and microprice; deterministic Parquet; `SimL3Book` against `L3Book`.

A realdata test on hour 03 checks:
- rows equal raw events;
- consumed lots agree between events and trades;
- no price has more fill volume than trade volume;
- the event log's fills are exactly `attribute_trades`' fully covered reductions.

**12 h capture.** The event log builds in 437 s (validity: 390 s). The whole `build_event_log.py --force`
run (both stages) peaks at 2.9 GB RSS, in the summary pass; the builder itself holds about 600 MB. Two
builds give identical content hashes for all three tables. Before = the M1 code (`git archive 91b4c6c`, old ±100 ms matcher on the per-order timestamp);
after = this milestone.

| | BTC before | BTC after | ETH before | ETH after |
|---|---|---|---|---|
| valid reductions (deletes + modify-downs) | 1,356,802 | 1,356,895 | 2,134,435 | 2,134,587 |
| fill | 0.25% | 3.02% | 0.06% | 0.62% |
| cancel | 99.43% | 96.98% | 99.85% | 99.38% |
| unknown | 0.32% | 0.00% (40) | 0.08% | 0.00% (57) |
| … at the touch: n | 102,529 | 102,558 | 100,485 | 100,499 |
| … at the touch: fill | 3.29% | 39.96% | 1.38% | 13.12% |
| … at the touch: cancel | 92.42% | 60.00% | 96.89% | 86.82% |
| … at the touch: unknown | 4.30% | 0.04% | 1.73% | 0.06% |
| trade volume explained by L3 reductions | 9.58% | 99.81% | 21.84% | 99.67% |
| trades with hidden liquidity (in valid L3 time) | – | 53 (0.13%) | – | 34 (0.26%) |
| fills not at the front of their queue (FIFO check) | 322 | 0 | 155 | 0 |
| matches with trade time = anchor time (before: \|dt\| = 0 vs the order timestamp; after: fills matched in the item µs, the rest at +1 µs) | 0.0% | 99.0% | 0.1% | 99.3% |

Why the fill share rose about twelvefold at the touch:
- The old matcher looked for trades within ±100 ms of the event's own `timestamp`. For a delete that is
  usually the order's original time, seconds or minutes earlier, so the real print, stamped at the
  item's time, fell outside the window.
- It also matched whatever print happened to fall inside that window. Its matches were spread uniformly
  over ±100 ms (median |dt| 30 ms, 0.0% exact), so most fills it did find were wrong. That is why 322
  "fills" sat behind other orders in the queue.
- Anchored on the item µs, 99.8% (BTC) and 99.7% (ETH) of trade volume is explained by L3 reductions.
  The rest is hidden liquidity: 53 and 34 prints.
- Fills are still only 3.0% / 0.6% of all reductions, because 92% / 95% of reductions are cancels away
  from the touch, which cannot be executions.
- No unmatched print has a reduction just behind the touch in the same µs, so the at-the-touch test
  does not hide multi-level sweeps.

Adds (valid rows, BTC / ETH):

| label | BTC | ETH |
|---|---|---|
| reentry (truncated ID at the deepest level) | 1,061,324 | 1,504,430 |
| reentry (old timestamp at the deepest level) | 21,303 | 14,137 |
| add_old_ts | 1 | 0 |
| readd (recently deleted) | 494,149 | 757,573 |
| readd (truncated ID, not at the deepest level) | 3,611 | 1,335 |
| new | 882,215 | 1,449,461 |

**Open items**
- D33: prints with no visible reduction (hidden liquidity, 0.13% / 0.26% of trades) are not queue-aware
  fills.
