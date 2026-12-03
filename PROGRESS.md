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

## M4: BookQuery reads the event log

**What changed**
- `bookquery/adapter.py` is now a thin loader for `events.parquet` (valid rows), `trades.parquet` and
  the L3 rows of `valid_intervals.parquet`. `Books` holds one lazily built BookQuery per symbol. The
  raw-JSON path (`build_tables`) is deleted, after the parity check below.
- One top-of-book row per message (cache version 3), which gives D5's pre-message state (D36). New
  accessors:
  - `mid_pre(msg_id)` and `book_after(msg_id)`;
  - `mid_before(t)` (strictly before t) and `microprice_at(t)`;
  - `first_cleared` / `first_crossed` / `level_cleared` (for M7 and M9).
- The as-of semantics at equal timestamps are written into the module docstring and tested: the
  state at t is after the last message stamped ≤ t.
- `scripts/bench_bookquery.py` was rewritten for the event log; `markouts_example.py` uses `load()`.

**Parity, before deleting the old adapter** (old `build_tables` from commit 3183040, run from a
scratch copy, against the event log, whole capture):

| | BTC | ETH |
|---|---|---|
| events | 3,902,193 | 5,879,708 |
| event rows identical | yes | yes |
| top-of-book series identical | yes | yes |
| full-book mismatches (levels, IDs, sizes, queue order) at 10,000 random valid times | 0 | 0 |
| old adapter build | 102 s | 129 s |
| event-log load | 8 s | 12 s |

**Tests**
- Synthetic: equal-timestamp as-of, `mid_pre`, `book_after`, microprice, level cleared/crossed.
- Realdata (whole capture; 13 pass):
  - only trusted rows are loaded (the 28 BTC checksum failures stay out);
  - `book_at` matches Kraken's checksum at every 400th message (> 1,000 compared) and the existing
    `L3Book` level sizes;
  - top-of-book series vs `book_at`; BookQuery vs the event log's own `top_of_book` at 10,000 random
    valid times per symbol (two independent book implementations);
  - inside valid intervals the book is never crossed, the spread is ≥ 1 tick, and no mid is NaN;
  - checkpoint replay equals full replay; `iter_book` ends at `book_at`; the receive clock works.
- **L3 mid vs the L2 feed:** compared at every L2 timestamp where both books are valid, 2,203,836 (BTC)
  and 3,568,002 (ETH). **0 mismatches.**
  - The L2 feed stamps whole microseconds; L3 stamps nanoseconds. An L2 update at µs U therefore
    already includes L3 events stamped inside U, and the comparison is at U + 999 ns.
  - Compared at U itself, 0.77% (BTC) and 1.87% (ETH) of states differ. 99.7% / 99.99% of those fall
    at times with no L3 message at exactly U, and all of them match at the end of the microsecond.

**Benchmark** (whole capture, `checkpoint_every=2000`, one process loading BTC then ETH):

| | BTC | ETH |
|---|---|---|
| events / messages | 3.90 M / 2.73 M | 5.88 M / 4.34 M |
| load (Parquet + replay + checkpoints) | 7.1 s | 10.7 s |
| peak RSS after load (cumulative) | 3.1 GB | 4.6 GB |
| `mid_at`, `best_at`, `mid_pre`, `microprice_at` (vectorized, per query) | 0.04–0.42 µs | 0.04–0.51 µs |
| `mid_after`, 11 horizons (per query) | 0.56 µs | 0.64 µs |
| `mid_at` scalar call | 9.5 µs | 9.5 µs |
| `book_at` / `queue_ahead` | 0.81 ms | 0.82 ms |
| `iter_book`, 10 minutes | 0.15 s | 0.21 s |

**Open items**
- Memory. Checkpoints are not the cost: with no checkpoints the BTC peak is still 3.1 GB, against
  3.2 GB at 2,000. The costs are:
  - reading the valid rows: 1.2 GB RSS;
  - the build's per-event Python lists (the review's `adapter.py` tuple construction, now in
    `BookQuery._build`) and the per-event `order_id` list: 1.7 GB more, most of it still held after
    the load.

  Both symbols fit in one process on the 24 GB machine, so this is left as is. The fix, if needed:
  replay from the numpy columns in chunks.

## M5: queue engine completion; one book under the simulator

**What changed**
- **Settlement default (§4.8, D10, D35).** `execution.settle`, `metrics.analyze` and every runner
  entry point now default to `stop`, the conservative bound. The headline D10 rule is the new cross
  rule `cross_fills`: an order arriving at or through our resting price fills us up to its own
  quantity, under every policy. After that item nothing more is observed. Reports show `stop` next
  to it.
- **Scenario tests** (`tests/execsim/test_execsim_scenarios_m5.py`, 4 tests):
  - a depth re-entry that lands next to our level and at our price, with its old timestamp: none of
    it is ahead of us, nothing is a fill, and the tracker still matches the book;
  - a print at our price with no visible resting level: not a queue-aware fill (D33), but a naive one;
  - alone at the level, then a crossing arrival, under `cross_fills` (filled up to the arrival's size)
    and `stop` (unfilled, stopped);
  - a print explained by a visible reduction is attributed.
- **One book (D34, option b).** execsim keeps `SimL3Book`, on the shared validity table (M2) and the
  shared matcher (D29). `test_execsim_bookquery_parity.py` (realdata) replays hours 03–04 through
  `HistoricalReplayEngine` with join-best and quote-deeper orders. At every order arrival and every
  fill candidate, it asserts that the best bid, the best ask, and the full queue at our level
  (order IDs and sizes, in priority order) equal BookQuery's.
- **Real-order tracker for M6.** `QueueTracker.for_real_order(bq, order_id, side, price, t)` stands
  where a real resting order stands, from `BookQuery.queue_at`.
- Three tests encoded the old `ignore` default (crossing, metrics, trades). They now assert the
  `stop` default, or pass `cross_rule="ignore"` where the behavior under test is `ignore`'s, and
  they add `cross_fills` cases. No assertion was dropped.

**Tests**
- Fast suite passes.
- Realdata parity: **passes for both symbols**. The first version placed a pair of orders every 0.5 s
  with a 60 s horizon and took 5.5 h. It now places one per side every 2 s with a 10 s horizon. It
  still checks every arrival and every fill, with at least 5,000 arrivals and 500 fills per symbol.

**Open items**
- Option (a), driving the engine from `events.parquet`, is not done (D34).

## M6: shadow-order validation (quality gate)

**What changed**
- `toxicflow/shadow.py` (`ShadowRunner`) selects real orders:
  - adds in trusted items that the event log labels `new` (fresh ID and timestamp; not a depth
    re-entry, a re-add or a refill), that joined the touch, and that were not filled inside their
    own message;
  - this excludes snapshot orders, which are never adds.

  Each is tracked from where it stands, using `QueueTracker` with the orders ahead of it in priority
  order (the M5 entry point's logic) at zero latency. Tracking ends at fill, delete, amend or
  re-queue, when the level leaves the depth, or at the end of the valid interval.
- `scripts/shadow_validation.py` (stage `shadow`) writes `data/derived/shadow/`:
  `shadow_results.parquet` (one row per order), `shadow_report.json` / `.md` (agreement per symbol and
  outcome bucket, `qty_ahead` divergences, L2-estimator errors, every disagreement with a one-line
  diagnosis) and provenance.
- **L2-only estimators:** they see only the level's total size and the prints at its price. Cancels
  are taken from the front, the back, or pro rata.
- `parquet_io.content_hash` now hashes pandas' `large_string` columns with nulls and all-null
  columns. Before this, every stage writing such a column failed after its work was done.
  Regression test: `tests/test_parquet_io.py`.

**Results (12 h, both symbols; 7 min)**

2,331,676 new adds of 6,189,539; 231,483 shadow orders joined the touch.

| symbol | bucket | orders | with fills | first-fill-time agreement | fill-qty agreement | false fills |
|---|---|---|---|---|---|---|
| BTC/USD | filled | 11,263 | 11,263 | 100.00% | 100.00% | 0 |
| BTC/USD | partial | 2,903 | 2,903 | 100.00% | 100.00% | 0 |
| BTC/USD | canceled | 78,321 | – | – | – | 0 |
| BTC/USD | resting | 2,710 | – | – | – | 0 |
| ETH/USD | filled | 3,831 | 3,831 | 100.00% | 100.00% | 0 |
| ETH/USD | partial | 2,771 | 2,771 | 100.00% | 100.00% | 0 |
| ETH/USD | canceled | 128,975 | – | – | – | 0 |
| ETH/USD | resting | 709 | – | – | – | 0 |

- `qty_ahead`: 1,002,387 (BTC) and 621,673 (ETH) checks, after every item touching the order's
  level, with **0 divergences**.
- **Gate: PASS.** 100% first-fill-time agreement on 20,768 filled orders, zero divergences, zero
  disagreements.

L2-only estimators (orders watched to an outcome):

| symbol | cancels from | P(fill) estimated | P(fill) true | error | false fills | missed fills |
|---|---|---|---|---|---|---|
| BTC/USD | front | 19.60% | 15.32% | +4.29 pp | 5.07% | 0.03% |
| BTC/USD | back | 7.34% | 15.32% | −7.98 pp | 0.27% | 53.59% |
| BTC/USD | pro rata | 15.68% | 15.32% | +0.37 pp | 1.22% | 4.33% |
| ETH/USD | front | 6.17% | 4.87% | +1.30 pp | 1.37% | 0.00% |
| ETH/USD | back | 2.42% | 4.87% | −2.45 pp | 0.06% | 51.47% |
| ETH/USD | pro rata | 4.99% | 4.87% | +0.12 pp | 0.37% | 4.63% |

Pro rata is the best L2 assumption on fill probability. "Cancels from the back" misses about half
the fills. When an L2 estimator does fill, its median time-to-fill error is 0 ms: the same print
fills it.

**How to read the 100%.** The truth is the event log's fill labels, which come from the same matcher
(D29) the tracker's candidates go through. So the gate validates the book reconstruction, the
tracker's queue position and the settlement of candidates, independently of the replay path. It
does not validate the matcher's µs + 1 window, which M3 checks against trade volume.

**Tests:** `tests/test_shadow.py` (5): selection, fills, cancels, `qty_ahead` against the book, and
L2 estimators on synthetic tapes.

**Open items:** none for the gate.
