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
  with a 60 s horizon and took 5.5 h. It now places one per side every 2 s with a 10 s horizon and
  takes 11 min (2 passed, measured while the M7 simulator ran alongside). It still checks every
  arrival and every fill, with at least 5,000 arrivals and 500 fills per symbol.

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

## M7: simulator to spec

**What changed**
- `PlacementSchedule.poisson` (D8): a seeded Poisson stream per side per symbol, with mean gap 2 s and
  seed 20261018. Each stream draws from its own generator, so adding a symbol or a side does not move
  another stream's times. `regular` remains for tests.
- `toxicflow/simulate.py` makes one replay per latency (D7: 0, 50, 100, 250 ms). Every placement joins
  our side's best price after the latency (D9: fixed size, 60 s timeout). Each latency runs both modes
  on the identical orders:
  - **queue_aware**: the headline settles with policy `balanced`, trade evidence, and `cross_fills`
    (D10, D35, D38). The `stop` bound is settled alongside: `stop_*` columns, and slices with
    `rule="stop"`.
  - **naive** (D11): the first print on our book side, at or through our price, in [arrival, end)
    fills the whole order. It uses the same window as the queue-aware order.

  Trade evidence comes from the one matcher (D29), run inline in stream order on every plausible
  execution. These are the same labels as `events.parquet`.
- `scripts/simulate.py` (stage `sim`) writes `data/sim/<run_id>/`. The run ID is
  `poisson_20261018_2000ms`.
  - `orders.parquet`: one row per order per mode per latency, with decision and arrival times, side,
    price, size, queue ahead at arrival (qty and orders), outcome (`filled`, `partial`, `timeout`,
    `rejected`, `censored`), first-fill and full-fill times, and the `stop` columns.
  - `fill_slices.parquet`: time, qty, price, mechanism, evidence, aggressive trade IDs and size,
    `cleared_level`, spread at the fill in ticks (from BookQuery), and the settlement rule.
  - `summary.json` and `provenance.json`.

  The latencies run in parallel processes.
- **Invariants on every order of every run** (not sampled; `InvariantError` stops the run):
  - queue ahead never increases and never goes negative (checked after every item, for every live
    order);
  - a fill happens only on a trade at or through our price, or a crossing at our price under
    `cross_fills`;
  - fill qty ≤ the trade volume that reached us, and settled qty is backed by trades;
  - fill time ≥ arrival time;
  - no fill outside a valid interval;
  - the reach on every slice is the attributed reduction.
- **Distribution checks** are written to the summary and asserted by the stage:
  - fill probability by quintile of queue ahead at arrival must not rise significantly;
  - naive fill rate ≥ queue-aware fill rate;
  - determinism: the summary holds the content hash of both tables.
- BookQuery gets `quote_pre(msg_pos)`, the quote just before a message (D5), and `quote_before(ts)`,
  everything stamped strictly before `ts`, used for fills without an L3 message. Also `Books.from_tables`.
  Test: `tests/test_bookquery.py`.

**Results (12 h, both symbols, all latencies; 13,352 s wall)**

The four latency runs ran in parallel. For the first 2 h they shared the machine with a failing older
run, so 3 h 43 min overstates the stage's own time. The clean rerun (final section) gives the
uncontended figure.

| run | placements | queue-aware filled orders (full + partial) | queue-aware fill slices | queue-aware fill rate | naive fill rate | censoring (queue-aware) | rejection rate | headline vs `stop` differ |
|---|---|---|---|---|---|---|---|---|
| BTC/USD 0 ms | 43,036 | 24,549 + 770 | 62,896 | 58.8% | 85.5% | 14.3% | 0 | 53.0% |
| BTC/USD 50 ms | 43,036 | 24,417 + 759 | 62,458 | 58.7% | 85.3% | 14.4% | 0.31% | 53.0% |
| **BTC/USD 100 ms** | 43,036 | **24,294 + 754** | 62,064 | 58.5% | 85.2% | 14.4% | 0.58% | 53.1% |
| BTC/USD 250 ms | 43,036 | 23,929 + 739 | 61,005 | 58.1% | 84.8% | 14.6% | 1.39% | 53.1% |
| ETH/USD 0 ms | 43,282 | 31,005 + 1,032 | 38,169 | 74.0% | 75.5% | 3.5% | 0 | 85.9% |
| ETH/USD 50 ms | 43,282 | 30,741 + 1,013 | 37,816 | 73.8% | 75.4% | 3.5% | 0.64% | 85.9% |
| **ETH/USD 100 ms** | 43,282 | **30,455 + 997** | 37,435 | 73.7% | 75.2% | 3.6% | 1.34% | 85.9% |
| ETH/USD 250 ms | 43,282 | 29,716 + 968 | 36,501 | 73.1% | 74.8% | 3.7% | 3.08% | 85.8% |

- **Done-when met.** The 100 ms queue-aware run has 25,048 (BTC) and 31,452 (ETH) filled orders,
  against the ≥ 10,000 required. Every invariant held on every order.
  - At 100 ms: 375,113,532 queue-ahead checks, 85,454 orders, 227,275 slices checked.
  - 114 of 86,432 requests were not placed because the book was unsynced at the decision time.
- **Rejections** (post-only crossing at arrival) are 0 at 0 ms and grow with latency.
- **Distribution checks pass for every run.** Fill rate by quintile of queue ahead at arrival, at
  100 ms:
  - BTC: 80.6% → 66.2% → 56.8% → 47.4% → 41.9%;
  - ETH: 86.0% → 77.0% → 73.7% → 71.5% → 60.1%.

  Naive ≥ queue-aware everywhere. Two independent runs of the stage produced byte-identical tables:
  content hashes `orders 7f14d05a…` and `fill_slices f196daa4…`.
- **How queue-aware volume fills at 100 ms** (shares of qty):

  | | BTC/USD | ETH/USD |
  |---|---|---|
  | `level` (prints at our price, queue ahead gone) | 32.9% | 9.7% |
  | `intercept` (a reduction at the touch at a worse price) | 23.2% | 7.2% |
  | `cross_arrival` (an opposite-side order arriving through our price) | 43.9% | 83.1% |

  Under `stop`, which ends at the first crossing, the shares are 58.7% `level` and 41.3% `intercept`
  for BTC; 57.2% and 42.8% for ETH.
- **The crossing rule matters.** `cross_fills` and `stop` settle 53% (BTC) and 86% (ETH) of
  filled orders differently. On ETH most queue-aware volume comes from crossing arrivals, so the D10
  rule is a first-order modeling choice. The report shows `stop` in the robustness panel.

**Tests:** `tests/execsim/test_simulate.py` (6):
- queue-aware and naive on the same orders: queue ahead at arrival, outcomes, first-fill times (naive
  fills on the first print, queue-aware only after the queue ahead is gone), slice evidence, mechanism
  and rule;
- post-only rejection at arrival after the latency;
- same inputs give the same tables;
- the Poisson schedule is seeded and independent per stream;
- the distribution checks flag a rise and a naive shortfall;
- naive fill side, price and window bounds (ported from the deleted `markout_curve` naive tests).

**Open items:** none.

## M8: markouts

**What changed**
- `toxicflow/markouts.py` is the one markout module. `add_markouts` adds columns to any fill table
  (simulated fills, real maker fills, cancels, placebo times) using BookQuery only. Columns, at every
  D15 horizon, in bps and ticks:
  - `mid0` (D5): the mid just before the fill's message (`quote_pre`). A fill without an L3 message
    (naive) uses everything stamped strictly before the print (`quote_before`).
  - `half_spread`, `spread_captured`, `adverse(h)` (D6), `net(h)` (D12, fee 0), `toxic(h)` (D13).
  - Variants:
    - the microprice reference (`micro0`, `adverse_micro`);
    - `mid_with_order` (our price merged into the pre-fill book as the touch: the old definition);
    - drift adjustment: the fill markout minus the placebo mean at the same horizon, per symbol and
      side.
  - `pre_vol_bps`: realized volatility from mids strictly before the fill, for the conditional
    terciles.
- **Placebo:** adverse(h) measured from the simulator's placement decision times, which come from the
  same Poisson schedule. Same sides and horizons, no fill. Saved as `placebo.parquet`.
- **Validity:** a horizon is NA when [t, t + h] leaves the fill's valid interval or runs past the
  data. BookQuery never bridges a gap. `drops.csv` counts drops per population, symbol and horizon.
- `toxicflow/bootstrap.py` (D14) is the 5-minute block bootstrap, B = 1000, seed 7. The M8 checks use
  it, so it arrives here rather than in M10. It supports weighted means, shares, differences with
  joint block resampling, and arbitrary statistics. Every estimate carries `n`, `blocks` and `thin`
  (< 200 or < 20 blocks).
- `scripts/markouts.py` (stage `markouts`) runs on the simulated fill slices, the real maker fills
  and the cancels. It is committed with M9, because it imports the makers stage. It writes `data/derived/markouts/`: the four tables, `drops.csv`, `checks.json`
  and `provenance.json`. The stage fails if a check fails:
  - **sanity:** the volume-weighted mean adverse of headline queue-aware fills at 1 s is negative.
    The horizons ≤ 1 s are reported with CIs;
  - **placebo:** the CI of the placebo mean contains 0 at every horizon;
  - **shift:** moving every headline fill 1 s later must change mean adverse. The joint-bootstrap CI
    of (shifted − original) must exclude 0 at some horizon ≤ 1 s. An unchanged curve would indicate
    lookahead.
- **Probe-replay mid sampling deleted.** `execsim.markouts.sample_mids` no longer replays the
  recording with a probe strategy. It now reads mids from BookQuery (`mid_before`), with the same
  missing-mid reasons. `markout_curve.sample_quotes` is deleted with `markout_curve.py` (M10).

**Results (12 h; markouts stage 28 s)**

Checks at 100 ms latency, headline population:

| check | BTC/USD | ETH/USD |
|---|---|---|
| sanity: mean adverse at 10 ms / 100 ms / 1 s (bps) | −0.28 / −0.38 / −0.52 | −0.35 / −0.51 / −0.68 |
| placebo: largest absolute mean over all horizons (bps) | 0.010 (every CI contains 0) | 0.022 (every CI contains 0) |
| shift +1 s: change in mean adverse at 10 ms / 100 ms / 1 s (bps) | +0.28 / +0.37 / +0.47 | +0.35 / +0.50 / +0.64 |

All checks pass. Every sanity CI at or below 1 s lies wholly below 0. Shifting by 1 s removes almost
all of the adverse move (at 1 s, BTC goes from −0.52 to about −0.05 bps): the curve depends on the
actual fill time, so there is no lookahead.

Rows dropped because the horizon left valid data:

| population | symbol | fills | 100 ms | 1 s | 10 s | 60 s |
|---|---|---|---|---|---|---|
| sim fills (all latencies, modes, rules) | BTC/USD | 589,516 | 4,058 | 12,924 | 47,068 | 183,905 (31%) |
| sim fills | ETH/USD | 320,278 | 181 | 1,673 | 7,310 | 34,538 (11%) |
| maker fills | BTC/USD | 40,982 | 343 | 1,242 | 4,084 | 14,085 (34%) |
| maker fills | ETH/USD | 13,187 | 17 | 116 | 429 | 1,990 (15%) |
| cancels at the touch | BTC/USD | 60,817 | 234 | 1,045 | 5,195 | 19,608 (32%) |
| cancels at the touch | ETH/USD | 87,164 | 35 | 307 | 1,832 | 10,179 (12%) |

No fill lacks `mid0`. The 60 s drops on BTC follow from the strict D4 resync rule: the median L3
interval is 73 s (D28 OPEN). The report states this as a caveat.

**The pre-fill reference and fill mechanism.** For `intercept` and `cross_arrival` fills, the book
just before the fill message no longer has our level. `mid0` then sits beyond our price, so
`spread_captured` is negative and `adverse` correspondingly smaller. Net PnL does not depend on `mid0`.
This covers 67% of BTC and 90% of ETH queue-aware volume. The report states it, and shows
`mid_with_order` in the robustness panel.

**Tests**
- `tests/test_markouts.py` (6):
  - the sign of adverse for bid and ask fills on a rising mid;
  - `mid0` is the state before the fill's message (§4.5 regression);
  - a horizon past the interval is dropped and counted;
  - the `mid_with_order` and microprice variants;
  - placebo and drift adjustment;
  - pre-fill volatility uses only earlier mids.
- `tests/test_bootstrap.py` (4):
  - autocorrelated data gets a wider interval than an i.i.d. bootstrap (§4.6 regression);
  - weighted mean, share and determinism;
  - a difference resamples the same blocks for both populations;
  - arbitrary statistics and thin flags.

**Open items:** none beyond D28.

## M9: real maker fill population

**What changed**
- `toxicflow/makers.py` builds the three populations from the event log's valid rows (its docstring
  documents every column):
  - `maker_orders`: one row per order lifetime. A lifetime runs from an ID's first valid row to its
    delete or the end of its valid interval. A re-added ID starts a new lifetime.
    - Columns: entry time and price, `joined_best`, queue position and qty ahead at entry, original
      size, amend count, outcome (`filled`, `partial_canceled`, `canceled`, `resting`), lifetime.
    - Flags: `present_at_start`, `entered_as_refill` (D30), `add_old_ts`.
  - `maker_fills`: one row per fill-labeled reduction (D29/D31).
    - Columns: order age, qty ahead at entry, `completed`, `ambiguous` (matched only at +1 µs).
    - Aggressive-event fields: `event_id`, `event_qty`, `event_levels`, `event_rank` (1 = first maker
      hit), `event_makers`, `event_cleared_best`.
    - An event is a run of prints sharing the exchange microsecond and the taker side. Kraken prints
      one trade per maker hit.
  - `cancels`: cancel-labeled deletes of orders at the touch, with the same context columns.
- `scripts/build_makers.py` (stage `makers`) writes `data/derived/makers/`:
  - the three tables;
  - `summary.json` with counts, outcome and flag shares, and the reconciliation;
  - `provenance.json`.

  The tables sit in a stage directory, not directly under `data/derived/`, so each stage has one
  provenance file. The stage fails if maker fill volume is more than 0.5% away from trade volume
  minus hidden-liquidity volume.
- The markouts stage (M8) runs on `maker_fills` and `cancels`.

**Results (12 h; 37 s)**

| | BTC/USD | ETH/USD |
|---|---|---|
| order lifetimes | 1,476,233 | 2,240,991 |
| filled / partial then canceled / canceled / resting | 24,524 / 4,447 / 1,309,799 / 137,463 | 7,330 / 3,889 / 2,117,052 / 112,720 |
| maker fills (fill-labeled reductions) | 40,982 | 13,187 |
| cancels at the touch | 60,817 | 87,164 |
| orders that joined the best | 8.2% | 7.3% |
| orders flagged `present_at_start` / `entered_as_refill` / `add_old_ts` | 4.7% / 2.0% / 0.00007% | 0.75% / 0.76% / 0 |
| fills: `joined_best` / `present_at_start` / `ambiguous` / `completed` | 62.9% / 13.0% / 0.95% / 59.8% | 64.9% / 3.2% / 0.74% / 55.6% |
| fills assigned to an aggressive event | 100% | 100% |
| events that cleared the best level | 26.3% | 43.3% |
| trade qty | 245.846 | 4,813.752 |
| hidden-liquidity qty | 0.468 | 15.953 |
| maker fill qty | 245.378 | 4,797.798 |
| reconciliation relative difference | 1e-16 | 0 |

**Reconciliation passes exactly.** The fill labels and the hidden-liquidity labels come from the same
matcher (D29), so they partition trade volume by construction. The check guards against double
counting and against lost rows between the event log and this stage.

**Tests:** `tests/test_makers.py` (2), on a synthetic event log:
- lifetimes and outcomes: filled snapshot orders, a partial fill then cancel, a cancel without
  fills, a resting order, `joined_best` and qty ahead at entry;
- fills (`completed`, order age), one aggressive event with two makers (rank, levels), cancels at the
  touch (including an order that became the touch once the level above emptied), and the
  reconciliation.

**Open items:** none.

## M10: the markout study and report

**What changed**
- `toxicflow/study.py` computes every table from the saved Parquet and JSON outputs only: no replay
  and no raw data.
  - **Populations (D39):**
    - queue-aware at 100 ms (`cross_fills`), with the `stop` rule and every latency as variants;
    - naive;
    - real maker fills, and the subset that joined the back of the best level as new orders;
    - cancels at the touch.
  - **Tables:**
    - markout curves (adverse, net, microprice, drift-adjusted, `mid_with_order`), with volume,
      per-fill and per-event weighting for makers;
    - the headline table;
    - the PnL split at 100 ms, 1 s, 10 s and 60 s;
    - distribution shares;
    - concentration and the Lorenz curve;
    - nine simulated and four maker conditional splits;
    - fill rates and population differences, using joint block resampling;
    - sim vs real (fill probability, time to fill);
    - drops, shadow summary, L2 estimators, coverage, placebo, sim runs.
  - Every estimate carries `n`, `blocks` and `thin`. Rerunning `study.compute` gives identical tables:
    the same `tables_sha256` across runs, and a unit test.
- `toxicflow/figures.py` draws the 12 figures from those tables. Every caption states the population,
  weighting, reference price, latency and N. Thin buckets are dashed and named in the caption.
- `scripts/make_markout_report.py` (stage `report`) runs the whole pipeline:
  validity → event log → shadow → sim (all latencies) → makers → markouts → study → report.
  - Each stage is skipped when its provenance matches, unless `--force`.
  - It writes `data/reports/<run_id>/`: `report.md`, `figures/`, `tables/*.csv` (every plotted
    number) and `provenance.json`, which includes `tables_sha256`.
  - The BookQuery cache is the event log itself (D36), so there is no separate cache stage.
- **`report.md` sections:**
  - headline numbers with CIs and break-even;
  - sim runs, data coverage and drops;
  - shadow results;
  - the 12 figures with captions;
  - methods (D1–D16 as implemented, latency, placement, settlement, bootstrap, N);
  - thin buckets and the M8 checks;
  - caveats: one regime; 60 s drops (D28); the mechanism mix and `mid0`; `cross_fills` vs `stop`;
    hidden liquidity; real makers' cancel selection; naive fills have no queue;
  - OPEN decisions, parsed from `DECISIONS.md`.
- `Makefile`: targets `report`, `report-force`, `test` and `test-realdata`. README section "The markout
  report (`make report`)".
- **Deleted, now replaced:**
  - `scripts/markout_report.py`: the raw-replay recomputation, `_wmean_se`, and the old report
    tables;
  - `toxicflow/execsim/markout_curve.py` and `markout_plots.py`;
  - `tests/execsim/test_markout_curve.py`. Its tests moved:
    - the naive-fill tests → `test_simulate.py::test_naive_fill_side_price_and_window_bounds`;
    - break-even and concentration → `test_study.py`;
    - `mid_with_order` → `test_markouts.py`.

  No `markout_curve` helper was still used, so none is kept.
- DECISIONS D39 (study populations and summaries).

**Results (12 h; study and figures 6 s once upstream stages exist)**

Headline (volume-weighted, bps of `mid0`, 95% block-bootstrap CIs; simulated fills at 100 ms):

| symbol | population | fills | half-spread | adverse 100 ms | adverse 1 s | adverse 10 s | net 1 s | break-even | toxic 1 s |
|---|---|---|---|---|---|---|---|---|---|
| BTC/USD | queue-aware (sim) | 62,064 | 0.14 | −0.38 [−0.40, −0.35] | −0.52 [−0.55, −0.48] | −0.74 [−0.81, −0.68] | −0.61 [−0.64, −0.57] | 10 ms | 56% |
| BTC/USD | naive (sim) | 36,461 | 0.01 | −0.17 [−0.19, −0.16] | −0.22 [−0.24, −0.19] | −0.28 [−0.31, −0.24] | −0.20 [−0.23, −0.18] | 10 ms | 31% |
| BTC/USD | real maker fills | 40,982 | 0.18 | −0.28 [−0.36, −0.22] | −0.58 [−0.75, −0.43] | −0.91 [−1.29, −0.58] | −0.40 [−0.55, −0.25] | 50 ms | 43% |
| ETH/USD | queue-aware (sim) | 37,435 | 0.38 | −0.51 [−0.53, −0.48] | −0.68 [−0.72, −0.65] | −0.83 [−0.89, −0.77] | −0.92 [−0.96, −0.88] | 10 ms | 45% |
| ETH/USD | naive (sim) | 32,125 | 0.03 | −0.48 [−0.52, −0.45] | −0.60 [−0.65, −0.55] | −0.69 [−0.78, −0.61] | −0.85 [−0.91, −0.79] | 10 ms | 49% |
| ETH/USD | real maker fills | 13,187 | 0.75 | −0.37 [−0.75, −0.04] | −0.80 [−1.51, −0.19] | −1.18 [−1.87, −0.49] | −0.04 [−0.82, 0.68] | 500 ms | 41% |

**Main results**
- **Queue-aware vs naive (the OKR result).** The naive model understates adverse selection. Queue-aware
  minus naive mean adverse, with joint block-bootstrap CIs:

  | | 100 ms | 1 s | 10 s |
  |---|---|---|---|
  | BTC | −0.21 [−0.23, −0.19] | −0.30 [−0.33, −0.28] | −0.47 [−0.52, −0.43] |
  | ETH | −0.02 [−0.05, 0.01] | −0.08 [−0.12, −0.04] | −0.14 [−0.20, −0.08] |

  It also overstates the fill rate: BTC 85% vs 59%; ETH 75% vs 74%.
- **Fills vs cancels.** Mean adverse after real maker fills minus after cancels at the touch:
  - BTC: −0.60 [−0.76, −0.44] bps at 1 s;
  - ETH: −0.76 [−1.47, −0.16] bps at 1 s.

  After a cancel the mid barely moves against the cancelled order.
- **Sim vs real.** Queue-aware minus all real maker fills is within its CI of 0 at 1 s on both
  symbols. Real orders that joined the back of the best level fill far less often within 60 s:
  - BTC: 13% vs 59% simulated;
  - ETH: 4% vs 74% simulated.

  When they do fill, they fill sooner (median 3.4 s vs 11.6 s on BTC). Real makers cancel; the
  simulated order cannot.
- **Concentration (cost at 1 s).**
  - Queue-aware: 7% (BTC) and 15% (ETH) of fills carry half the cost.
  - Real maker fills: 0.3% and 0.4% of fills carry half the cost. Volume weighting gives a few large
    fills most of it.
- **Latency.** Moving from 0 to 250 ms changes mean adverse by less than 0.01 bps at every horizon,
  and the fill rate by under 1 pp. A simulated order waits seconds for its fill (median 7–12 s),
  so arrival latency barely matters at this placement rule.
- **Robustness.**
  - The microprice reference shifts the queue-aware curve up by 0.11–0.12 (BTC) and 0.23–0.27 (ETH)
    bps.
  - Drift adjustment changes it by at most 0.02 bps.
  - `mid_with_order` shifts it down by 0.11 (BTC) and 0.30 (ETH) bps.
  - `stop` minus `cross_fills` ranges from −0.08 to +0.15 bps (100 ms to 10 s).
  - The real-maker curve depends on weighting. Adverse at 10 s, volume / per fill / per event:
    - BTC: −0.91 / −0.63 / −0.34 bps;
    - ETH: −1.18 / −0.75 / −0.69 bps.
- **No thin buckets.** Every population, split and curve point has ≥ 200 fills and ≥ 20 blocks.

**Tests:** `tests/test_study.py` (5):
- the headline equals the volume-weighted mean of the headline population;
- break-even is the first negative-net horizon;
- `compute` is deterministic, and every population, variant and weighting is present;
- concentration and conditional tables, including sim-vs-real selection;
- all 12 figures draw, with N and weighting in every caption.

**Open items**
- D28: the 60 s horizon drops 31% of BTC fills.
- The real-maker comparison mixes cancel skill with selection. The report states it; separating
  them needs a model of cancel decisions (next steps).

## Final: status, headline numbers, open decisions, next steps

**Definition of done**

| item | status |
|---|---|
| `pytest` (fast) | 474 passed, 22 skipped (20 s) |
| `pytest --realdata` | 496 passed, 0 skipped (26 min 40 s, on the clean-run outputs) |
| One validity module | `toxicflow/validity.py` (M2) |
| One trade-attribution matcher | `toxicflow/execsim/trades.py::Attributor` (D29) |
| One book layer | BookQuery over the event log (M4, D36); the simulator's `SimL3Book` is checked against it at every arrival and fill (M5 parity) |
| Duplicates the review listed | deleted (M2–M4, M8, M10) |
| Shadow gate | **PASS, blind (D40)**: 99.995% same-µs first-fill agreement on 20,766 filled real orders (1 disagreement), 1 false fill, 0 `qty_ahead` divergences; the wrong-tracker control is caught. The M6 figure (100%) was circular; see the shadow audit follow-up. |
| 100 ms queue-aware fills | 25,048 (BTC) and 31,452 (ETH) filled orders, invariants asserted on every order (M7) |
| `make report` from clean `data/derived`, `data/sim`, `data/reports` | **PASS.** From empty directories: 9,711 s wall (2 h 42 min); `/usr/bin/time` max RSS 14.4 GiB. Stages: validity 381 s, event log 433 s, shadow 397 s, sim 8,431 s (all four latencies in parallel), makers 32 s, markouts 28 s, report 6 s. Outputs are byte-identical to the earlier run: sim `orders` `7f14d05a…` and `fill_slices` `f196daa4…`, the markouts and makers files, and the report `tables_sha256` `bb5f9f0e…`. `figures.py` was edited while that run was going, so the provenance guard marked the report stale, and the next `make report` rebuilt only the report (6 s) |
| Provenance in every output directory | validity, eventlog, shadow, sim, makers, markouts, report |

Checking the end-to-end runs found two pipeline problems, both fixed with regression tests:
- A stage whose code changed while it ran recorded the new code's key, so its old output looked current; the first `report.md` lacked the mechanism caveats (`add4e04`; D37 addendum).
- The `sim_runs` table followed `summary.json` key order, so the report's `tables_sha256` depended on how that file was written (`ebb4422`).

Regression tests for the review's correctness findings:

| finding | test |
|---|---|
| §4.1 trade-matching anchor | `tests/test_eventlog.py::test_old_order_timestamp_still_matches_its_trade` |
| §4.2 re-entry rule (evidence-based) | `tests/test_eventlog.py::test_structural_reentry_and_old_timestamp_adds`; `tests/execsim/test_execsim_scenarios_m5.py` (re-entry next to our level) |
| §4.3 snapshot-required validity | `tests/test_validity.py::test_gap_followed_by_updates_without_a_snapshot_stays_invalid`, `test_updates_before_the_first_snapshot_are_not_valid`, `test_exchange_time_going_backwards_breaks` |
| §4.5 headline mid at fill time | `tests/test_markouts.py::test_mid0_is_the_state_before_the_fills_message` |
| §4.6 bootstrap CIs | `tests/test_bootstrap.py::test_autocorrelated_data_gets_a_wider_interval_than_iid` |
| §4.7 latency default | `tests/execsim/test_execsim_support.py::test_config_coerces_and_defaults` (100 ms) |
| §4.8 settlement default | `tests/execsim/test_execsim_crossing.py` and `test_execsim_metrics.py` (`stop` is the default) |

**Headline numbers** (from `data/reports/poisson_20261018_2000ms/report.md`; volume-weighted, bps of the
pre-fill mid, 95% block-bootstrap CIs; simulated fills at 100 ms, queue-aware settled with `cross_fills`)

| symbol | population | fills | half-spread (bps) | adverse 100ms | adverse 1s | adverse 10s | net 100ms | net 1s | net 10s | break-even | toxic share 1s | thin |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| BTC/USD | queue-aware (sim) | 62,064 | 0.14 [0.14, 0.15] | -0.38 [-0.40, -0.35] | -0.52 [-0.55, -0.48] | -0.74 [-0.81, -0.68] | -0.46 [-0.49, -0.44] | -0.61 [-0.64, -0.57] | -0.83 [-0.90, -0.77] | no break-even (net < 0 at fill) | 56.4% [54.1%, 58.8%] |  |
| BTC/USD | naive (sim) | 36,461 | 0.01 [0.01, 0.01] | -0.17 [-0.19, -0.16] | -0.22 [-0.24, -0.19] | -0.28 [-0.31, -0.24] | -0.16 [-0.18, -0.14] | -0.20 [-0.23, -0.18] | -0.26 [-0.30, -0.23] | 10ms | 31.1% [28.8%, 33.5%] |  |
| BTC/USD | real maker fills | 40,982 | 0.18 [0.12, 0.24] | -0.28 [-0.36, -0.22] | -0.58 [-0.75, -0.43] | -0.91 [-1.29, -0.58] | -0.10 [-0.19, -0.01] | -0.40 [-0.55, -0.25] | -0.74 [-1.14, -0.40] | 50ms | 43.3% [36.5%, 50.1%] |  |
| ETH/USD | queue-aware (sim) | 37,435 | 0.38 [0.36, 0.39] | -0.51 [-0.53, -0.48] | -0.68 [-0.72, -0.65] | -0.83 [-0.89, -0.77] | -0.74 [-0.77, -0.71] | -0.92 [-0.96, -0.88] | -1.07 [-1.13, -1.01] | no break-even (net < 0 at fill) | 45.1% [43.4%, 46.7%] |  |
| ETH/USD | naive (sim) | 32,125 | 0.03 [0.03, 0.03] | -0.48 [-0.52, -0.45] | -0.60 [-0.65, -0.55] | -0.69 [-0.78, -0.61] | -0.73 [-0.78, -0.68] | -0.85 [-0.91, -0.79] | -0.95 [-1.04, -0.85] | no break-even (net < 0 at fill) | 49.4% [47.0%, 51.9%] |  |
| ETH/USD | real maker fills | 13,187 | 0.75 [0.48, 1.00] | -0.37 [-0.75, -0.04] | -0.80 [-1.51, -0.19] | -1.18 [-1.87, -0.49] | 0.38 [-0.19, 0.88] | -0.04 [-0.82, 0.68] | -0.40 [-1.16, 0.37] | 500ms | 40.5% [29.8%, 52.5%] |  |

Read with the report's caveats.
- Break-even column as corrected in the follow-up below.
- Queue-aware `mid0` is the book before the fill message. For 67% (BTC) and 90% (ETH) of queue-aware
  volume, that book has already lost our level (`intercept` and `cross_arrival` fills), so
  spread captured is negative and adverse correspondingly smaller. Net does not depend on it.
- `cross_fills` and `stop` settle 53% (BTC) and 86% (ETH) of filled orders differently.
- One 12 h regime.

**OPEN decisions**
- **D28.** D4 compares every snapshot level when deciding whether a resync is continuous. A top-10
  variant was measured but not adopted. The strict rule gives BTC a median valid interval of 73 s, so
  31% of BTC simulated fills have no 60 s markout.

**Branches that look safe to archive** (listed only; nothing was deleted)
- `queue` / `origin/queue` (`546ba51`): its commits were rebased into `main`
  (`29f8393`, `3964e47`, `e6eff2a`).
- `feature/markout-curves` / `origin/feature/markout-curves` (`5689296`): identical to `main`.
- `origin/collector` (`b68d592`): initial commit only; an ancestor of `main`.
- `origin/implementation` (`8dec6ca`): float-based starter code tested on synthetic data and superseded
  by `execsim`. Its one unique item is a placeholder `label_toxic` (relevant to Task 11).

This branch (`fix/markout-pipeline`, 15 commits on `main`) was later fast-forwarded into `main` and pushed
at the user's request.

**Next steps toward Phase 3**
1. **More data first.** Restart the collector on current code under a supervisor (review item A). Add a
   second-venue BBO + trades collector (item B); it cannot be backfilled. Twelve hours is one
   regime, and the real-maker CIs are wide (ETH net at 1 s spans −0.82 to +0.68 bps).
2. **Settle D28** with more data. A tolerant continuity rule (top-N levels) would lengthen BTC valid
   intervals and recover the 60 s horizon. Measure how often it would bridge a real desync before
   adopting it.
3. **Task 11 spec** (a document, before any feature code):
   - **Feature time:** fill time minus cancel latency.
   - **Label:** this study supports a binary toxic label at 1 s (adverse < −half-spread, D13). The
     queue-aware toxic share is 45–56% and queue-aware net is already negative at the fill (no
     break-even), so the label is not rare.
     Alternatively, regress on `adverse(1 s)`.
   - **Population:** queue-aware simulated fills are the target the strategy faces. Real maker fills
     are a selected population: they carry cancel skill.
4. **Task 12 features on BookQuery**, with a leakage-perturbation test. The conditional figures point
   to features with signal:
   - spread at the fill (1 tick vs more);
   - whether the fill cleared the level;
   - aggressive trade size;
   - queue ahead;
   - the fill mechanism (crossing arrivals vs prints at our level).

   Pre-fill volatility shows little separation on 12 h.
5. **Task 13 evaluation:**
   - baseline on spread and volatility only;
   - walk-forward splits with an embargo of at least the label horizon;
   - the block bootstrap here (D14) for the CIs.
6. **Strategy implications to test once there is more data:**
   - cancel-on-signal, because fills vs cancels differ by 0.6–0.8 bps at 1 s;
   - the crossing rule's effect (`cross_fills` vs `stop`), which dominates ETH;
   - a placement rule other than join-best (latency barely matters under join-best).

## Follow-up: headline figure break-even lines, N, and the spread at fill

**What changed**
- **Break-even lines (figure 1).** The dash-dot line was at minus the quoted half-spread, so the
  caption's "net = 0" held only when spread captured equalled the quoted half-spread. It does not for
  simulated fills. Each population's line is now at `fee − mean spread captured`. The value comes from
  the PnL split, in the curve's weighting (new `breakeven` table), and the caption is corrected.
- **No break-even.** Where mean spread captured − fee ≤ 0, the population has no line and no dotted
  vertical. Its legend entry and the report say "no break-even (net < 0 at fill)". The headline table
  uses the same rule (`study.breakeven`, D39 addendum). This changes three cells:
  - BTC queue-aware: was 10 ms;
  - ETH queue-aware: was 10 ms;
  - ETH naive: was 10 ms.
- **Real maker fills in figure 1** are weighted per fill. Figure 11 keeps volume weighting, and so does
  the headline table. The PnL split has a `weighting` column: volume for every population, plus
  per-fill rows for makers.
- **One N.** Every legend and caption gives N as the fills with a markout at the shortest horizon
  (`figures.n_fills`).
- **Spread at fill (figure 13, report section "Quoted spread at fill").** Tables `spread_at_fill`
  (histogram) and `spread_at_fill_summary`: quoted spread in the pre-fill book, in ticks, plus the
  share of fills whose price was inside, at or behind the recorded best on our side.

**Results (12 h, 100 ms)**

| | BTC/USD | ETH/USD |
|---|---|---|
| queue-aware spread captured (bps, volume) | −0.09 [−0.09, −0.08] | −0.23 [−0.24, −0.22] |
| naive spread captured | +0.01 (break-even 10 ms) | −0.25 (no break-even) |
| real maker spread captured, per fill / volume | +0.08 (10 ms) / +0.18 (50 ms) | +0.17 (10 ms) / +0.75 (500 ms) |
| queue-aware fills inside the recorded best (fills / volume) | 62.7% [60.0, 65.1] / 67.1% | 82.5% [80.7, 84.2] / 90.3% |
| median quoted spread at fill (ticks): queue-aware / naive / maker | 12 / 1 / 1 | 13 / 1 / 1 |

- Queue-aware fills inside the best are exactly the `intercept` and `cross_arrival` fills, and every
  `level` fill is at the best. Only the simulated order rests at its price, so the recorded book is
  wide there (p90 68 ticks on BTC) and `mid0` sits beyond our price.
- Naive fills on ETH are inside the best 33% of the time: the book moved away between placement and
  the print.
- Real maker fills are always at the best.

**Tests:** `tests/test_study.py` (10 in all). The break-even test now also covers net ≤ 0 at fill.
Four tests are new:
- the line equals fee − the PnL split's spread captured, in the figure's weighting;
- no line, no vertical and the legend label when spread captured ≤ 0, with a positive control;
- book position (inside / at / behind) is exact;
- the spread tables sum correctly, and legend N = caption N = the spread table's fills.

The figure-count assertion moved from 12 to 13 because figure 13 is new.

## Follow-up: shadow validation audit (D40)

**Finding: the M6 test was circular.**
- **The tracker saw the order's own events.** `ShadowRunner` fed each tracker every event at its level, the
  tracked order's own included.
- **Predicted and true fills shared the matcher's labels.** Prediction and truth both took the fill quantity from
  the same `Attributor` labels.
- **Result:** once nothing was ahead, the order's own fill-labeled reduction *was* the predicted fill. The 100%
  first-fill agreement held by construction. The test checked the queue bookkeeping (`qty_ahead`), not fill
  prediction.

**What changed**
- **Blind mode (`ShadowRunner(blind=True)`).** The tracker never sees the order's own events, and predictions do
  not use the matcher. Fills come from raw prints on our maker side and from the queue ahead (rule in D40). The
  order's own events only end the observation window.
- **Negative control (`CancelsBehindAdvance`).** A deliberately wrong tracker: a reduction behind the order at its
  price is taken off the front of the queue ahead.
- **The shadow stage runs both.** The blind test and the wrong tracker run in parallel. Every real and predicted
  fill is checked against the raw trade feed with an independent parser (`json` + `Decimal`; no `TradeIndex`, no
  matcher).
  - **Gate:**
    - at least 99% same-microsecond first-fill agreement;
    - zero `qty_ahead` divergences;
    - the control must fail the same test.
  - **Shadow report:** N and exact disagreement counts per bar, exclusions, and a diagnosis for every disagreement.
  - **Figure 12** shows N and the disagreement counts above each bar, the cancelled and resting buckets, and the
    control (hatched).
- **Four-way comparison.** `scripts/shadow_audit.py` (`make shadow-audit`) runs the original and blind modes, each
  with and without the wrong tracker.

**Results (12 h, both symbols)**

Selection:
- 6,189,539 adds; 2,331,676 new orders; 231,483 tracked; 231,417 scored.
- Excluded before tracking:

  | reason | orders |
  |---|---|
  | old timestamp | 2,558,920 |
  | not at the touch | 2,100,193 |
  | re-add after delete | 1,251,707 |
  | returned from truncation | 47,236 |

- 66 tracked orders were excluded from scoring because the matcher could not label an own reduction (trade feed
  unhealthy).

| variant | first fill, same µs (disagreements) | same L3 item | fill qty | false fills | qty_ahead divergences |
|---|---|---|---|---|---|
| as built (sees its own events) | 100% (0) | 100% | 100% | 0 | 0 |
| **blind** | **99.995% (1)** | 50.32% | 99.87% | **1** | **0** of 1,623,857 checks |
| as built, wrong tracker | 89.79% (2,121) | 76.31% | 96.09% | 5,772 | 725,977 |
| blind, wrong tracker | 89.88% (2,102) | 47.13% | 95.88% | 5,773 | 725,977 |

- **Tolerance.** Trade prints are stamped to the microsecond, while L3 items carry nanoseconds. A blind tracker
  therefore cannot tell apart two items in one microsecond. All 10,317 exact-item disagreements are the prediction
  landing in an earlier item of the same microsecond as the real fill.
- **Per bar (blind):**
  - filled orders: BTC 1 disagreement of 11,263 (118 ns early, across a microsecond boundary); ETH 0 of 3,831;
  - partial: BTC 0 of 2,902 on time and 19 on quantity; ETH 0 of 2,770 on time and 7 on quantity;
  - no fill predicted before the order left: cancelled BTC 78,292 of 78,292 and ETH 128,939 of 128,940;
    still resting BTC 2,710 of 2,710 and ETH 709 of 709.
- **Quantity disagreements.** All 26 over-predict. Twenty-four are orders partly filled and then deleted: the blind
  rule gives them next-microsecond prints that followed the delete.
- **Raw trade feed:**
  - real fills: 29,417 of 29,417 line up;
  - blind predicted fills: 29,288 of 29,289 line up. One is short, and one microsecond key is claimed by two
    tracked orders beyond its prints.
  - No fill has prints only on the wrong aggressor side.
- **Negative control.** The wrong tracker is caught clearly by false fills (1 → 5,773) and by `qty_ahead`
  (0 → 725,977). Same-microsecond fill-time agreement falls only from 99.995% to 89.9%. On its own, fill-time
  agreement on filled orders is a weaker detector of this fault than false fills or `qty_ahead`.

**Limits of what the blind test shows**
- **The trade-to-item association is shared with the truth.** Truth labels and blind predictions both associate
  prints with L3 items by the same measured window (the item's microsecond, or the next one). They do not share
  code, but the raw-feed check cannot test that association.
- **What the test does establish:**
  - the tracker's queue ahead is exactly the set of orders the exchange executes first;
  - cancels behind the order never reach it;
  - every predicted fill lines up with real prints on the right side, at the right price, in sufficient quantity.
- **Selection.** Orders that joined the touch as new orders only (231,483 of 2.3 M new orders).

**First blind rule (superseded, reported for transparency).** It marked prints used even when nothing absorbed
them, and it took next-microsecond prints in the current item. Results:
- 49.48% exact-item agreement and 79.92% quantity agreement;
- 3,961 fills missed: every one had prints consumed while orders were still ahead;
- 6,187 predicted early, all by ≤ 1 µs.

The corrected allocation (D40) uses no information the first rule lacked.

**Tests:** `tests/test_shadow.py` (10, 5 new):
- default mode feeds the order its own events; blind mode does not (a recording tracker);
- blind fills from prints and the queue ahead;
- prints from before the order existed are set aside;
- a sweep's next-microsecond print goes to the right item;
- the wrong tracker gives a false fill and a `qty_ahead` divergence.

`test_report_gate_and_diagnoses` now runs blind and checks per-bar counts. It also checks that a control which is
not caught fails the gate.
