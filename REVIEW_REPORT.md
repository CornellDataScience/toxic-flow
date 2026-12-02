# Repo Review: Toxic-Flow Project, Post-Data-Collection Tasks

Review date: 2026-12-02. Reviewed: `main` @ `5689296` plus every remote branch. This is a review only. No source files were changed, no live APIs were called, and nothing was committed.

**Bottom line.** The data layer (collector, L2/L3 books, checksums), the book-query library (`toxicflow/bookquery`), and a carefully engineered queue-aware execution simulator (`toxicflow/execsim`) all exist and are well tested on synthetic data. A first markout-curve report also exists. The project still lacks the **glue** that the brief's Phase 1 is built around:

- no shared conventions/config module
- three separate validity and book-replay implementations that don't consume each other's outputs
- no Parquet event log that downstream code actually reads
- no shadow-order validation
- no Poisson placement and no latency > 0
- no microprice, placebo, or shift checks
- no block bootstrap
- nothing at all for the real-maker population (Task 9) or Phase 3

There is also one confirmed correctness bug in the event-log trade matcher (§4.1).

---

## 1. Repo map

### 1.1 Branches

| Branch | Head | State relative to `main` |
|---|---|---|
| `main` (checked out; `origin/main`) | `5689296` | Integration branch. Contains everything below except `implementation`. |
| `feature/markout-curves` | `5689296` | Identical to `main`. |
| `queue` (local + `origin/queue`) | `546ba51` | **Fully contained in `main`**: it was rebased as `29f8393`/`3964e47`/`e6eff2a`. `git diff 546ba51 e6eff2a` shows only additions that come from other branches. Safe to delete. |
| `origin/feature/book-query` | `8322cd9` | Merged. |
| `origin/event-log` | `c0be1b3` | Merged (PR #1). |
| `origin/collector` | `b68d592` | Initial commit only; stale. |
| `origin/implementation` | `8dec6ca` | **Not merged.** Float-based starter code tested only on synthetic data: `sim/fill_sim.py` (QueueAware + Naive sims), `sim/synthetic.py`, `analysis/markouts.py` (100 ms/1 s/10 s markouts and a placeholder `label_toxic`), 14 tests. `execsim` supersedes it (the `execsim` docs cite it as the starter). The only thing it has that `main` lacks is the placeholder toxic label (relevant to Task 11). Recommend archiving. |

### 1.2 Layout (`main`)

```
toxicflow/
  kraken/      collector + data layer: ws.py (BookStream, Decimal JSON), book.py (L2Book/L3Book + CRC32),
               checksum.py, recorder.py (hourly gz JSONL), rest.py/config.py (auth, .env),
               intervals.py (Task 1), eventlog.py (Task 2)
  bookquery/   point-in-time L3 queries (Task 3): book.py (integer-tick Book), query.py (BookQuery),
               adapter.py (build_tables: raw JSON -> events/trades/intervals DataFrames), units.py
  execsim/     queue-aware execution simulator (Tasks 4, 6, 7, part of 10): replay.py (engine), sim_book.py,
               queue_tracker.py, orders.py, strategies.py, schedule.py, execution.py (evidence/settlement),
               trades.py (trade attribution), metrics.py, markouts.py, markout_curve.py, markout_plots.py,
               results.py (run writer + manifest), reader.py, timeutil.py, config.py (SimConfig)
scripts/       record.py, stream_l2_book.py, stream_l3_orders.py, test_api_key.py (live);
               validate_recording.py, valid_intervals.py, build_event_log.py, phase0_audit.py,
               bench_bookquery.py, markouts_example.py, run_simulation.py, compare_strategies.py,
               markout_report.py (offline)
tests/         test_kraken.py, test_intervals.py, test_eventlog.py, test_bookquery.py, execsim/ (15 files)
docs/execsim.md, toxic-flow-queue-technical-design.html (design doc), README.md
data/          (git-ignored) raw/l3/2026-10-18/*.jsonl.gz x13, raw/public/2026-10-18/*.jsonl.gz x13 (406 MB), record.log
```

- No notebooks.
- No derived artifacts exist locally: `data/derived`, `data/sim`, and `data/reports` are all absent. None of the pipeline outputs have been generated from the 12 h capture in this checkout.
- The `5689296` commit message says "figures", but no figures are committed (they are written under the ignored `data/`).

### 1.3 Environment and how to run tests

- **Python:** `requires-python >=3.11`. The repo `.venv` is Python 3.14.3.
- **Dependencies** (`pyproject.toml`): websockets, requests, certifi, python-dotenv, sortedcontainers, numpy, pandas, matplotlib; dev extra: pytest. **pyarrow is not a dependency**, so Parquet output isn't possible as declared.
- **Run tests:** `pytest`. Config is in `pyproject.toml`: `testpaths=["tests"]`, `pythonpath=["."]`.
- **No `--live` flag.** There is no `conftest.py` and no live-API tests. Tests that need data (`tests/test_bookquery.py` "real" tests, `tests/execsim/test_execsim_replay_real.py`, `test_execsim_parity.py`) **auto-run when `data/raw/` exists** and skip otherwise. They replay the local capture, so the "offline" suite is slow when data is present.

### 1.4 Offline test results

| Environment | Result |
|---|---|
| Repo `.venv` as-is (`.venv/bin/python -m pytest`) | **Collection aborted: 2 errors.** `tests/test_bookquery.py` and `tests/execsim/test_markout_curve.py` raise `ModuleNotFoundError: No module named 'numpy'`. The repo venv was never re-synced after numpy/pandas/matplotlib were added (`24f1a19`, `4a63f1c`). Fix: `pip install -e ".[dev]"`. |
| Fresh venv with the declared deps (built in a scratch directory, Python 3.14.3) | **416 collected: 415 passed, 1 failed** (6m47s; reproduced on a second run). The real-data tests take most of the time (`test_real_book_matches_exchange_checksum_and_existing_replay` alone takes 200 s). |

**The one failure:** `tests/test_bookquery.py::test_real_every_checksum_matches` fails with `assert tables.stats["checksum_fail"] == 0`, which evaluates to `28 == 0`.

- The test globs **all** local L3 files and assumes the data has no checksum failures. That was true of the 2.5-min sample it was written against.
- The 12 h capture has 28 genuine BTC/USD mismatches. The independent `L3Book` replay (`scripts/valid_intervals.py`) also counts exactly 28 (§3.1), and the live recorder logged mismatches too.
- So this is a brittle test, not a book-logic bug. Fix it by asserting that the adapter's failure count equals `IntervalTracker`'s, or by pinning the test to a fixture file.

No other failures or errors. No tests were skipped, because local data is present.

---

## 2. Status table

| Task | Status | Where (files, functions) | Key gaps |
|---|---|---|---|
| 0 Conventions / config | **Missing** (fragments exist) | `execsim/config.py::SimConfig` (simulator-only), `execsim/timeutil.py`, `bookquery/units.py`, `kraken/ws.py::loads` (Decimal), `execsim/results.py::git_state/stable_hash/file_info` | No shared module. Constants are duplicated: 4 different horizon grids, the 5 s gap default in about 10 places, 3 side encodings. Latency defaults to 0 and is a scalar. No placement rate, bootstrap block, or toxic threshold. The fee is hard-coded to 0. Provenance is written only by `run_simulation.py`. |
| 1 `valid_intervals` | **Partial** | `kraken/intervals.py::IntervalTracker`, `scripts/valid_intervals.py`; parallel implementations in `bookquery/adapter.py::build_tables` and `execsim/replay.py::_discontinuity` | Intervals are keyed on **local `recv_ns`**. L3 only: no L2 or trade-feed intervals. An interval can resume after a gap **without a snapshot**. The three implementations follow different rules. No determinism test. Output is CSV only. |
| 2 Event log | **Partial**, with a **bug** | `kraken/eventlog.py::EventLogBuilder/EventL3Book/TradeIndex`, `scripts/build_event_log.py` | **Trade matching is anchored on the per-event timestamp, which is stale for most modifies** (§4.1). Output is CSV.gz, not Parquet, and isn't byte-deterministic. No `top_of_book` table. Label names differ from the brief. Nothing downstream reads it. No real-timestamp or multi-order-sweep tests. |
| 3 Book query layer | **Partial** (core API done) | `bookquery/query.py::BookQuery` (`book_at`, `best_at`, `mid_at`, `spread_at`, `queue_at`, `queue_ahead`, `iter_book`, `mid_after`, `is_valid`), `bookquery/book.py::Book` | Built from its own raw-JSON adapter, **not from the Task 2 event log**. No tests for: L2 vs L3 mid, never crossed, spread ≥ 1 tick, no missing mid. Never run or timed on the full 12 h. The simulator and markouts don't use it. |
| 4 Queue engine | **Partial** (near-done; behavior is strong) | `execsim/queue_tracker.py::QueueTracker`, `execsim/sim_book.py::SimL3Book`, `execsim/replay.py::_insert/_route`, `execsim/execution.py::settle`; tests in `tests/execsim/test_execsim_queue_tracker.py`, `..._crossing.py`, `..._trades.py`, `..._replay.py`, `..._metrics.py` | No scenario test for a **refill (re-entry) add next to the order's level**. "Alone at the level, then a trade **at** our price" resolves to *unknown* (not a fill) under the default `stop` cross rule. "Through" fills are clipped to the volume at the worse price (more precise than the brief). See §3.4. |
| 5 Shadow-order validation | **Missing** | Building blocks only: `QueueTracker` (accepts any `ahead` list), `EventL3Book._position` (true `queue_pos`/`qty_ahead` per event), `SimConfig.audit_invariants` (tracker vs book, I3) | No selection of real orders, no comparison, no `shadow_results`, no L2-only estimators. |
| 6 Fill simulator | **Partial** | `execsim/replay.py::HistoricalReplayEngine`, `schedule.py::PlacementSchedule.regular`, `execution.py`, `metrics.py::evaluate/analyze`, `results.py::ResultWriter` (orders/fills/quality JSONL + manifest), `scripts/run_simulation.py`; naive model in `markout_curve.py::naive_fills` | Placement is a **regular grid, not Poisson**. Latency defaults to **0**. Naive mode exists only inside `markout_report.py`, not in the orders table. No `fill_slices` Parquet. Invariants are asserted only on synthetic random streams; the real-data audit is off by default. No distribution checks. Never run on the full 12 h. |
| 7 Markouts | **Partial** | `execsim/markout_curve.py::decompose/curve_table/complete_panel`, `execsim/markouts.py::signed_markout_bps/drift_bps/sample_mids`, `metrics.py::_drift_baseline` | Default grid is 10 ms–10 s log-spaced (no 30 s/60 s; not the brief's grid). Units are bps and USD, not ticks. Drop counts are per fill, not per horizon. **No microprice. No shift test.** The placebo exists only as a drift baseline in `metrics` and isn't in the report. `mid0` is a synthetic "mid with our order" (§4.5). |
| 8 Inspector + Phase 1 report | **Missing** | `scripts/markout_report.py` covers a small slice (fill rates, queue-aware vs naive) for the given files | No fill inspector. No Phase 1 report: no coverage, no shadow agreement, no fill-rate vs queue-ahead figure. |
| 9 Real maker fills | **Missing** | Building blocks: event-log `fill`/`partial_fill` labels, `queue_pos`/`qty_ahead`/`level_rank` per event; `scripts/markouts_example.py` (markouts on every trade via `BookQuery`) | No `maker_orders`/`maker_fills`, no aggressive-event grouping, no cancel markouts, no flags table. |
| 10 Markout study | **Partial** (early) | `markout_curve.py::curve_table/breakeven/pnl_split/concentration/lorenz/worst_profile`, `markout_plots.py`, `scripts/markout_report.py` | **No block bootstrap**: uses SEs clustered by exact fill timestamp. Not drift-adjusted. No microprice. No real-maker population. No weighting variants. No conditional buckets (only a worst-10% profile). Toxic share isn't reported the way the brief defines it. No methods section. Regenerates from raw replays, not from saved tables. |
| 11 Prediction spec | **Missing** | Only `label_toxic` placeholder on `origin/implementation:analysis/markouts.py` | No written spec for feature time or label. |
| 12 Feature spec / library | **Missing** | none | |
| 13 Evaluation plan | **Missing** | none | |
| Ops: collector running? | **Not running** (per local evidence) | `data/record.log` ends `2026-10-18 10:06:56 ... record l3 final: 43202s` | No scheduler or supervisor config in the repo (no launchd, cron, systemd, or Docker). Only 12 h of data is on disk. |
| Ops: second venue | **Missing** | none | No Coinbase or Binance collector. This data can't be backfilled, so it is the most time-critical gap. |
| Ops: secrets | **OK** (minor nits) | `.gitignore` (`.env`, `.env.*`, `data/`, `*.parquet`, `*.csv`, `*.gz`, `*.pem`, `*.key`, `secrets/`) | `.env` is ignored and has never been in any branch's history. The only secret-like string in history is Kraken's **public documentation example** secret in `tests/test_kraken.py:118`. Nits: `!.env.example/` (trailing slash, so it only un-ignores a directory) and untracked `.DS_Store` files aren't ignored. Note that `.env` holds a real key locally. |

---

## 3. Per-task details

### 3.0 Task 0: Shared conventions and config (Missing)

- **No conventions module.** Every component carries its own constants:
  - **Horizons (four grids):**
    - `execsim/markouts.py:36` `DEFAULT_MARKOUT_HORIZONS_NS = (100ms, 1s, 5s, 10s, 60s)`
    - `execsim/markout_curve.py:63` `log_horizons(10ms..10s, 6/decade)`
    - `bookquery/query.py:351` default `("100ms","1s","10s")`
    - `scripts/markouts_example.py:33` `HORIZONS`
    - `scripts/phase0_audit.py:39` `HORIZONS_S = (10, 30, 60, 300)`
    - None of them is the brief's grid (10 ms … 60 s, 11 points).
  - **Gap threshold:** 5 s, repeated in `kraken/intervals.py:83,232`, `kraken/eventlog.py:235,291,335`, `bookquery/adapter.py:76`, `execsim/reader.py:33`, and five script `--gap` defaults.
  - **Side encodings:**
    - `bookquery/book.py:34`: `BID, ASK = 0, 1`
    - `execsim/models.py:12`: `Side.BUY/SELL`, `sign` = +1/−1
    - `kraken/eventlog.py:57-58`: `"bid"`/`"ask"` strings and `MAKER_SIDE`
    - The brief's convention (bid = +1, ask = −1) appears only as `Side.sign`.
  - **Markout sign:** the convention is consistent (positive = favorable, so negative = adverse), but it is written out separately in `markouts.py:13`, `markout_curve.py:5-9`, and `scripts/markouts_example.py`.
- **Missing parameters:**
  - Latency is a scalar defaulting to **0** (`SimConfig.latency_ns=0`, `run_simulation.py --latency-ms` default 0). There's no list or range for sensitivity runs.
  - No Poisson placement rate.
  - No bootstrap block length.
  - No toxic threshold.
  - The maker fee is hard-coded as `t["fee_bps"] = 0.0` (`markout_curve.py:368`).
  - Tick size is derived from `price_precision` (`timeutil.default_tick`). Kraken's actual `tick_size` isn't recorded; `timeutil.py:41` acknowledges this.
- **Timestamps:**
  - `execsim` and `bookquery` (clock `"exchange"` by default) correctly use exchange integer ns.
  - `kraken/intervals.py` (whole module, docstring line 26: "All times are local receive times") and the event log's `valid` flag and trade `l3_valid` (`eventlog.py:491-492`, keyed on `t.recv_ns`) key **analysis-relevant validity on receive time**.
  - `recv_ns` gap detection in `execsim/reader.py:106` is defensible: it detects silence, not event ordering.
- **Event ordering:** Each implementation preserves in-message order: L3Book applies bids, then asks, within an item. `bookquery` uses `seq`. `execsim` uses `StreamRecord.seq` and `event_index`. This is enforced per implementation, not by a shared rule. Note that the in-message order is "all bids, then all asks", which is the feed's own order.
- **Provenance:**
  - Only `scripts/run_simulation.py:214-229` writes a manifest: config, input sha256, git commit, and the `dirty` flag (via `execsim/results.py::git_state`).
  - `markout_report.py`, `build_event_log.py`, `valid_intervals.py`, and `bench_bookquery.py` record no config or commit.
  - `BookQuery`'s pickle cache is keyed by input hash, not commit.
- **Number parsing:** Good. `kraken/ws.py:46-48` `loads()` uses `parse_float=Decimal` and is used everywhere. `bookquery` converts to integer ticks/lots exactly (`units.decimal_to_ticks`). Floats appear only at the analytics boundary (`ticks_to_float`, `markout_curve.decompose`).

### 3.1 Task 1: `valid_intervals` (Partial)

What exists: `IntervalTracker` (`kraken/intervals.py:75-229`) opens an interval at a checksum-valid snapshot. It closes on:

- `checksum_fail`
- `gap` (>`gap_s` by recv time)
- `reconnect` (new `connection_id` in `status`)
- `file_boundary` (meta line)
- `resnapshot`
- `end_of_data`

`scripts/valid_intervals.py` prints the following and writes `data/derived/l3_valid_intervals.csv`:

- checksum pass rate
- desync periods (count, total, longest, median)
- longest gap
- reconnects
- % valid symbol-time

Tests in `tests/test_intervals.py` include an injected checksum failure (`:64`) and a gap (`:83`), as separate synthetic tests.

**Result on the full 12 h capture** (run here offline; CSV written to a scratch directory, not the repo):

| | BTC/USD | ETH/USD |
|---|---|---|
| L3 checksum pass rate | 99.9990 % (2,732,852 ok / 28 fail) | 99.9996 % (4,337,210 / 17) |
| Desync periods (total, longest) | 28 (10.5 s, 0.6 s) | 17 (7.5 s, 0.6 s) |
| Resync breaks (fresh snapshot mid-interval) | 289 | 42 |
| Valid intervals (longest, median) | 332 (43m58s, 1m07s) | 74 (59m59s, 7m13s) |
| End reasons | resnapshot 289, checksum_fail 28, file_boundary 12, reconnect 2, end 1 | resnapshot 42, checksum_fail 17, file_boundary 12, reconnect 2, end 1 |
| Valid time | **99.70 %** of 11h59m60s | **99.92 %** |

Overall:

- Span: 02:06:54 → 14:06:54 UTC.
- 13 writer sessions, 2 reconnects.
- Longest message gap 2.55 s; 0 gaps > 5 s.
- Runtime about 3 min.

The data is in good shape. The short median BTC interval (about 1 min) comes from the recorder's 289 live resyncs. When Task 5/6 need contiguous stretches of at least the 60 s timeout plus horizons, that will matter more than the 99.7 % headline.

Unmet requirements and checks:

1. **Clock.** Intervals are in `recv_ns`, not exchange time (`intervals.py:26`, `_on_book_item`). Downstream code that queries in exchange time can't use them directly. `bookquery/adapter.py` computes both clocks, but it is a separate implementation (see 5).
2. **A valid interval must start at a snapshot.** `IntervalTracker` reopens after a gap with `start_reason="resume_after_gap"` on the next checksum-valid update, without a snapshot (`intervals.py:202-206`). `execsim/replay.py:206-208` does the same (`needs_validation`). The checksum covers only the top 10 levels, while the book holds 100, so levels 11–100 can be stale after a gap. Either require a snapshot or document why this is acceptable. This is **ambiguous relative to the brief**.
3. **L2 and trade feed intervals are not computed.** `IntervalTracker._on_meta` raises for non-`l3` streams (`intervals.py:138`). `scripts/validate_recording.py` reports L2 checksum failures and gaps but builds no interval table. `execsim/trades.py::TradeIndex.segments/unhealthy` and `eventlog.py::TradeIndex.healthy` each compute trade-feed health privately, with different rules.
4. **Report items:** the L2 checksum pass rate isn't in the intervals report (only in `validate_recording.py`). Desync durations are computed per symbol.
5. **Three divergent validity implementations:**
   - `kraken/intervals.py`: recv clock; resumes after a gap; detects reconnects via `status`.
   - `bookquery/adapter.py:90-157`: both clocks; requires a snapshot after a gap; ends 1 ns before a bad message; adds `ts_backwards`; doesn't look at `status`.
   - `execsim/replay.py`: its own discontinuity logic.

   The event log uses the first, `BookQuery` the second, and the simulator the third. Nothing checks that they agree.
6. **Determinism:** not tested. The CSV output is deterministic by construction (sorted, no timestamps), but no test re-runs it.
7. **Output format:** CSV only. The brief implies a table that downstream code reads; nothing reads this CSV.

### 3.2 Task 2: Event log (Partial, with a correctness bug)

What exists:

- `EventLogBuilder` (`kraken/eventlog.py:326-495`) emits one row per L3 event, with these columns (`EVENT_COLUMNS`, line 60):
  - `event_id`, `msg_id`, `recv_ns`, `item_ts_ns`, `event_ts_ns`, `side`, `event_type`, `order_id`, `price`, `qty`
  - `prev_price`, `prev_qty`, `qty_delta`, `queue_pos`, `qty_ahead`, `level_rank`, `best_bid`, `best_ask`
  - `action`, `evidence`, `matched_qty`, `trade_ids`, `match_dt_ns`, `valid`
- It also emits a trades table with `taker_side`, `maker_side`, `matched_qty`, `event_ids`, and `l3_valid`.
- Labels: `new`, `reentry`, `refill`, `fill`, `partial_fill`, `cancel`, `amend`, `unknown`, `snapshot`.
- Tests: `tests/test_eventlog.py` (8 tests).

Unmet requirements and checks:

1. **Trade-matching anchor is wrong for real data** (`eventlog.py:412`). See §4.1. All tests pass because the synthetic feed sets each event's `timestamp` equal to the item time (`tests/test_eventlog.py:75-79`).
2. **Format:** writes `l3_events.csv.gz` / `trades.csv.gz` (`scripts/build_event_log.py:111-138`), not Parquet. pyarrow isn't a dependency. Everything is written as strings (`dec()`/`opt()`).
3. **Determinism:** `gzip.open(..., "wt")` stamps the current mtime into the gzip header (`build_event_log.py:114,135`), so two runs are **not byte-identical**. There is no content-hash test.
4. **No `top_of_book` table.** Each event row carries only `best_bid`/`best_ask` *before* the event. There's no mid, spread, or best-level sizes, and no series emitted on change.
5. **Columns vs the brief:**
   - There is no explicit in-message index (only a global `event_id` plus `msg_id`; derivable).
   - `is_refill` corresponds to `action == "reentry"` (100 ms age heuristic, `eventlog.py:389`).
   - The code's own `refill` label means something different ("qty up / re-add of a recently deleted ID"). That's a naming clash with the brief, and confusing.
   - `delete_kind` corresponds to `action`. Unknown order IDs and unchanged modifies go to `unknown`, as the brief asks.
6. **Hidden liquidity:** the summary prints "trades not fully matched" (`build_event_log.py:76-82`), but there's no per-trade flag column. `matched_qty < qty` is derivable. No threshold flag for "> a few %".
7. **Reconciliation:** row counts vs raw message and event counts aren't checked. Fill-labeled volume vs trade volume per price is only printed as an overall % matched.
8. **Unit tests:**
   - Present: clean fill, cancel, partial fill (`test_fill_partial_fill_and_cancels`), partial coverage/ambiguous (`test_trades_cover_only_part_of_a_delete`), cancel not stealing a later fill.
   - **Missing:** a multi-order sweep (several orders reduced in one message), and any test where the event `timestamp` differs from the item time.
9. **Not consumed downstream.** `BookQuery` needs `ts_<clock>`/`seq`/`event`/`price_ticks` columns (README input-tables section) and builds its own tables via `bookquery/adapter.py`, as its docstring says ("stand-in for the teammates' event log builder"). `execsim` re-parses raw JSON. The goal that "no downstream script ever touches raw JSON" is unmet.
10. **Matching logic is duplicated.** `execsim/trades.py` has a second, better-calibrated matcher: µs-exact on the item timestamp, measured on real data, FIFO within a key. It disagrees with `eventlog.py` on the anchor, the window (±1 µs vs ±100 ms), and the label names.

### 3.3 Task 3: Book query layer (Partial; core API done)

What exists (`bookquery/query.py`):

- `BookQuery.load(events, trades, valid_intervals, pair, clock="exchange", checkpoint_every=500, cache_dir, strict)`
- `book_at`, `best_at`, `mid_at`, `spread_at` (vectorized), `depth_at`, `queue_at`, `queue_ahead`, `mid_after`, `iter_book`, `trades_between`, `is_valid`
- Checkpoints every N events (`_build`, `:224-250`)
- Out-of-interval queries return `None`/`NaN`, or raise `InvalidTimeError` with `strict=True` (`:272-275`)
- `OutsideDepthWarning` beyond the visible depth

Tests (`tests/test_bookquery.py`) cover:

- as-of boundaries, seq order, gaps, `mid_after` not bridging intervals, fresh book per interval
- `test_checkpoints_equal_full_replay` (synthetic) and `test_real_checkpoints_equal_full_replay` / `test_real_every_checksum_matches` on real data

Unmet requirements and checks:

1. **Not built from the Task 2 event log.** It loads tables from `bookquery/adapter.py::build_tables`, which re-parses raw JSON. The column schemas of `eventlog.EVENT_COLUMNS` and `adapter.EVENT_COLUMNS` are incompatible (`item_ts_ns`/`event_type`/`price` strings vs `ts_exchange`/`event`/`price_ticks`).
2. **Acceptance tests missing:**
   - L3 mid vs L2-feed mid at matching timestamps
   - "never crossed"
   - "spread ≥ 1 tick"
   - "no missing mid inside valid intervals"

   `mid_at` silently returns NaN for a one-sided book, and nothing asserts this never happens inside a valid interval.
3. **Performance on 12 h:**
   - The README reports timings on a 2.5-min sample dated 2026-10-16. That sample isn't in the repo.
   - I measured one real hour (`l3_2026-10-18T04`, BTC/USD; `scripts/bench_bookquery.py`):
     - `build_tables` 4.1 s; 195,491 events; 29 valid intervals
     - `load` 0.41 s
     - `book_at` **0.26 ms/query**
     - `queue_ahead` 0.27 ms
     - `mid_at` array 0.06 µs/query
     - `iter_book` over the hour 0.37 s
     - peak RSS 367 MB
   - Extrapolating to 12 h: about 2.3 M events, roughly 50 s to build, and a few GB of RAM, since every event becomes a Python tuple before the DataFrame (`adapter.py:79,152`). Single queries should stay well under 1 s, but the full-dataset run hasn't been done or timed.
4. **Not the shared layer.** `execsim` replays raw files through `SimL3Book`, and its markouts use a probe replay (`markouts.sample_mids`, `markout_curve.sample_quotes`), not `BookQuery`. The brief requires the simulator, markouts, and features to share one layer.
5. **API shape:** one symbol per `BookQuery` instance, so there's no `book_at(symbol, t)`. That's fine, but a multi-symbol wrapper would be needed for ETH/USD.

### 3.4 Task 4: Queue engine and scenario tests (Partial; near-done)

The behavior was verified by reading `queue_tracker.py`, `replay.py`, and `execution.py`, and by running the tests (§1.4).

| Requirement | Status | Evidence |
|---|---|---|
| Joins at back at decision + latency | Yes | `replay.py:294` schedules INSERT at `req.ts_ns + latency_ns`; `_insert` passes `book.level_orders(...)` as `ahead` (`:317-324`) |
| Ahead decreases only on reductions ahead | Yes | `QueueTracker._advance` (`queue_tracker.py:145-172`) |
| Cancels behind don't move it | Yes | `_reach` row 4 returns None and counts `behind_reduction` (`:189-195`) |
| Trade > ahead fills exactly the remainder | Yes (via L3) | Once `ahead_ids` is empty, reductions of orders behind it at the touch become `LEVEL` candidates with their exact volume; `settle` clips to the remaining qty (`execution.py:192`) |
| Trade through price fills | Yes, but clipped (deviation) | `INTERCEPT` candidates: reductions at a worse-priced touch (`:196-199`). The fill is `min(volume at the worse price, qty)`, not automatically "full". That's arguably more correct, but it differs from the brief's wording. |
| Alone at level | Partial | All real orders ahead cancel, so it's at the front; later reductions behind or at a worse touch fill it (tested). But a resting order arriving **at** its price (`CROSS_ARRIVAL`, rank 1) counts only under `optimistic`. Under the reporting default `cross_rule="stop"` the outcome is *unknown* (`execution.py:177-186`). This is a deliberate design choice (`docs/execsim.md`, "Crossed orders"), and it differs from the brief's "must fill it first". |
| Marketable on arrival → reject | Yes | `_insert` skips with `CROSSED_AT_INSERT` (`replay.py:310-313`); tested in `test_crossed_at_insert_with_latency` |
| Refill adds not treated as new joins | Implicitly yes, **untested** | An add of an unknown ID always lands behind (row 2, `:115-118`), and a re-entry at its own level is only possible if the level left the depth, which ends the order as `OUT_OF_DEPTH` (`replay.py:250`, `on_truncation`). There's no dedicated test. |
| Invisible to market | Yes | Never inserted into `SimL3Book`. Tested: `test_tracking_never_changes_the_historical_book`, `test_replay_with_orders_keeps_the_historical_book` |

Scenario coverage (brief's list):

| Scenario | Test |
|---|---|
| cancel ahead advances | `test_execsim_queue_tracker.py::test_deletions_ahead_reach_front_without_fills`, `test_partial_reduction_ahead_advances_but_is_not_a_fill` |
| cancel behind: no change | `::test_reductions_behind_us_while_queue_ahead_are_not_candidates`, `test_placement_behind_existing_queue_and_new_orders_go_behind` |
| trade < ahead: no fill | `test_execsim_trades.py::test_trades_ahead_of_us_only_advance_the_queue` |
| trade > ahead: exact partial | `test_execsim_trades.py::test_trades_that_reach_us_fill_and_are_clipped`, `test_execsim_metrics.py::test_settle_worked_example_partial_then_full`, `test_execsim_queue_tracker.py::test_worked_example_section_6_4` |
| trade through: fill | `::test_intercept_at_a_worse_touch`, `test_sweep_through_better_level_reaches_us_in_the_same_item` |
| alone at level, then fill | `::test_delete_at_front_is_a_level_candidate_with_full_volume` (alone after cancels, then fill from behind); `test_execsim_strategies.py::test_quote_deeper_new_level_fills_only_once_it_is_the_touch`. **Not tested:** alone, then a trade *at* our price with no visible level (see above) |
| marketable on arrival: reject | `test_execsim_replay.py::test_crossed_at_insert_with_latency`, `test_execsim_strategies.py::test_improve_quote_crossed_at_insert_with_latency` |
| refill add next to level | **Missing** (no test mentions refill or re-entry under `tests/execsim/`) |

Other gaps:

- The tracker is exercised only on hypothetical orders. Task 5 needs it to follow real orders.
- `increase_policy` is now dead configuration on real data (the docstring says so).

### 3.5 Task 5: Shadow-order validation (Missing)

No code selects real orders, tracks them with `QueueTracker`, or compares predictions to outcomes.

Reusable pieces:

- `QueueTracker(side, price, ahead)` accepts any ahead list. A real order's ahead list is `level_orders` minus itself and those behind it.
- `EventL3Book._position` gives the true `queue_pos`/`qty_ahead` at every event (`eventlog.py:169-177`).
- `QueueTracker.audit` compares the tracker against the book.
- `BookQuery.queue_ahead(..., order_id=)` gives the truth at time t.

Missing pieces:

- selection filters (new, not refill, inside a valid interval, after capture start)
- outcome bucketing
- the `shadow_results` table and report
- the L2-only front, back, and pro-rata estimators

### 3.6 Task 6: Fill simulator (Partial)

What exists:

- `HistoricalReplayEngine` with three strategies (`join_best`, `improve_quote`, `quote_deeper`)
- shared `BookView`; censoring on every discontinuity
- policy settlement with conservative/balanced/optimistic brackets and `l3_only`/`trades` evidence
- `ResultWriter` writing `orders.jsonl`, `fills.jsonl`, `quality.jsonl`, `schedule.jsonl`, and `manifest.json`, byte-identical on rerun (`test_execsim_results.py::test_rerun_is_byte_identical`)
- `markout_curve.naive_fills` for the naive model

Unmet requirements and checks:

1. **Placement isn't random.** `PlacementSchedule.regular` is a fixed grid. `random_uniform` and Poisson aren't built (`docs/execsim.md`, "Differences"). There's no seed parameter.
2. **Latency defaults to 0** (`SimConfig.latency_ns=0`, `run_simulation.py`, `markout_report.py`). With 0 latency, "marketable on arrival" can't happen except in hand-built tests. There's no latency sweep.
3. **Orders whose lifetime touches an invalid interval** are kept and marked `censored`/`COVERAGE` (excluded from rates) rather than discarded. That's acceptable and counted (`metrics.py`, `request_status`), but the vocabulary differs from the brief.
4. **Two modes on one placement set:** the naive model is computed only inside `scripts/markout_report.py` (`naive_fills`). It isn't in `orders.jsonl`, and there's no `mode` column. Its definition (first trade at **or through** the price, or a crossing arrival; fills the whole order) is broader than the brief's "trade prints at the order's price".
5. **`orders` fields:** decision time, insert time, side, price, qty, queue ahead (qty and orders), per-policy status, first fill, complete, and time-to-first-fill are all present (`docs/execsim.md`). `rejected` is a skip reason, not an outcome value. There's no per-mode row.
6. **`fill_slices`:** `fills.jsonl` holds *candidates* with `accepted_qty_<policy>`, not per-mode slices. "Cleared the level" isn't recorded. The aggressive trade size is only in `markout_report`'s `fills.csv` (`event_qty`).
7. **Invariants on every order:**
   - Asserted on random synthetic streams (`test_execsim_invariants.py::test_invariants_on_random_streams`).
   - On real data, `SimConfig.audit_invariants` (tracker vs book) is off by default and only checks I3.
   - The brief's invariants aren't asserted per real order. That includes fill time ≥ arrival, fill ≤ leftover trade qty, and no fills in invalid intervals.
8. **Distribution checks:**
   - Fill probability vs queue ahead is reported in buckets (`metrics.AHEAD_ORDER_BUCKETS`) but not asserted.
   - "Naive ≥ queue-aware" isn't asserted.
   - The determinism check passes for the regular schedule.
9. **Not run on the full 12 h** in this checkout (no `data/sim`).

### 3.7 Task 7: Markouts (Partial)

What exists:

- `markout_curve.decompose`: `spread_bps` (mid0 vs fill price), `adverse_bps` (mid(t+d) vs mid0), and `net_bps` (mid(t+d) vs fill price), in bps and USD. Sign: positive = favorable, so the brief's "negative = adverse" holds.
- Validity: a probe replay returns no quote when the data gate refuses a time.
- `metrics._drift_baseline`: the mean signed mid drift at eligible request times, a placebo of sorts.
- Unit tests on sign: `test_execsim_metrics.py::test_markout_signs_and_missing_future_prices`, `test_markout_curve.py::test_decompose_known_values_and_additivity`.

Unmet requirements and checks:

1. **Horizon grid:** the default is 10 ms–10 s log-spaced (`markout_report --min-ms/--max-s`). 30 s and 60 s aren't included by default, and the grid isn't the brief's fixed list.
2. **Units:** no ticks (USD per unit instead).
3. **Drop counts per horizon:** `complete_panel` keeps only fills valid at *every* horizon and reports dropped fills per model (`:288-292`), not per horizon.
4. **Microprice variant:** absent.
5. **Placebo test:** the drift baseline exists in `metrics` (request times, same sides) but isn't used in `markout_report` or plotted. There's no assertion that it is near zero.
6. **Shift test** (+1 s): absent.
7. **Sanity check** (short-horizon mean < 0): not asserted.
8. **Reference mid:** `mid0` is `mid_with_order` (`:236-250`), the recorded book with our price merged in as the touch, rather than the recorded mid at fill time. See §4.5.
9. **Mids don't come from `BookQuery`** (Task 3 layer). They come from a second probe replay (`sample_quotes`), which applies the as-of rule strictly before (`<`). `BookQuery` uses `≤`. The two layers disagree by construction at equal timestamps.

### 3.8 Task 8: Inspector and Phase 1 report (Missing)

- No inspector exists: no per-fill plotting of depth, queue-ahead path, trades and cancels ahead, or mid/microprice.
- `scripts/markout_report.py` produces markout and concentration figures and `fill_rates.csv` for whatever files are passed. It covers neither valid-data coverage nor shadow agreement, and isn't a one-command Phase 1 report.

### 3.9 Task 9: Real maker fills (Missing)

There's no `maker_orders`/`maker_fills`, aggressive-event grouping, order-lifetime table, amend count, flags table, or cancel markouts.

Inputs exist:

- event-log labels with `queue_pos`, `qty_ahead`, and `level_rank`
- `scripts/markouts_example.py`, which computes `BookQuery.mid_after` markouts for every recorded trade as a stand-in for the maker side (market-wide, no per-maker attribution)

The event-log anchor bug (§4.1) must be fixed first, because it would mislabel most partial fills as cancels.

### 3.10 Task 10: Markout study (Partial, early)

Present:

- Markout curve with the −half-spread line and a log-interpolated break-even (`markout_curve.breakeven`).
- PnL split (spread / adverse / fee=0 / net, `pnl_split`).
- Concentration and Lorenz.
- Per-fill percentiles and `frac_losing` (the share with net < 0, which isn't the same as "moved against by more than the half-spread").
- Queue-aware vs naive comparison.
- A worst-10% feature profile.

Missing:

1. **Block bootstrap.** SEs are cluster-robust by exact fill `ts_ns` (`_wmean_se`, `:298-307`). That doesn't account for overlapping markout windows across different timestamps. The design doc's Phase 4 planned a block bootstrap; it wasn't built.
2. Drift-adjusted results in the report.
3. Microprice reference.
4. Real-maker population.
5. Per-fill vs volume-weighted vs per-event weighting. Currently only qty-weighted.
6. The three-part distribution (moved / against / against > half-spread).
7. Conditional buckets.
8. N per bucket and thin-bucket flags.
9. A methods section.
10. Regeneration from saved tables. The script recomputes from raw replays; `fills.csv` is written but not read back.
11. Figures don't all state population, weighting, reference, and N.
12. No statement that 12 h is a single regime.

### 3.11 Tasks 11–13: Phase 3 (Missing)

- Nothing in `main`.
- `origin/implementation:analysis/markouts.py::label_toxic` is a placeholder (`markout(1s) < 0`).
- `markout_curve.worst_profile` is an exploratory feature comparison, not a feature library, and has no leakage guard.
- No spec documents exist.

### 3.12 Operational items

- **Collector:** `data/record.log` shows one 12 h session that ended 2026-10-18 10:06 UTC. It recorded:
  - L3: 7,117,333 msgs, 406 snapshots, 400 resyncs, 376 live checksum failures (0.005 %), 2 reconnects
  - Public: 7,160,095 msgs, 0 L2 failures, 3 reconnects

  Nothing in the repo schedules or supervises `scripts/record.py`. Many of the 400 live resyncs predate the L3Book modify fix (`f85989e`; see `intervals.py:20-23`). Restart on current code before collecting weeks of data.
- **Second venue:** none.
- **Secrets:** see the status table. No action is needed beyond fixing the `!.env.example/` pattern and ignoring `.DS_Store`.

---

## 4. Correctness concerns

### 4.1 Event-log trade matching uses the wrong timestamp (confirmed on data)

`EventLogBuilder._classify` anchors each touch reduction at `event_ts` (the per-order `timestamp` field) and falls back to the item time only when that is missing (`kraken/eventlog.py:412`). The matching window is ±100 ms around the anchor (`:420`).

On real data the per-event timestamp is frequently **not** the time of the event. I measured this on `l3_2026-10-18T04` (first 300k lines, update events), comparing item ts with event ts:

| Event type | Equal | 0–100 ms | > 100 ms |
|---|---|---|---|
| modify | 85 | 66 | **1,008** |
| delete | 88,897 | 12,753 | **45,845** |
| add | 151,150 | 1,990 | **104,317** |

For 750 of 1,072 such modifies, the event ts equals the timestamp first seen for that order, i.e. its entry time.

`execsim/trades.py`'s docstring already records the same finding ("The per-event `timestamp` is not usable: for deletes it is often the order's original time"). That module matches on the item timestamp truncated to µs.

**Consequences:**

- Most partial fills (modify-down at the touch) and many full fills of older orders find no trade in the window. With a healthy trade feed they're labeled **`cancel`** (`no_trade`).
- This biases fill/cancel labels and the hidden-liquidity share, which feed Tasks 5 and 9.

The unit tests miss this because every synthetic event sets `timestamp` equal to the item time.

### 4.2 Re-entry (`is_refill`) heuristic is unverified

An add whose own timestamp is ≥100 ms older than its message is labeled `reentry` (`eventlog.py:389-390`). In the table above, about 40 % of adds meet that test. That's too many to be explained by depth re-entry alone. Kraken may also re-stamp amended or re-priced orders with their original time. If so, genuinely new queue joins are being dropped from "new", which would bias Task 5's selection and Task 9's entry statistics. Check this structurally against `level_rank`: a re-entry should arrive at or near the deepest visible level, right after a truncation.

### 4.3 Validity keyed on receive time and resumed without a snapshot

- `kraken/intervals.py` and the event log's `valid`/`l3_valid` flags use `recv_ns` (§3.1-1).
- After a gap, both `IntervalTracker` and `execsim` resume on the next checksum-valid update without a snapshot (§3.1-2). The checksum validates only the top 10 of 100 levels, so the deeper book may be stale.
- `execsim` keeps simulating orders deeper than level 10 (`checksum_covered=False` flags them but doesn't exclude them).

### 4.4 Three replay/validity implementations disagree by design

| Implementation | Book class | Validity rules |
|---|---|---|
| `kraken/intervals.py` + `eventlog.py` | `L3Book` | recv clock; resumes after a gap |
| `bookquery/adapter.py` | `bookquery.Book` (integer ticks) | snapshot required; ends 1 ns before a bad message |
| `execsim/replay.py` | `SimL3Book` | its own gate; as-of is strictly `<` |

The same fill can get a different validity verdict and a different mid depending on which path computes it. The brief explicitly requires one shared layer.

### 4.5 Markout reference mid is synthetic

`markout_curve.decompose` measures `spread` and `adverse` against `mid_with_order`: the bid is raised to our price for a buy, the ask lowered for a sell (`:236-250`). When the real level has emptied, this mid is the midpoint between our price and the opposite touch, not the recorded mid. As a result:

- `adverse(d)` includes a mechanical jump from the synthetic mid back to the real mid, even when the market doesn't move.
- That inflates measured adverse selection at short horizons for exactly the "alone at level" fills.

The choice is documented, but it isn't the brief's "mid at fill time". At minimum, report both.

### 4.6 Standard errors understate uncertainty

`_wmean_se` clusters by exact fill timestamp. Fills at nearby but different timestamps share overlapping markout windows and are treated as independent. The brief explicitly forbids this; replace it with a time-block bootstrap.

### 4.7 Latency 0 by default

With zero latency the post-only rejection path is never exercised on real runs, and every fill benefits from perfect reaction time. Results produced with the current defaults aren't the brief's ~100 ms scenario.

### 4.8 Settlement default inconsistency

`execution.settle`/`metrics.analyze` default to `cross_rule="ignore"`, which the module itself describes as booking a later worse-priced trade as our fill. The scripts use `stop`. A new caller that forgets the argument gets the legacy, optimistic behavior silently (`execution.py:153-154`, `docs/execsim.md`). Make `stop` the library default.

### 4.9 Minor issues

- Event-log gzip output isn't deterministic (gzip header mtime).
- The fee is hard-coded to 0.
- The repo `.venv` is out of sync with `pyproject.toml`.
- The README benchmark sample (2026-10-16) isn't in the repo.
- The regular placement grid is aligned to wall-clock multiples, which risks aliasing with periodic market activity.

---

## 5. Recommended next steps

Dependencies are noted as "needs N". Items with no dependency between them can proceed in parallel.

### Start now (time-critical, independent of the code)

- **A. Restart the collector** on current code (post-`f85989e`) under a supervisor (launchd, systemd, or a cloud VM) with log rotation and alerting. Twelve hours isn't enough data.
- **B. Start a second-venue collector** (Coinbase or Binance BBO + trades, recorded with exchange and receive timestamps). This data can't be backfilled.
- **C. Write the Task 11 spec** (feature time = fill time − cancel latency; label definition and horizon). It's a document only, and Task 12 is blocked on it.

### Phase 1

1. **Conventions module** (Task 0), e.g. `toxicflow/conventions.py`, or a config file plus a loader. It should hold:
   - side and markout signs
   - the horizon grid
   - latency list (default 100 ms)
   - order size, timeout, Poisson rate, fee, bootstrap block, toxic threshold, gap threshold

   Also generalize `execsim/results.py::git_state`/manifest into a `write_provenance()` that every script calls. *No dependencies; do first.*
2. **Fix event-log matching** (§4.1):
   - Anchor on the item timestamp.
   - Better, reuse `execsim/trades.py`'s µs-exact attribution and delete the duplicate matcher.
   - Add tests where the event `timestamp` is older than the item, plus a multi-order sweep test.
   - Verify the re-entry heuristic (§4.2) against `level_rank` and truncation.

   *Needs 1 (for constants only); can start in parallel.*
3. **Single validity implementation** (Task 1):
   - Exchange-clock intervals, with recv kept for latency.
   - Snapshot required to (re)start, or a documented exception.
   - Separate L2 and trade-feed intervals.
   - Parquet output and a determinism test.
   - Run on the 12 h capture and commit the summary.

   *Needs 1.*
4. **Event log to Parquet** (Task 2):
   - Add pyarrow.
   - Typed columns.
   - `top_of_book` table.
   - In-message index.
   - Rename labels to the brief (`is_refill`, `delete_kind`).
   - Per-trade hidden-liquidity flag.
   - Reconciliation checks and content-hash determinism.
   - Run on 12 h and report unknown and hidden shares.

   *Needs 2, 3.*
5. **Make `BookQuery` read the event log** (Task 3):
   - Reduce `adapter.py` to a thin loader.
   - Add tests for L2/L3 mid agreement, never crossed, spread ≥ tick, and no NaN mid in valid intervals.
   - Run random-time checkpoint equality on 12 h.
   - Benchmark 12 h (time and memory).

   *Needs 4. **Blocks 6–9.***
6. **Queue engine completion** (Task 4):
   - Add the refill-add scenario test.
   - Add "alone at level, then a trade/arrival at our price".
   - Make `cross_rule="stop"` the library default.
   - Decide and document the alone-at-level semantics against the brief.
   - Add an entry point that seeds `QueueTracker` from `BookQuery.queue_at` for real orders.

   *Mostly independent; the entry point needs 5.*
7. **Shadow-order validation** (Task 5): selection, incremental tracking with zero latency, truth comparison at every event, buckets, `shadow_results`, plus the optional L2-only estimators. *Needs 4, 5, 6.*
8. **Simulator to the brief** (Task 6):
   - `PlacementSchedule.poisson(rate, seed)`
   - latency default 100 ms plus a sweep
   - naive mode as a first-class output on the same placements
   - `orders`/`fill_slices` Parquet with a `mode` column and "cleared level"
   - per-order invariant assertions on real runs
   - distribution checks
   - drive it from `BookQuery.iter_book` (or prove `SimL3Book` parity with it)

   *Needs 1. Engine work can proceed in parallel with 5–7; the switch to `BookQuery` needs 5.*
9. **Markouts** (Task 7):
   - The brief's grid.
   - bps and ticks.
   - Mid at fill time plus the existing fill-price reference.
   - Report `mid_with_order` as a variant.
   - Per-horizon drop counts.
   - Microprice.
   - Placebo and shift tests as automated checks.
   - All mids from `BookQuery`.

   *Needs 5, 8.*
10. **Inspector and Phase 1 report** (Task 8): one command that regenerates coverage, shadow agreement, fill rate vs queue ahead, and queue-aware vs naive. *Needs 3, 7, 8, 9.*

### Phase 2

11. **Real maker population** (Task 9): `maker_orders`, `maker_fills`, aggressive-event grouping, flags, and cancel markouts. *Needs 4, 5, 9. Can run in parallel with 7–8.*
12. **Markout study** (Task 10):
    - a block-bootstrap helper (5–10 min blocks)
    - drift adjustment from the placebo
    - weighting variants
    - the three-part distribution and toxic share
    - conditional buckets with N and thin flags
    - simulated vs real and fills vs cancels comparisons
    - a methods section
    - figures regenerated only from saved tables

    *Needs 9, 11.*
13. **Phase 3** (Tasks 12, 13): feature spec and library on `BookQuery` with a leakage-perturbation test, a baseline model, and walk-forward with an embargo of at least the label horizon. *Needs C, 5, 12. Cross-venue features need B.*
