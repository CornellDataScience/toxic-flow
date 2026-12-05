# Design decisions

Every design decision for the markout pipeline (branch `fix/markout-pipeline`). D1–D16 were made in
`FIX_AND_MARKOUT_PLAN.md` and are implemented as written; later entries (D17+) are decisions made
during implementation, with the evidence behind them. **OPEN** marks a decision taken
conservatively that still needs a team call.

## Pre-made decisions (from the implementation brief)

| # | Decision | Where implemented |
|---|---|---|
| D1 | **Clock.** All analysis keys on Kraken exchange time as integer ns. For L3 events that is the message/item `timestamp`, never the per-order `timestamp` field (review §4.1). `recv_ns` is kept only for latency and silence detection. | `toxicflow/conventions.py` (docstring), every module below |
| D2 | **Validity has one implementation**, shared by the event log, `BookQuery`, `execsim` and the markout code, expressed in exchange time. | `toxicflow/validity.py` (M2) |
| D3 | **An interval starts only at a checksum-valid snapshot.** No resuming after a gap without a snapshot. | `toxicflow/validity.py` (M2) |
| D4 | **Resync continuity.** A fresh snapshot mid-interval does not break the interval if the running book immediately before it equals the snapshot exactly across all levels in the snapshot; otherwise the interval breaks there. Report continuous vs breaking resyncs. | `toxicflow/validity.py` (M2) |
| D5 | **Mid at fill time** (`mid0`) is the recorded mid from the book state immediately before the message containing the fill is applied. Horizon mids are as-of `<= t+h`. Every mid comes from `BookQuery`. `mid_with_order` stays as a reported variant. | `toxicflow/markouts.py` (M8) |
| D6 | **Markout sign.** Positive = favorable to the passive order. Bid: `mid(t+h) - ref`; ask: `ref - mid(t+h)`. | `conventions.markout_sign` |
| D7 | **Latency.** Default 100 ms; sensitivity sweep {0, 50, 100, 250} ms. | `config/default.toml [sim]`, `conventions.LATENCY_NS`, `SimConfig.latency_ns` default |
| D8 | **Placement.** Poisson arrivals, independent per side and symbol, fixed seed; rate chosen so the 100 ms queue-aware run has >= 10,000 fills (start at mean 2 s). Placements may overlap. | `config/default.toml`, `PlacementSchedule.poisson` (M7) |
| D9 | **Virtual order.** 0.001 BTC and the equivalent USD notional of ETH, at the current best price, 60 s timeout. Report the censored fraction. | `config/default.toml [sim.order_qty]`, see D17 |
| D10 | **Settlement.** `cross_rule="stop"` is the library default. Headline: a counterparty order arriving crossing our resting price fills us up to its quantity ("alone at the level"). `stop` is reported as a conservative bound with the share of fills that differ. | `execsim/execution.py` (M5) |
| D11 | **Naive model.** After arrival, the first trade at or through our price fills the whole order, no queue; same placements; `mode="naive"` in the same tables. | M7 |
| D12 | **Fee.** Config parameter, default 0 bps, its own line in the PnL split. | `config/default.toml [markout].fee_bps`, `conventions.FEE_BPS` |
| D13 | **Toxic fill.** At horizon h: `adverse(h) < -half_spread_at_fill`. Also report `net(h) < 0`. | `conventions.is_toxic`, M8 |
| D14 | **Confidence intervals.** Block bootstrap on 5-minute exchange-time blocks, B = 1000, fixed seed, percentile 95 %; comparisons resample the same blocks jointly. Cluster-by-timestamp SEs are deleted. | `config/default.toml [bootstrap]`, `toxicflow/bootstrap.py` (M10) |
| D15 | **Horizon grid.** 10, 50, 100, 250, 500 ms, 1, 2, 5, 10, 30, 60 s. | `config/default.toml [markout].horizons_ms`, `conventions.HORIZONS_NS` |
| D16 | **Symbols.** BTC/USD and ETH/USD, reported separately, pooled only where stated. | `config/default.toml symbols` |

## Decisions made during implementation

### D17: ETH order size = 0.0337 ETH
- **Decided:** the ETH virtual order is 0.0337 ETH.
- **Why:** D9 asks for the USD notional of 0.001 BTC. Mids in the capture's L2 snapshots are about 81,550 USD (BTC) and 2,422 USD (ETH); 0.001 × 81,550 / 2,422 = 0.03367, rounded to 0.0337 (inside ETH's 8-decimal quantity precision).
- **Evidence:** L2 snapshot mids from `public_2026-10-18T02/06/10/14`.

### D18: `SimConfig.latency_ns` defaults to the conventions latency (100 ms)
- **Decided:** the library default, the runners' `--latency-ms` default and the pipeline all use `conventions.LATENCY_NS`.
- **Why:** review §4.7. A zero default silently disabled the post-only rejection path. Synthetic unit tests that were written for zero latency now pass `latency_ns=0` explicitly (no assertion changed); `test_config_coerces_and_defaults` asserts the new default.

### D19: Provenance keys ignore non-code files (superseded by D37)
- **Decided:** `provenance.json` records the full git state, but the cache key (`provenance.key`) includes only the commit and uncommitted changes under `toxicflow/`, `scripts/`, `config/`, `pyproject.toml` and `Makefile`.
- **Why:** editing `PROGRESS.md` or other notes must not force a 30-minute rebuild of unchanged outputs. Changes to code or config always change the key.

### D20: Realdata tests are opt-in (`--realdata`)
- **Decided:** tests that read `data/raw/` carry `@pytest.mark.realdata` and are skipped unless `pytest --realdata` (repo-root `conftest.py`).
- **Why:** plain `pytest` must be fast and must not need the 406 MB capture (M0).

### D21: One output directory per pipeline stage
- **Decided:** each stage writes its own directory under `data/derived/` with its own
  `provenance.json`. The validity table is `data/derived/validity/valid_intervals.parquet`, next to
  `coverage.json`. The brief named `data/derived/valid_intervals.parquet`; the extra directory level
  is the only difference.
- **Why:** M1 requires a `provenance.json` in every output directory, and `make report` skips a stage
  whose provenance key is current. One directory per stage keeps one key per stage. A shared
  `data/derived/` would hold several stages' keys in one file.

### D22: Message positions identify recorded lines
- **Decided:** `reader.msg_pos(file, line) = (hours since the epoch of the file's hour) * 10**9 + line`.
  The validity table stores `start_pos` / `end_pos`. A book item is trusted iff its message position
  lies inside an interval of its feed and symbol.
- **Why:** exchange timestamps repeat (many items share one µs/ns stamp) and sometimes go backwards,
  so time alone cannot say whether one particular item was trusted. A position is independent of
  which files a run reads, so a stage can look up positions written by another.

### D23: Interval end times
- **Decided:** an interval's `end_ns` is:
  - checksum failure: bad item's timestamp - 1 ns. No as-of query sees the bad item (the as-of rule applies every event with ts <= t).
  - breaking resync: min(last trusted item, snapshot - 1 ns).
  - gap, reconnect, truncation, ts_backwards, end of data: the last trusted item's timestamp.
- Trusted items stamped later than `end_ns` are rolled back out of the interval, which happens only
  when several items share a timestamp, so positions and times always agree.
- If a new snapshot is stamped inside the previous interval (exchange time went backwards), the
  previous interval is trimmed to end 1 ns before it, so intervals never overlap.
- **Why:** `BookQuery` and the simulator need non-overlapping intervals whose trusted items
  are exactly the ones before `end_ns`. Synthetic tests cover each rule (`tests/test_validity.py`).

### D24: File boundaries follow D4
- **Decided:** an hourly file boundary is not a break by itself. It is seamless when there is no
  silence over the gap threshold, no reconnect, and the first snapshot after it passes D4.
  Otherwise the interval ends with `end_reason = file_boundary`.
- **Evidence:** `scripts/record.py` rotates files on the same websocket connection and resubscribes
  only the book channels (`stream.resync()`). In `l3_2026-10-18T03`, 10 updates arrive after the meta
  line and before the fresh snapshots (lines 1-11), all on the old subscription. The trade channel is
  not resubscribed, so a file boundary never breaks the trade feed. Its completeness is checked by
  trade_id continuity instead.

### D25: D4 compares queue order too, plus the level count of thin snapshots
- **Decided:** "equal across all levels in the snapshot" includes, for L3, the order IDs, sizes and
  queue order within each level. A snapshot listing fewer levels than the subscribed depth shows the
  whole book, so the running book must not have more levels.
- **Why:** queue position is what the simulator reads. A book that holds the same orders in a
  different priority would mis-state `qty_ahead`. Coverage reports, for every breaking resync, the
  rank of the best level that differed and whether the difference was only queue order.

### D26: Engine behaviour under the shared table (execsim)
- **Decided:**
  - `HistoricalReplayEngine` and `attribute_trades` take the validity table (`validity=`). Without it,
    they build it from the same L3 records in one extra pass, and both raise if a trusted item fails
    its checksum, which would mean the books disagree.
  - Leaving an interval is the discontinuity. Actions due up to the interval's end still fire; then
    live orders are censored and pending insertions dropped (DATA_GAP).
  - Decisions due while no interval is open are skipped as UNSYNCED, including after a gap (D3:
    there is no "first checksum-valid item validates" path any more).
  - A meta line is no longer a SESSION_RESTART. Each break is exactly one quality record and one
    incident.
  - New censor reasons: CENSORED_RECONNECT, CENSORED_TS_BACKWARDS, CENSORED_BAD_TIMESTAMP.
    file_boundary and session_change map to CENSORED_SESSION_RESTART, and resync_break to
    CENSORED_RESNAPSHOT.
- **Why:** D2 and D3. The replay and invariants tests that encoded the old rules were rewritten
  (see the M2 commit message).

### D27: One exchange-timestamp parser
- **Decided:** `conventions.parse_ts_ns` (strict RFC 3339, exact to the ns, about 0.3 µs a call). The
  three parsers in `execsim.timeutil`, `bookquery.units` and `kraken.eventlog` now delegate to it.

### D28 (OPEN): D4 compares every level; a top-10 variant was measured, not adopted
- **Status:** OPEN. The brief's rule (exact equality over all snapshot levels) is implemented as written.
- **Evidence (12 h, BTC/USD):**
  - 254 of 301 resyncs break the interval. The first differing level is rank 1 in 132 of them,
    ranks 2–10 in 52, and rank 11 or deeper in 70.
  - D4 moved the median interval from 65.8 s (every resync breaks) to 73.2 s.
  - Breaking only when the top 10 levels differ would give 111 s.
  - ETH: 438 s with D4; the top-10 variant changes nothing (the same 438 s).
- **Why open:** levels beyond rank 10 don't affect a touch order's fills or the mid. They do affect
  the depth-reentry labels and any deep-book feature. The choice belongs to whoever owns the
  analysis. `coverage.json` reports `median_length_if_only_top10_breaks_s` so the trade-off stays
  visible.

### D29: One fill/cancel matcher, anchored on the item timestamp
- **Decided:** `execsim.trades.Attributor` is the only matcher. `attribute_trades` (the simulator) and the
  event log both call it, so a reduction carries the same label everywhere (a realdata test checks this on
  one hour).
  - A trade explains a reduction when it hit the same book side at the same price, stamped in the
    reduction's item µs (TRADE_CONFIRMED) or up to 1 µs later (TRADE_PLAUSIBLE: a sweep's later prints).
  - Volume is consumed once, in L3 stream order.
  - Only plausible executions (a quantity reduction at the touch) can consume trades.
  - The old ±100 ms window around the per-order `timestamp` is deleted.
- **Labels from the slices:**
  - Trades cover the whole reduction → `fill`.
  - They cover part of it → `unknown` (`trades_partial`).
  - None, with a healthy trade feed → `cancel` (`no_trade`).
  - None, with a feed hole → `unknown` (`no_trade_coverage`).
  - A reduction away from the touch → `cancel` (`not_at_touch`).
- **Why:** review §4.1. The per-order timestamp of a delete is often the order's original time, so the
  old matcher anchored on the wrong clock (0.0% of its matches were µs-exact on the 12 h capture).

### D30: Depth re-entry is defined structurally
- **Evidence (12 h, both symbols, trusted items).** 2,558,920 adds carry an own timestamp ≥ 100 ms older than
  their item:
  - **Where they land:** all but one at the deepest visible level of their side.
  - **Which IDs:** 98.6% (2,523,482) had been dropped by depth truncation earlier; 32,558 were never seen
    (beyond the depth since our snapshot); 2,879 were seen before but not tracked as truncated.
  - **Age:** median 62 s (truncated IDs), 7 s (unseen).
  - **What happens next:** 95% are truncated and re-added again (churn at the depth edge), 2.0% are
    deleted away from the touch, and about 1,250 later reduce at the touch.
  - **Fresh-timestamp adds of truncated IDs:** 42,792 at the deepest level (orders amended while out of
    view), 4,444 elsewhere.
- **Rule** (`kraken.eventlog._add_label`):
  - An add at the deepest level of its side whose ID was dropped by truncation, or whose own timestamp is
    ≥ 100 ms older than its item → `reentry`, `is_refill = True`.
  - An old-timestamp add elsewhere → `add_old_ts`.
  - A truncated or recently deleted (60 s) ID elsewhere → `readd`.
  - An ID still on the book → `duplicate_add`.
  - Otherwise → `new`.

### D31: Label names
- **Decided:**
  - `is_refill` (bool) marks depth re-entries.
  - `delete_kind` (deletes) and `reduction_kind` (quantity-reducing modifies) take fill | cancel | unknown.
  - The old `refill` label is split: `size_up` (a modify that raises qty and loses its place) and `readd`
    (re-add of a known ID).
  - Other actions: `new`, `reentry`, `add_old_ts`, `duplicate_add`, `amend`, `modify_same`,
    `modify_down`, `delete`, `unknown_order`, `unsynced`, `snapshot`.
  - `evidence` names the rule that fired.

### D32: Event log tables
- **Decided:**
  - **Clock and ordering:** `msg_id` is the message position (D22); `exchange_ts_ns` is the item time
    (D1); `order_ts_ns` is kept for reference only.
  - **Encoding:** side is ±1; prices and sizes are int ticks and lots, with float convenience columns.
  - **Files:** `events.parquet` is sorted by (msg_id, symbol, in_msg_idx), i.e. stream order.
    `top_of_book.parquet` gets one row per change after each item. `trades.parquet` flags
    `hidden_liquidity = matched_qty < qty` (null outside valid L3 time).
  - **Determinism:** zstd level 3, fixed row groups. Determinism is checked by a canonical content hash
    (`parquet_io.content_hash`), never by file bytes.
  - **Book:** the event log uses `SimL3Book`, the simulator's book, now with per-event qty ahead and
    level rank.

### D33: A print with no visible reduction is not a queue-aware fill
- **Decided:**
  - **Queue-aware fills** come only from L3 reductions that reach the order (and, under D10, crossing
    arrivals). A trade printed at our price with no visible resting order there (hidden or iceberg
    liquidity) does not fill a queue-aware order, even one alone at the level.
  - **Naive model** (D11): fills on any such print.
- **Why:** Kraken gives displayed size priority over hidden size, so such a print may well have filled
  us. But nothing in the L3 data shows how much of it was ours, so the queue-aware model stays
  conservative. The event log reports the hidden-liquidity share; the simulator reports how many
  of its resting orders saw such a print (M7).

### D34: execsim stays on SimL3Book (M5 option b)
- **Decided:** keep `HistoricalReplayEngine` on `SimL3Book` over the raw stream, with three ties to the
  shared layer:
  - It consumes the shared validity table (done in M2) and the shared matcher (D29).
  - The event log's `top_of_book` comes from the same `SimL3Book`.
  - BookQuery is checked against `top_of_book` at 10,000 random valid times per symbol, and against
    `SimL3Book` at order arrival and fill times (realdata parity tests).
- **Why:** option (a), driving the engine from `events.parquet`, means rewriting the engine's
  per-item loop, its quality records and its invariants tests. Option (b) gives the same guarantee
  (one book semantics, checked) for much less risk.

### D35: The D10 headline is the cross rule `cross_fills`
- **Decided:**
  - `execution.settle` and `metrics.analyze` default to `stop`.
  - The headline rule `cross_fills` counts an order that arrives at or through our resting price as a
    fill up to its own quantity, under every policy and whatever its evidence rank. After that item
    nothing more is observed, and an order still incomplete is `resolved_by_cross`.
  - Reports show `stop` next to it, with the share of fills that differ.

### D36: BookQuery reads only the event log; D5 is `mid_pre(msg_id)`
- **Decided:**
  - **Input.** `bookquery.adapter` reads `events.parquet` (valid rows), `trades.parquet` and the L3 rows
    of `valid_intervals.parquet`; the raw-JSON path is deleted. `Books` holds one lazily built
    BookQuery per symbol.
  - **One state per message.** The top-of-book series keeps one row per message, not per distinct
    timestamp. That gives:
    - `mid_pre(msg_id)`: D5's mid immediately before a message, NaN when the message opens its
      interval.
    - `book_after(msg_id)`: the book after one message even when others share its timestamp.
    - As-of queries at time t still see the state after the last message stamped ≤ t.
  - **Other accessors:** `mid_before(t)` (strictly before t), `microprice_at(t)`,
    `first_cleared` / `first_crossed` / `level_cleared` (the touch moving past a price within one
    interval, censored at its end).
- **Why:** D5 needs the pre-message state. Several messages can share an exchange timestamp, so a
  per-timestamp series cannot express it.

### D37: Provenance keys code by content, per stage
- **Decided:** a stage's provenance key covers the stage, config, input contents and `code_hash`.
  - The stage passes its script, and `code_hash` covers the script's import closure: every local module
    it imports, found statically by `ast`. That includes imports inside functions, relative imports,
    package `__init__` files and `scripts/` modules imported by name.
  - `config/` and `pyproject.toml` are always included.
  - Each file enters by path and content sha256, whether committed or not.
  - The git commit, branch and changed files are still written to `provenance.json`, for information,
    along with the list of files hashed (`code_files`).
- **Why:** the earlier key used the commit plus the *names* of changed code files.
  - It missed content changes: the 12 h event log was written before `summary.json` gained `meta`, and it
    still counted as current.
  - It forced needless rebuilds: committing the same code changed the key.
  - A whole-repo content hash would rebuild the 15-minute validity and event-log stages after every edit
    to markout or report code.
  - With per-stage closures, a stage rebuilds exactly when code it runs changes.
- To keep the event log's closure small, `decimal_to_ticks` moved from `bookquery.units` to
  `conventions`; `units` re-exports it. The event log no longer imports the BookQuery package.
- **Edits during a run (added in M10).** The key is written when a stage finishes, but the stage runs
  the code it imported at start.
  - The first full `make report` showed the gap. `scripts/make_markout_report.py` was saved 19 s after the
    run started. The report then ran the older code but recorded the newer file's hash, and its
    `report.md` lacked the mechanism caveats while counting as current.
  - Now `write_provenance` compares each closure file's mtime with the time the process loaded
    `provenance`. If any file is newer, it writes `stale_code` and a key prefixed `stale:`, which never
    matches, so the next run rebuilds the stage.
  - This is conservative: touching a file without changing it also forces a rebuild.

### D38: The headline queue-aware policy is `balanced` with trade evidence
- **Decided:** simulated queue-aware fills are settled with `settle(order, "balanced", with_trades=True,
  cross_rule="cross_fills")`.
  - A reduction ahead of or at our order counts as a fill only with trade evidence: `TRADE_CONFIRMED`
    (a print within the same µs) or `TRADE_PLAUSIBLE` (+1 µs, D29).
  - `balanced` is execsim's middle policy: label-matched volume reaches us; volume with no trade
    evidence is a cancel and does not.
- **Why:** with trade evidence available on every symbol, the evidence-based policies are the
  conservative choice. `optimistic` would count cancels as volume that reaches us, and `pessimistic`
  would ignore plausible matches that the shadow validation (M6) confirms.
- The `stop` rule under the same policy is a robustness variant (figure 11).

### D39: Study populations and summaries
- **Real orders that joined the back of the best level** (figure 8): maker orders whose first event
  was a new add at the best price. Excluded: orders present in the first snapshot, refills
  (`is_refill`) and `add_old_ts` re-adds. Their fill probability counts a first fill within the D9
  timeout (60 s) of entry.
- **Cancels at the touch** (figure 9): cancel-labeled deletes while the order's price was the best on
  its side. Each is marked like a fill at its price at the cancel time.
- **Break-even horizon:** the first horizon on the D15 grid whose volume-weighted mean net is below
  zero, with no interpolation. The grid is reported as is. When mean spread captured minus the fee is
  ≤ 0, net is already negative at the fill and the population has **no break-even** ("no break-even
  (net < 0 at fill)"), not a break-even at the first horizon. *Addendum (2026-12-05).*
- **Figure 1 (addendum, 2026-12-05):**
  - Real maker fills are weighted **per fill**. A few large fills dominate their volume-weighted curve,
    which figure 11 still shows. Simulated orders have a fixed size, so they stay volume-weighted. The
    headline table keeps volume weighting for every population.
  - Each population's net = 0 line is drawn at `fee − mean spread captured`, in the curve's weighting,
    using the PnL split's value. It is not drawn at minus the quoted half-spread: queue-aware fills
    capture less than the quoted half-spread, and usually a negative amount, because `mid0` sits beyond
    our price.
  - **N** in every legend and caption is the number of fills with a markout at the shortest horizon.
- **Quoted spread at fill (figure 13):** ask − bid, in ticks, of the book `mid0` is taken from. "Inside
  best" means our price was better than the recorded best on our side (`spread_captured_ticks <
  half_spread_ticks`, exact in half ticks). For queue-aware fills this is exactly the `intercept` and
  `cross_arrival` fills.
- **Concentration:** the cost of a fill is `max(0, -adverse(1 s)) × qty`. The Lorenz curve sorts fills
  worst first.
- **Conditional terciles** are computed within each symbol. A trade-size tercile uses the print size
  that filled us, so crossing-arrival fills have no trade-size bucket.
- **Placebo** times are the 100 ms run's decision times (the same Poisson schedule and sides). The
  drift adjustment subtracts their mean per symbol, side and horizon.
- **Bootstrap:** one resampling plan per symbol over the union of all populations' fill times, so
  every comparison between populations resamples the same blocks (D14).

### D40: The shadow validation is blind, with a negative control
*2026-12-05.* **Problem with M6 as built:** the shadow validation fed the tracker the real order's own events, and
the predictions used the same matcher labels as the truth. Once nothing was ahead, the order's own fill-labeled
reduction was itself the predicted fill. The 100% first-fill agreement held by construction. It tested the queue
bookkeeping (`qty_ahead`), not fill prediction.

**Now:**
- **The tracker is blind.** It never sees the tracked order's own events, and predictions do not use the matcher.
  The order's own events only end the observation window.
- **Fills come from raw trade prints on our maker side.** Each L3 item takes the prints stamped in its own
  microsecond:
  - at our price, the visible reduction of the queue ahead absorbs them first;
  - once nothing is ahead, the rest reach the order;
  - a print through our price fills what is left.

  Prints are consumed only as far as they are absorbed. Prints stamped one microsecond later go to the item when no
  item of that microsecond claims them; this is the matcher's measured window. Prints stamped in the add's
  microsecond are never counted.
- **Agreement means the same exchange microsecond.** Trade prints carry microseconds and L3 items carry
  nanoseconds, so a blind tracker cannot tell apart two items in one microsecond. Agreement on the exact item is
  also reported.
- **Truth is unchanged:** the order's own reductions with the matcher's labels (D29). Every real and predicted fill
  is also checked against the raw trade feed with an independent parser. A fill lines up when:
  - the prints are on the order's maker side, at its price;
  - they are stamped in the fill's microsecond or the next;
  - they total at least the fill's quantity.
- **Excluded from scoring:** orders with an own reduction the matcher could not label (trade feed unhealthy).
- **Negative control:** the stage also runs a tracker that lets cancels behind the order move it forward.
- **Gate:**
  - at least 99% same-microsecond agreement;
  - zero `qty_ahead` divergences;
  - the control must fail the same test.
- **Audit:** `scripts/shadow_audit.py` (`make shadow-audit`) compares the original and blind modes, each with and
  without the wrong tracker.
- **First blind rule (superseded):** it consumed prints that nothing absorbed, and it took next-microsecond prints
  in the current item. That gave 49.5% exact-item agreement, with 3,961 missed fills and 6,187 predictions early by
  ≤ 1 µs. The diagnosis is in PROGRESS.

### D41: First toxicity model (Phase 3, Tasks 11–13)
- **Decided:**
  - **Population:** headline queue-aware simulated fills (queue_aware, `cross_fills`, 100 ms latency), one row
    per fill slice, with a defined 1 s markout. Real maker fills are not used to train: they carry cancel skill
    (M10).
  - **Label:** `toxic_1s` (D13: adverse(1 s) < −half-spread). `net_bps_1s` is kept for the screening table.
  - **Feature time:** fill time − cancel latency (`LATENCY_NS`, 100 ms). Every feature reads only data stamped
    strictly before it. `tests/test_toxicity.py::test_features_ignore_everything_after_the_feature_time`
    rewrites the book and tape after that time and asserts no feature moves.
  - **Features** (`toxicflow/features.py`): spread, touch and 5-level depth imbalance, 1 s order flow
    imbalance, 1 s mid return, 5 s trade flow and count, lag-1 taker-sign autocorrelation over 20 trades, touch
    cancels per trade, 60 s realized volatility, queue ahead at arrival as a share of the touch, our touch size,
    time resting, side, symbol. Directional features are signed against the resting order.
  - **Excluded on purpose:** the M10 conditional splits that are known only at or after the fill (aggressive
    trade size, cleared level, fill mechanism, spread at the fill). They describe toxicity; they cannot
    predict it in time to cancel.
  - **Evaluation:** 6 equal-time blocks, expanding window, 120 s embargo (≥ the 60 s feature window plus the
    1 s label). Baseline: logistic regression on spread, volatility and symbol. Model:
    `HistGradientBoostingClassifier` (fixed hyperparameters, no tuning, fixed seed). Pooled out-of-sample AUC
    difference with the D14 block bootstrap; permutation importance per fold.
  - **Screening table:** drops the fills predicted most toxic (thresholds from the training fold) and compares
    net(1 s) of the rest. It is a first look, not the closing experiment: that needs the simulator to cancel.
- **Why:** gets Phase 3 running on the data we have. With 12 h (one regime, five test folds) the numbers are a
  first read; the code is meant to be rerun unchanged on more data.
