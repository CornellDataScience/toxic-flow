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

### D19: Provenance keys ignore non-code files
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
