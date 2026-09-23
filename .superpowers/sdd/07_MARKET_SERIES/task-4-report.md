# Phase 7 Task 4 implementation report

## Scope

Implemented only settled USD-M funding and native multi-resolution open-interest ingestion:

- Binance funding history, provider server-time, current OI, and native 5-minute OI history contracts.
- `BinancePollingSource` for 300-second funding discovery and 60-second current OI observations.
- Dedicated funding/OI repositories and conflict-aware batch writers.
- Dedicated `FundingPipeline` and `OpenInterestPipeline` with atomic raw/checkpoint/dirty commits.
- Durable `source_query_frontier_v1` freshness separate from event identity.
- Explicit `provider_history_unavailable` coverage for OI positions outside the bounded history window while a hot current sample can still complete catch-up.

Runtime/Compose registration, statistics reducers, and Task 5-8 candidate files were intentionally not changed.

## Locked semantics covered

- Funding contains settled `/fapi/v1/fundingRate` rows only and always stores source `funding_rate_rest`.
- Funding replay enriches null optional values; conflicting non-null identity values raise `funding_identity_conflict`.
- Current OI uses `/fapi/v1/openInterest`, response `time`, resolution 60, source priority 10.
- Historical OI accepts only native `period=5m`, resolution 300, source priority 20.
- OI winner order is priority, then received time; equal economic values still promote higher authority so a later low-priority correction cannot overwrite them, and an exact authority/time disagreement raises `open_interest_identity_conflict`.
- Every polling observation is persisted promptly rather than waiting for a large batch.
- Funding dirty ranges align to the affected minute; OI dirty ranges align to the entire UTC 5-minute slot.
- Writer conflicts roll back raw/checkpoint state, then record a phase-05 ingestion gap.
- Per-stream serialization prevents live/catch-up query-frontier regression inside the single-instance runtime.
- Source iteration happens outside database transactions and cancellation propagates through source sleep/iteration.

## TDD evidence

RED cases observed before implementation/fix:

- Missing polling/repository/pipeline modules failed test collection.
- Non-native OI history resolution reached HTTP instead of being rejected.
- Old OI history reached HTTP instead of returning `provider_history_unavailable`.
- Provider server-time method was absent.
- Exact funding-window boundary was skipped and caused the polling test to stall.
- Current OI at resolution 300 was rejected before repository priority could be tested.
- Live checkpoints lacked durable query-frontier state.
- Old OI checkpoint queried unavailable history instead of clipping and reporting terminal coverage.

Final verification:

- Task 4 focused REST/normalization/precedence/integration: `84 passed in 4.57s`.
- Complete unit suite: `333 passed in 6.64s`.
- Ingestion-foundation regression: `42 passed in 15.31s`.
- Candle-pipeline regression: `12 passed in 7.83s`.
- `ruff check .`: pass.
- Ruff format check for all Task 4 paths: pass.
- `mypy src`: `Success: no issues found in 74 source files`.

## Deferred integration

- Task 8 must register the two dedicated pipelines and `BinancePollingSource` exactly once; the preserved generic market-series candidate remains unaccepted.
- Data-health rendering of terminal OI history coverage and readiness composition remains Task 8. Task 4 exposes the stable progress reason and durable query frontier needed by that integration.

## Review fix round 1

Fixed the five findings against reviewed HEAD `19c3b6d`:

- Added durable inclusive `source_backfill_cursor_v1` state. Funding and OI now default an absent cursor to the full 31-day/30-day backfill boundary instead of reusing a live event identity checkpoint, and live polling preserves the cursor while catch-up is active.
- Added explicit `SuccessfulQuery` polling progress. A successful funding query now emits a frontier even when it returns no settlements; raw funding rows do not stand in for successful query completion.
- Catch-up row commits now preserve the prior `source_query_frontier_v1`, save only the yielded backfill cursor, and advance the full query frontier only after normal iterator exhaustion. OI terminal-unavailable handling after a partial yield also leaves the query frontier at its prior value.
- Equal-priority OI replays with equal economics and a newer `received_time` now refresh the authority receipt timestamp, preventing an older later correction from winning.
- The atomic ingestion unit of work now appends a requested dirty range only when a non-empty observation batch changes at least one row. Explicit empty-batch dirty markers retain their existing behavior.

No Task 5-8 candidate, runtime, Compose, or statistics implementation file was edited for this fix round.

### RED regression evidence

The initial focused PostgreSQL run failed all eight new probes for the reviewed behaviors:

```text
pytest tests/integration/test_funding_oi_pipeline.py \
  -k 'equal_economics_refreshes or live_first or empty_funding_poll or failed_catchup or noop_catchup or losing_catchup' -q
8 failed, 9 deselected in 8.91s
```

After tightening the exhaustion rule to include OI's terminal history-unavailable branch, that dedicated probe also failed before the branch fix:

```text
pytest tests/integration/test_funding_oi_pipeline.py -k 'oi_non_exhausted_catchup' -q
1 failed, 16 deselected in 1.51s
```

The first broad candle regression then exposed the required empty-batch exception to the dirty-range gate:

```text
pytest tests/integration/test_candle_pipeline.py -q
1 failed, 11 passed in 8.30s
```

The failure was `test_uow_stale_incoming_dirty_payload_cannot_truncate_locked_range`; the gate was narrowed so only non-empty zero-change observation batches suppress dirty ranges.

### Final verification commands and output

Commands ran from `historian/` with `TEST_DATABASE_URL` pointing at the existing `historian-phase7-test-db` container on `127.0.0.1:55437`. `UV_PROJECT_ENVIRONMENT` selected the existing project virtual environment and `--no-sync` avoided mutating the worktree-local environment.

```powershell
uv run --no-sync pytest tests/unit/exchanges/binance/test_rest.py tests/unit/exchanges/binance/test_normalize.py tests/unit/test_series_precedence.py tests/integration/test_funding_oi_pipeline.py -q
# 92 passed in 9.49s

uv run --no-sync pytest tests/unit -q
# 333 passed in 5.22s

uv run --no-sync pytest tests/integration/test_ingestion_foundation.py -q
# 42 passed in 15.17s

uv run --no-sync pytest tests/integration/test_candle_pipeline.py -q
# 12 passed in 8.17s

uv run --no-sync pytest tests/integration/test_trade_pipeline.py -q
# 21 passed in 30.66s

uv run --no-sync ruff check .
# All checks passed!

uv run --no-sync ruff format --check src/historian/exchanges/binance/polling.py src/historian/ingestion/tasks/funding.py src/historian/ingestion/tasks/open_interest.py src/historian/repositories/checkpoints.py src/historian/repositories/open_interest.py tests/integration/test_funding_oi_pipeline.py
# 6 files already formatted

uv run --no-sync mypy src
# Success: no issues found in 74 source files
```
