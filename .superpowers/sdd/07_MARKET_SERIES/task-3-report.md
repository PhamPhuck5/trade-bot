# Task 3 report: authoritative candles

## Outcome

- Added `CandleBatchWriter` with full-batch validation, deterministic identity locking,
  economic-payload replay suppression, closed-to-open protection, source priority ordering,
  received-time ordering, and ambiguous equal-time conflict rejection.
- Added `CandleRepository` closed-range and latest-closed reads.
- Added `CandlePipeline` for one-minute live/catch-up ingestion. Candle rows and the
  `statistics_dirty_v1` range commit in the same unit-of-work transaction.
- Extended `CanonicalBatch` with an optional dirty range. `IngestionUnitOfWork` now loads and
  merges the checkpoint payload while holding the checkpoint transaction lock. This prevents a
  stale pipeline read from overwriting a concurrent statistics clear/append. Existing callers are
  unchanged because both new fields default to `None`.
- Added the separate `CandleArchiveWorker` interface over the shared archive worker. The existing
  candidate kline branch now calls `CandleBatchWriter` directly, so archive imports cannot bypass
  candle precedence.
- Routed the candidate `MarketSeriesBatchWriter` candle compatibility branch through
  `CandleBatchWriter` in the working tree. That untracked multi-feed candidate is intentionally not
  included wholesale in this Task 3 commit; its eventual owning task must retain this delegation.

## RED evidence

1. `uv run pytest tests/unit/test_series_precedence.py -k candle -q`
   failed during collection with `ModuleNotFoundError: historian.repositories.candles`.
2. `uv run pytest tests/integration/test_candle_pipeline.py -q`
   failed during collection with `ModuleNotFoundError: historian.ingestion.tasks.candles`.
3. The first database GREEN attempt failed on a schema check because the test fixture's close was
   above its high. The fixture was corrected; production validation/precedence code was unchanged.

## GREEN evidence

- `uv run pytest tests/unit/test_series_precedence.py tests/integration/test_candle_pipeline.py -q`
  -> `6 passed` using the isolated PostgreSQL test database.
- `uv run pytest tests/unit/test_series_precedence.py tests/integration/test_candle_pipeline.py tests/integration/test_ingestion_foundation.py -q`
  -> `48 passed`.
- `uv run pytest tests/integration/test_trade_pipeline.py -k archive -q`
  -> `8 passed, 13 deselected`.
- `uv run pytest tests/unit/test_kline_archive_parser.py -q`
  -> `16 passed`.
- Focused Ruff check and strict mypy over the new source files and checkpoint change passed.

All Python commands used `UV_PROJECT_ENVIRONMENT=.venv-phase7-run`. Database tests used the
disposable `historian-phase7-test-db` supplied for this phase.

## Changed implementation/test files

- `historian/src/historian/repositories/candles.py`
- `historian/src/historian/ingestion/tasks/candles.py`
- `historian/src/historian/ingestion/tasks/candle_archive.py`
- `historian/src/historian/repositories/checkpoints.py`
- `historian/src/historian/ingestion/tasks/archive.py` (aggregate-trade claim isolation)
- `historian/src/historian/repositories/archive_imports.py` (kline ledger identity/claim support)
- `historian/src/historian/exchanges/binance/archive/catalog.py`
- `historian/src/historian/exchanges/binance/archive/kline_catalog.py`
- `historian/tests/unit/test_series_precedence.py`
- `historian/tests/integration/test_candle_pipeline.py`

## Concerns / follow-up

- The three concerns from the initial review were resolved by the resume fix round. The remaining Task 8-owned
  integration item is runtime registration of the candle archive planner/worker; no generic
  market-series, statistics, trade-runtime, provider-config, or compose candidate is included here.

## Resume fix round

The prior archive branch was replaced after self-review. `CandleArchiveWorker` is now a separate
raw-candle worker that claims only `data_type='klines'` / `resolution='1m'`; the aggregate-trade
worker explicitly claims only `aggTrades`. Archive batches atomically commit conditional candle
upserts, a synthetic candle archive checkpoint dirty range, and ledger progress. The worker never
publishes a candle statistics namespace from the incoming archive row, so a row rejected by raw
precedence cannot leak into statistics. Task 8 remains responsible for consuming the durable dirty
range and for runtime registration of the candle planner/worker.

Same-checksum registration skips download only when the ledger has a prior row count and the raw
table contains at least that many closed one-minute rows in the source range. Missing raw rows force
replay. Changed checksums replay through normal candle precedence. Final completion is a distinct
post-EOF transaction, so an exact multiple of the batch size records the accumulated count and time
bounds exactly once. Verified ZIPs are discarded only after final completion; cancellation and
retryable failures retain them.

`CandlePipeline` now flushes partial live batches on a bounded timer, shields an accepted partial
batch commit during cancellation, records interior live-minute gaps, and distinguishes recent-source
pagination non-progress from ordinary missing minutes. The existing adapter already records queue
overflow through `record_live_gap`; no mixed Task 4-8 adapter hunk was committed. Candle writes now
prevalidate the full input, acquire deterministic identity locks in bulk, load conflicts in bulk,
and issue one conditional upsert per bounded batch.

### Additional RED/GREEN evidence

- Initial archive scenario run: `3 failed, 2 passed`; the pass-through archive subclass could not
  satisfy kline-only ledger/finalization behavior.
- `uv run pytest tests/unit/test_series_precedence.py tests/integration/test_candle_pipeline.py -q`
  -> `16 passed` against the prescribed isolated PostgreSQL database.
- `uv run pytest tests/integration/test_ingestion_foundation.py -q` -> `42 passed`.
- `uv run pytest tests/integration/test_trade_pipeline.py -k archive -q`
  -> `8 passed, 13 deselected`.
- Kline parser plus archive planner/selection unit suites -> `53 passed`.
- Focused Ruff and strict mypy over all Task 3 source paths passed.

The first DB attempt failed before test setup because port 55437 was temporarily unavailable; the
database was restored and every DB result above is from a later fresh run. The remaining integration
concern is intentionally Task 8-owned: runtime composition must register the candle archive planner
and worker without taking the generic market-series/trade-runtime candidates into this commit.

## Reviewer fix round 1

Five review findings were reproduced with focused RED tests and fixed without taking any Task 4-8
candidate changes:

- Same-checksum archive completion now requires durable evidence that the ledger previously reached
  `completed`; partial `mark_progress` facts cannot authorize a shortcut. A three-row archive that
  fails after its first two-row batch now downloads and replays on retry, importing the final row.
- `statistics_dirty_v1` is reserved repository state. The UoW starts from the row locked in its
  transaction, ignores stale copies of that key in incoming checkpoint tokens, preserves other
  incoming checkpoint fields, and appends only the batch's explicit dirty range.
- Live flush timing now uses a monotonic deadline from the first pending observation, so continuous
  traffic cannot postpone persistence indefinitely.
- Candle checkpoint time is treated as an inclusive committed identity. Catch-up returns current and
  opens the live gate when the committed position has reached the captured frontier; otherwise REST
  catch-up begins at the next minute and does not create a false gap over the committed candle.
- Writer validation now enforces the exact authority map: `derived_trade=5`, `exchange_ws=10`, and
  `exchange_rest`/`exchange_archive=20`.

RED evidence included one failing partial-archive retry (`fetches` remained 1), one truncated dirty
range (`00:10` became `00:02`), a continuous-stream flush timeout, two catch-up boundary failures,
and five accepted invalid source/priority pairs. The combined focused suite after the fixes is
`26 passed`; focused Ruff and strict mypy are clean. The fresh shared regression gate remained green:
`42 passed` for ingestion foundation and `8 passed, 13 deselected` for trade archive tests.

## Reviewer fix round 2

Two further boundary cases were reproduced and corrected:

- A five-row archive with `batch_size=2` failed on batch three after committing four rows. Retrying
  with `batch_size=1` previously replayed row one against `processed_through=00:04` and raised
  `archive_state_conflict`, leaving the ledger in `processing`. Verification now atomically clears
  partial counts, bounds and progress while transitioning `downloading -> verified`; full replay is
  therefore idempotent and independent of retry batch size. Archive ledger/database errors are also
  routed through `mark_retry` instead of leaving a processing claim stranded. The regression verifies
  final `row_count=5`, whole-file min/max bounds and `processed_through=period_end`.
- Candle catch-up now requests REST from the committed checkpoint minute inclusively, while its gap
  cursor begins at the following minute. This lets a REST closed/priority-20 boundary candle replace
  a stored WS open/priority-10 candle. When checkpoint equals the captured frontier, an empty boundary
  replay creates no gap and still opens readiness; a returned boundary row is reconciled before the
  same readiness transition.

The two new regressions failed with `archive_state_conflict` and an unreconciled WS open candle before
the fixes. Final verification: focused Task 3 `28 passed`; ingestion foundation `42 passed`; trade
archive `8 passed, 13 deselected`; focused Ruff and strict mypy passed.

## Reviewer fix round 3

The inclusive catch-up boundary is now eligible only before pagination advances beyond it. The RED
sequence `00:01 -> 00:00 -> 00:02` previously accepted the late `00:00` boundary and opened
readiness; it now records `recent_source_non_progress` and keeps the live gate closed. Normal
boundary-first and empty-boundary replay behavior remains covered by the adjacent regressions. Final
verification: focused Task 3 `29 passed`; focused Ruff and strict mypy passed.
