# Phase 7 Task 5 implementation report

## Scope

Implemented the locked candle statistics API in `historian.statistics.candles`:

- `NamespaceBuildContext`
- `CandleAccumulator`
- `reduce_candles`
- `fold_candle_children`
- `expected_candle_count`
- `build_candle_namespace`

The uncommitted generic `historian.statistics.series` candidate was not reused or changed. The
Task 5 implementation is independent of candidate Task 6-8 runtime/composition work.

## Locked semantics covered

- Candle aggregation is independent of input order for OHLC, rejects open/non-60-second,
  non-minute-aligned, out-of-bucket, wrong-instrument, and duplicate-open-time input, and uses an
  associative merge accumulator.
- Empty buckets preserve the numeric zero identity only for mandatory additive values. Nullable
  sums stay known across empty children and become null only when an observed candle omits the
  corresponding field.
- Direct PT1H reduction equals folding all 60 PT1M children, including empty minutes and nullable
  incompleteness.
- Expected slots are the complete minute opens in the bucket intersection with
  `[onboard, delivery)`, using a ceil-minute start and the configured bootstrap start when onboard
  time is unknown. Instrument status is not consulted or allowed to rewrite historical bounds.
- Coverage distinguishes complete, provisional, repairable partial, exhausted sparse, and inactive
  unavailable states. Missing closed ranges require explicit gap IDs and expose explicit reason
  codes; exhausted source coverage wins over an observation cutoff before bucket end.
- A full set of closed candles proves completeness at the exchange close timestamp (normally one
  millisecond before the bucket end), without substituting wall-clock time.
- A non-empty namespace cutoff is the maximum included candle open/close observation. An empty
  namespace retains only the explicit authoritative query/configuration frontier supplied in the
  context.
- Database coverage uses the accepted candle writer/repository, replaces only `candles`, preserves
  the `trades` sibling, and folds PT1M -> PT1H -> P1D -> P1W/P1M/P1Y with the observation-derived
  cutoff preserved at every parent.

## TDD evidence

Observed RED before implementation:

```text
pytest tests/unit/test_candle_statistics.py -q
ERROR: ModuleNotFoundError: No module named 'historian.statistics.candles'
```

Two review boundary regressions were also observed red before their minimal fixes:

- A complete PT1M with source cutoff equal to the final exchange close timestamp was incorrectly
  provisional.
- An exhausted authoritative source with missing slots and a cutoff at its last observation was
  incorrectly provisional instead of terminal sparse.

Both regressions passed after coverage-state precedence was corrected.

## Verification

Commands were run from `historian/` against the worktree source. The worktree-local `uv` environment
could not be used because `uv` failed while removing its inaccessible generated `.venv/lib64`
symlink, so verification used the main repository's existing virtual environment with this
worktree's `src` set on `PYTHONPATH`. The database run used the isolated
`historian-phase7-test-db` container on port 55437.

```text
pytest tests/unit/test_candle_statistics.py tests/integration/test_market_statistics.py -k candle -q
# 24 passed, 4 deselected

pytest tests/unit/test_statistics_math.py tests/unit/test_statistics_coverage.py \
  tests/unit/test_series_precedence.py tests/unit/test_market_series_statistics.py \
  tests/unit/test_candle_statistics.py tests/integration/test_market_statistics.py \
  tests/integration/test_candle_pipeline.py -q
# 101 passed

ruff check .
# All checks passed!

ruff format --check src/historian/statistics/candles.py \
  tests/unit/test_candle_statistics.py tests/integration/test_market_statistics.py
# 3 files already formatted

mypy src
# Success: no issues found in 75 source files
```

## Preserved work and concerns

- Unrelated uncommitted Task 6-8/runtime/Compose candidate files were preserved. Selective staging
  includes only the Task 5 implementation, tests, and this report.
- Task 1 repository validation still requires every namespace `source_cutoff` to lie inside its
  bucket. Task 5's non-empty candle cutoffs naturally satisfy that rule, but a later coordinator
  must reconcile an observation-free authoritative decision frontier outside the bucket before it
  can persist such an unavailable namespace. Task 5 does not clamp or replace that frontier with
  wall-clock time.

## Review fix: observation-free source frontiers outside the bucket

This fix resolves and supersedes the Task 1 validation concern recorded above.

Removed the bucket-bound check only from generic namespace validation. Generic candle, funding,
and open-interest writes still require UTC timestamps and aligned buckets. The separate Phase 6
trade namespace validator still requires its source cutoff to fall within the bucket. The Task 5
candle builder remains unchanged and does not clamp an explicit authoritative frontier.

Replaced the obsolete generic rejection regression with coverage that retains the UTC validation,
and added database regressions for an empty terminal candle namespace whose authoritative frontier
is respectively before and after its bucket. Both cases assert the builder emits
`unavailable / instrument_not_active`, preserves the exact frontier, and persists that frontier in
both the row and namespace coverage document.

Observed RED before the repository fix:

```text
pytest tests/integration/test_market_statistics.py \
  -k empty_inactive_candle_namespace_persists_frontier_outside_bucket -q
# 2 failed: both raised ValueError("source_cutoff_outside_bucket") before persistence
```

Fresh verification after the fix:

```text
pytest tests/unit/test_statistics_coverage.py \
  -k generic_write_still_rejects_non_utc_source_cutoff -q
# 1 passed, 31 deselected

pytest tests/integration/test_market_statistics.py \
  -k empty_inactive_candle_namespace_persists_frontier_outside_bucket -q
# 2 passed, 5 deselected

pytest tests/unit/test_candle_statistics.py tests/unit/test_statistics_coverage.py \
  tests/integration/test_market_statistics.py -q
# 62 passed

pytest tests/integration/test_trade_pipeline.py -k statistics -q
# 4 passed, 17 deselected

ruff format --check src/historian/repositories/statistics.py \
  tests/unit/test_statistics_coverage.py tests/integration/test_market_statistics.py
# 3 files already formatted

ruff check .
# All checks passed!

mypy src
# Success: no issues found in 75 source files
```
