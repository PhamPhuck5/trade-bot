# Phase 07 Task 7 implementation report

## Scope

Implemented the locked canonical-slot open-interest statistics API in
`historian.statistics.sparse`:

- `select_oi_slots`
- `OpenInterestAccumulator`
- `build_open_interest_namespace`

Extended the schema-v1 feature codec for `OpenInterestFeatures` and added focused unit/database
coverage. The uncommitted generic statistics reconciler, runtime, Compose, and market-series
candidate remain outside this task and are not staged.

## Locked semantics covered

- Selection runs once over aligned epoch-based 300-second ranges, accepts only native 60-second
  current polls and 300-second historical rows, and preserves the winning row's actual timestamp.
- Winner ordering is `(source_priority, sample_time, received_time)`. Equal full ordering keys with
  different economic values raise `open_interest_slot_conflict`, independent of input order.
- Aggregation counts selected observations only while coverage retains the raw input count. Decimal
  sums are accumulated without ambient-context rounding; means, absolute changes, relative changes,
  chronological endpoints, min/max, and as-of state are deterministic under input reordering and
  minute-child folding.
- A zero first value leaves relative change null and marks that field unavailable. As-of age accepts
  real sub-second timestamps and floors only the reported whole-second age.
- `PT1M` expected count is null. A closed queried slot makes all five minute buckets terminal, with
  the winner observed only in its real minute; every minute of an open slot remains provisional.
- Hourly and longer expected counts include only complete aligned slots inside the active/provider
  frontier. Unsupported old provider history is terminal unavailable and never fabricates zero OI.
- Density-transition coverage confirms five current polls per slot do not reweight the mean or
  inflate selected counts.
- The database replacement regression recomputes the entire five-minute slot after a later poll
  changes the winner, clears the old winner minute, writes only the new winner minute, and proves a
  preceding minute cannot see the future winner through as-of state.

## TDD and regression evidence

The resumed worktree already contained the Task 7 selector, accumulator, builder, and their focused
unit tests. They were inspected against accepted Task 4/6 contracts before being retained. The
accepted base has none of these three locked APIs, so the focused tests exercise behavior introduced
by Task 7 rather than pre-existing behavior.

The missing database boundary was added around real `OpenInterestBatchWriter`,
`OpenInterestRepository`, `StatisticsRepository`, slot selection, and namespace building. It covers
the rejected per-minute-selection/full-slot-replacement failure mode without depending on the
protected Task 8 reconciler candidate.

## Verification

Commands ran from `historian/` using the existing project environment and the isolated
`historian-phase7-test-db` PostgreSQL container on port 55437.

```text
pytest tests/unit/test_sparse_statistics.py tests/integration/test_market_statistics.py \
  -k open_interest -q
# 19 passed, 32 deselected in 1.22s

pytest tests/unit/test_sparse_statistics.py tests/unit/test_statistics_coverage.py \
  tests/unit/test_candle_statistics.py tests/integration/test_market_statistics.py \
  -k "not series_reconciler" -q
# 105 passed, 1 deselected in 5.76s

pytest tests/integration/test_funding_oi_pipeline.py -q
# 17 passed in 6.07s

pytest tests/integration/test_candle_pipeline.py -q
# 12 passed in 5.33s

ruff format --check src/historian/statistics/sparse.py \
  src/historian/statistics/coverage.py tests/unit/test_sparse_statistics.py \
  tests/integration/test_market_statistics.py
# 4 files already formatted

ruff check .
# All checks passed!

mypy src
# Success: no issues found in 76 source files
```

## Preserved work and concern

- The shared integration file still contains a pre-existing, uncommitted Task 8 generic reconciler
  test. It was deliberately excluded from Task 7 verification and staging because it depends on the
  protected generic market-series/runtime candidate.
- The worktree-local generated environment remains unused; verification selected the existing main
  project environment with the worktree `src` on `PYTHONPATH`.
