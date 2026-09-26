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

## Review fix round 1

Addressed the three accepted Task 7 findings while leaving production coordinator wiring to Task 8:

- Added exact `sum_value` state to `OpenInterestFeatures` and its canonical codec. Accumulators now
  merge the persisted exact child sum instead of reconstructing it from rounded `mean_value *
  count`; the mean is rounded deterministically only when features are presented.
- Slot selection now records every full ordering key in the requested slot range and rejects
  differing economic values even when both conflicting rows are shadowed by a higher-priority
  winner. Conflict detection is independent of input order.
- Hourly and longer namespaces aggregate only slots fully enclosed by active/provider coverage.
  Partial edge observations remain eligible for real as-of state but cannot inflate observed count
  above the complete-slot expectation.

The focused RED run failed all three new probes before implementation:

```text
pytest tests/unit/test_sparse_statistics.py \
  -k "shadowed_equal_key_conflict or multi_observation_children_fold_exact_sum or \
  excludes_partial_active_edge_slots" -q
# 3 failed, 41 deselected
```

The failures were respectively: no conflict raised, direct/fold means differing in the final digit,
and `observed_count=12` against `expected_count=10`. After the fixes:

```text
pytest tests/unit/test_sparse_statistics.py -q
# 44 passed in 0.09s

pytest tests/unit/test_sparse_statistics.py tests/integration/test_market_statistics.py \
  -k open_interest -q
# 22 passed, 32 deselected in 0.81s

pytest tests/unit/test_sparse_statistics.py tests/unit/test_statistics_coverage.py \
  tests/unit/test_candle_statistics.py tests/integration/test_market_statistics.py \
  -k "not series_reconciler" -q
# 108 passed, 1 deselected in 3.47s

pytest tests/integration/test_funding_oi_pipeline.py -q
# 17 passed in 5.02s

pytest tests/integration/test_candle_pipeline.py -q
# 12 passed in 4.69s

pytest tests/integration/test_ingestion_foundation.py -q
# 42 passed in 8.78s

ruff format --check src/historian/domain/statistics.py \
  src/historian/statistics/sparse.py src/historian/statistics/coverage.py \
  tests/unit/test_sparse_statistics.py tests/integration/test_market_statistics.py
# 5 files already formatted

ruff check .
# All checks passed!

mypy src
# Success: no issues found in 76 source files
```

## Review fix round 2

Closed the remaining partial-edge coverage gap:

- Hourly and longer OI coverage now requires `source_cutoff >= active_end`, not merely the floor of
  `active_end`, before becoming terminal. For active/provider coverage `[00:02,00:58)`, a cutoff at
  `00:55` therefore remains provisional because a real edge observation can still arrive before
  `00:58` and change as-of state.
- Every active row used for `last_value_asof_end` now contributes its source and native resolution
  to coverage provenance, even when its partial slot is excluded from aggregate count.
- Aggregate cadence is unchanged: at cutoff `00:58`, the ten fully enclosed slots remain
  `expected_count=observed_count=10`; a historical 300-second row at `00:55:30` changes only as-of
  and adds `historical_rest`/`300` to provenance.

Observed RED before implementation:

```text
pytest tests/unit/test_sparse_statistics.py \
  -k "excludes_partial_active_edge_slots or partial_edge_range_waits_for_full_asof_frontier" -q
# 2 failed, 43 deselected
```

The failures were a missing `historical_rest` source for the as-of edge row and an incorrectly
terminal `complete` state at cutoff `00:55`. Final verification:

```text
pytest tests/unit/test_sparse_statistics.py tests/integration/test_market_statistics.py \
  -k open_interest -q
# 23 passed, 32 deselected in 0.78s

pytest tests/unit/test_sparse_statistics.py tests/unit/test_statistics_coverage.py \
  tests/unit/test_candle_statistics.py tests/integration/test_market_statistics.py \
  -k "not series_reconciler" -q
# 109 passed, 1 deselected in 3.21s

pytest tests/integration/test_funding_oi_pipeline.py -q
# 17 passed in 4.90s

pytest tests/integration/test_candle_pipeline.py -q
# 12 passed in 4.62s

pytest tests/integration/test_ingestion_foundation.py -q
# 42 passed in 8.87s

ruff check .
# All checks passed!

mypy src
# Success: no issues found in 76 source files
```
