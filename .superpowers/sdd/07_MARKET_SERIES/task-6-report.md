# Phase 07 Task 6 implementation report

## Scope

Implemented the locked funding statistics API in `historian.statistics.sparse`:

- `FundingSchedule`
- `FundingScheduleResolver`
- `FundingAccumulator`
- `build_funding_namespace`

The accepted `FundingRepository.latest_before/read_range` and
`MetadataRepository.as_known_at` interfaces already provide the required history, so no repository
contract change was needed. The uncommitted generic series/runtime/Compose candidate was preserved
and not used by this implementation.

## Locked semantics covered

- Schedule resolution requires a real settled anchor and point-in-time metadata. It never assumes
  an eight-hour interval, returns explicit `schedule_unknown` without an anchor/interval, and
  projects iteratively so an observed interval change affects only future projected points.
- Funding aggregation is input-order independent and uses exact `Decimal` arithmetic for
  count/sum/mean/min/max and chronological first/last values.
- As-of state is separate from observations. A strictly pre-end carry never changes count or sum,
  and parent folds recompute age at the parent end rather than retaining a child age.
- Arbitrarily ordered child folds produce the same features as direct reduction, including as-of
  selection and availability.
- Coverage distinguishes terminal spot/disabled/inactive unavailability, open provisional,
  complete known schedules, repairable partial schedules, exhausted missing schedules, and
  terminal sparse unknown schedules with `expected_count=null` and `schedule_unknown`.
- Namespace replacement uses the accepted sibling-preserving repository path. Database coverage
  proves a funding retry leaves trade, candle, and OI siblings intact and stores canonical Decimal
  strings.

## TDD evidence

Initial RED, before `sparse.py` existed:

```text
pytest tests/unit/test_sparse_statistics.py -k funding -q
ERROR: ModuleNotFoundError: No module named 'historian.statistics.sparse'
```

A self-review regression also ran RED before its narrow fix:

```text
pytest tests/unit/test_sparse_statistics.py \
  -k unknown_funding_schedule_without_reason -q
# 1 failed: FundingSchedule((), False, None) was rejected instead of normalizing schedule_unknown
```

Both moved to GREEN after the minimal implementation/validation changes.

## Verification

Commands ran from `historian/` against worktree source and the isolated
`historian-phase7-test-db` Timescale container on port 55437:

```text
pytest tests/unit/test_sparse_statistics.py tests/integration/test_market_statistics.py \
  -k funding -q
# 21 passed, 7 deselected

pytest tests/unit/test_sparse_statistics.py tests/unit/test_statistics_coverage.py \
  tests/unit/test_candle_statistics.py tests/integration/test_market_statistics.py \
  tests/integration/test_funding_oi_pipeline.py -q
# 100 passed

ruff format --check src/historian/statistics/sparse.py \
  tests/unit/test_sparse_statistics.py tests/integration/test_market_statistics.py
# 3 files already formatted

ruff check .
# All checks passed!

mypy src
# Success: no issues found in 76 source files
```

## Preserved work and concerns

- Only Task 6 production/tests/report hunks are staged for the Task 6 commit. Unrelated
  Task 7-8/runtime/Compose/generic-series candidate changes remain uncommitted in the worktree.
- Worktree-local `uv run` still cannot remove its generated `.venv/lib64` entry (`Access denied`),
  matching the Task 5 environment issue. Verification used the main repository virtual
  environment with the worktree `src` on `PYTHONPATH`.
- Full-tree `ruff format --check .` reports 17 pre-existing protected/candidate files with
  line-ending/style drift. Task 6 files pass scoped format verification; full-tree Ruff lint and
  mypy pass. Those unrelated files were intentionally not reformatted.
- The Task 8 coordinator must represent an enabled-market feed-disabled decision with an explicit
  unknown `FundingSchedule` reason of `feed_disabled`; spot remains represented by
  `NamespaceBuildContext.applicable=False`.
