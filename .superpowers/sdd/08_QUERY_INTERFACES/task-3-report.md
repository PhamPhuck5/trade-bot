# Phase 08 Task 3 implementation report

## Status

DONE

## Scope implemented

- Added authoritative raw/statistics retention clipping and synthetic EOL gaps.
- Added deterministic coverage precedence and sorted/deduplicated reason codes.
- Added the five Phase-08 market-series service methods with one shared page runner.
- Added exact capability validation before any repository access.
- Added database-time cutoff, signed keyset pagination, pinned retention decisions and current-boundary expiry.
- Added configured-feed projection, unavailable/partial semantics, active durable-gap metadata, capping and truncation.
- Added exact source-semantics descriptors for trades, candles, funding, OI and statistics.
- Added immutable readiness stream snapshots as the minimum adjacent dependency required by Task 3; Task 4 can extend its tests/projection.

## TDD evidence

### RED

Command:

```powershell
python -m pytest tests/unit/test_query_coverage.py tests/integration/test_query_interfaces.py -q
```

Observed expected collection failures:

- `ModuleNotFoundError: No module named 'historian.services.coverage'`
- `ImportError: cannot import name 'StreamStateSnapshot' from historian.runtime.readiness`

These failures proved the new tests exercised missing Task-3 production interfaces.

### GREEN

Focused Task-3 and cursor suite:

```text
69 passed in 0.53s
```

Required plan commands:

```text
tests/unit/test_query_coverage.py + tests/unit/test_cursor.py: 58 passed
tests/integration/test_query_interfaces.py -k "service or retention or pagination": 3 passed, 4 deselected
```

Full unit/integration suite after final changes:

```text
674 passed in 60.60s
```

Static checks on all Task-3 source files:

```text
ruff check: passed
ruff format --check: passed
mypy strict on coverage.py, queries.py and readiness.py: passed
```

The repository-wide `mypy src tests` command still reports hundreds of pre-existing errors across older Phase 5-7 test files; none originated in the Task-3 source files. The scoped strict source check is clean.

## Debugging note

The first broad suite exposed numeric capability details sorted lexicographically (`300,60`). Root cause was a type-cleanup helper converting values to strings before sorting. A pre-existing failing assertion reproduced it; the fix split numeric and string CSV helpers so numeric allowlists retain numeric order. The focused regression and full suite then passed.

## Decisions

- Query fingerprints contain the full original range, resolved instrument ID, exact capability filters, membership timestamp and sort definition; clipping only changes the signed effective start.
- A statistics query projects readiness across configured bindings for the resolved instrument because statistics is derived and has no standalone `FeedType`; persisted per-namespace statistics coverage remains unchanged in each row.
- Active series-gap metadata reads only `detected|queued|repairing|failed`; resolved rows remain available through the dedicated gap query in Task 4.
- `partial=true` for both partial and unavailable range coverage; pagination state remains independent.

## Files

- `historian/src/historian/services/coverage.py`
- `historian/src/historian/services/queries.py`
- `historian/src/historian/runtime/readiness.py`
- `historian/tests/unit/test_query_coverage.py`
- `historian/tests/integration/test_query_interfaces.py`
