# Phase 07 Task 8 report

Accepted base: `a4ee11b`.

## Result

- Registered the real trade, candle, funding and open-interest pipelines; Binance uses WebSocket for trades/candles and `BinancePollingSource` for funding/OI. The archive job runs the trade and candle workers once each.
- Added `MarketStatisticsCoordinator` to replay checkpoint dirty ranges from retained raw rows, write candle/funding/OI namespaces over exact affected buckets and ancestors, then clear only a committed generation. Spot and disabled USD-M sparse namespaces receive terminal unavailable coverage. The repository's four-key rule controls `is_final`.
- Retention expansion rebuilds the three retained raw namespaces for each EOL duration before the existing atomic four-key boundary check lowers `eol_through`. Routine recomputation skips EOL buckets.
- Hot gaps are checked against configured stream freshness; old archive/history gaps affect data health without blocking hot readiness.

## Verification

Run from `historian/` with an isolated local PostgreSQL fixture and injected/fake outbound transports. `TEST_DATABASE_URL` pointed to the isolated test container. No live Binance requests were made.

| Command | Exit | Result |
| --- | ---: | --- |
| Phase-07 six-file unit `pytest -q` command from Task 8 | 0 | 148 passed |
| Phase-07 four-file integration `pytest -q` command from Task 8 | 0 | 42 passed |
| `uv run ruff format --check .` | 0 | 134 files formatted |
| `uv run ruff check .` | 0 | All checks passed |
| `uv run mypy src` | 0 | 74 source files checked |
| `uv run pytest tests/integration/test_statistics_eol.py tests/unit/test_phase7_composition.py -q` | 0 | 10 passed before the final OI history test addition |
| `uv run pytest tests/unit/test_phase6_composition.py tests/integration/test_phase6_lifespan.py tests/integration/test_runtime_gates.py -q` | 0 | 11 passed |

The new database fixtures use 2024-01-01 for retention expansion and 2026-01-01 for dirty replay, concurrent overlap, four-key completion and OI provider-history unavailability. The previously rejected generic market-series task/repository/reducer and their generic tests were removed. Formatting was applied to six existing Phase-07 files to satisfy the repository-wide format gate.

## Limits

The existing runtime class retains its `Phase6TradeRuntime` name for API compatibility.

## Focused follow-up

- Dirty checkpoint JSON now journals each append by generation. The clear transaction removes the processed snapshot after committed writes and preserves a concurrent suffix, overlap, or same-range append without replaying already committed output.
- Ancestors fold complete child sets through the accepted candle/funding/OI accumulators. Incomplete child sets rebuild from retained raw rows. Namespace frontiers come from durable raw/query progress, so an old-minute correction retains settled parent finality.
- Enabled feeds are keyed by provider, market and symbol, then combined by instrument for uniform statistics. Candle-only instruments enter archive planning and dirty statistics reconciliation.
- Follow-up verification from `historian/` against the same isolated local PostgreSQL fixture: Phase-07 unit 148 passed; Phase-07 integration 45 passed; Ruff format/check and mypy (74 source files) exited 0. The focused coordinator/candle/EOL/composition subset passed 38 tests.

## Final cross-task fix wave

- OI PT1M uses the containing five-minute slot end as its durable query cutoff. A closed slot terminalizes all five minute rows; the current slot remains provisional.
- OI as-of selects the canonical winner in the prior slot using source priority before carrying it into later minutes.
- Parent folds compute OI expected counts from complete five-minute slots and derive field availability from folded features. Nullable candle fields therefore remain unavailable if any observed child is incomplete.
- Candle-only archive planning passes an optional trade planner to retention expansion, so archive planning and the rebuild pass both run.
- Focused regressions cover these four blockers. From `historian/`, the expanded Phase-07 unit/composition gate passed 156 tests; the exact Phase-07 integration gate passed 45 tests against the isolated PostgreSQL fixture; additional EOL/lifespan/runtime gate passed 19 tests. Ruff check and format check passed; mypy checked 74 source files with no issues.

## Final verification alignment

- Updated the ingestion foundation test to assert that Binance runtime construction accepts a funding polling requirement and opens no source sessions during construction.
- Final worktree verification from `historian/` with the isolated PostgreSQL fixture: focused regression 1 passed; full suite 555 passed; Ruff check and format check passed for the touched test file.
