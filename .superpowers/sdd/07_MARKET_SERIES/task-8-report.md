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

The existing runtime class retains its `Phase6TradeRuntime` name for API compatibility. Feed enablement is currently resolved per market type from the configured provider set; deployments with multiple providers that disagree on the enabled feeds for the same market need instrument-specific configuration mapping before use.
