# Phase 08 Task 8 report — transport parity and acceptance

## Scope and result

- Added end-to-end success parity for all nine REST/MCP data-operation pairs, plus explicit
  equal-time two-page trade and valid empty trade parity. One shared
  facade instance returns a deterministic typed dataset containing Decimal strings, UTC
  timestamps, nullable fields, partial coverage, durable gap metadata, retention metadata,
  source semantics and a cursor. REST JSON and MCP `structured_content` are compared in full.
- Added domain error parity for invalid request/cursor, all four unsupported capabilities,
  retention cursor expiry, unknown instrument, latest unavailable/not-found, full EOL,
  database outage and response-size overflow. HTTP status remains transport-specific while
  the complete safe error envelope is equal.
- A RED acceptance test exposed one production defect: unexpected MCP tool failures were
  delegated to the SDK's generic text error instead of the public structured `internal_error`
  envelope. `historian.mcp.tools.market._execute_query` now serializes ordinary unexpected
  `Exception` values through the same safe serializer as REST. It intentionally does not catch
  `BaseException`, so `asyncio.CancelledError` still propagates.
- Added exact-semantics acceptance through REST and the official MCP client: disabled capabilities
  fail before repository access, candle-only latest never falls back, unaligned `[start,end)`
  membership uses each series' timestamp unchanged, and empty trade/funding ranges remain complete
  pages. Missing/wrong auth and valid-but-unready requests do not invoke the service/facade.
- Added a real Timescale acceptance test for 20 concurrent REST reads through
  `MarketDataService`/`MarketQueryService`/`QueryRepository` with a pool capped at ten, cancellation
  of a checked-out repository read, pool return/idle state and before/after row-count plus digest
  snapshots over all 15 migration tables (metadata, checkpoints, gaps, archive/import, retention,
  exports/artifacts, market series, and migration state).
- Added lifecycle regressions for two fresh MCP instances with exactly eleven unique tools,
  single-use session-manager startup, pool close waiting for an active read, and bounded real app
  shutdown with active REST and official MCP queries. The stuck REST case reaches the configured
  one-second deadline, terminates its checked-out pool connection, leaves no request/supervisor
  task behind, and emits only a sanitized timeout event; MCP shutdown also completes within the
  same configured deadline. One absolute deadline now bounds supervisor stop, individually invoked
  LIFO runtime/MCP `__aexit__` callbacks, and database close. Each exit receives the active
  exception triple and retains standard exception replacement/suppression behavior. Regression
  cases cover two consecutive exits that hang or exceed the deadline: each is canceled in the
  original task, later exits still run in order, sanitized timeout evidence is logged, and the DB
  pool close is attempted with the exhausted remaining budget. Outer cancellation is re-raised
  when unsuppressed, and startup-enter failure still unwinds contexts already entered.
- Added a full offline ASGI smoke with a current fake provider, migration/startup/readiness,
  authenticated REST trade/statistics queries, MCP discovery and equivalent calls, unsupported
  resolution, signed-cursor tamper, retention movement expiry, candle non-fallback for latest,
  readiness loss, bounded shutdown and secret-free logs.

## Verification evidence

Environment:

- Python: `uv run --offline`, Python 3.13.5.
- Database image/container:
  `timescale/timescaledb-ha:pg17.10-ts2.29.2-all`, container
  `historian-phase7-test-db`, host port `55437`.
- Test DSN: local isolated test database at port `55437`; no outbound network used.
- MCP package: exact version `2.2.0`.

Commands executed from `historian/`, all exit code 0. Each pytest command ran with
`TEST_DATABASE_URL=postgresql://historian:phase7-test-only@127.0.0.1:55437/historian_phase7_test`
and `uv run --offline`:

1. Focused changed acceptance files:
   `uv run --offline pytest tests/integration/test_transport_parity.py tests/integration/test_query_interfaces.py tests/integration/test_mcp_auth_readiness.py tests/integration/test_lifespan.py -q`
   — 114 passed.
2. Phase-08 unit gate:
   `uv run --offline pytest tests/unit/test_cursor.py tests/unit/test_query_coverage.py tests/unit/test_public_serialization.py tests/unit/test_settings.py -q`
   — 139 passed.
3. Query repository/plan/interface/parity gate:
   `uv run --offline pytest tests/integration/test_query_repositories.py tests/integration/test_query_plans.py tests/integration/test_query_interfaces.py tests/integration/test_transport_parity.py -q`
   — 110 passed.
4. MCP/auth/lifecycle gate:
   `uv run --offline pytest tests/integration/test_mcp_mount.py tests/integration/test_mcp_auth_readiness.py tests/integration/test_mcp_protocol.py tests/integration/test_lifespan.py tests/integration/test_startup_lifecycle.py -q`
   — 27 passed.
   The plan's `test_mcp_lifespan.py` does not exist; its lifecycle checks are covered by
   `test_lifespan.py`, `test_mcp_protocol.py` and `test_startup_lifecycle.py` in this gate.
5. Full historian suite (fresh final run):
   `uv run --offline pytest -q` — 820 passed in 90.69 seconds.
6. `uv run --offline ruff format --check .` — 159 files already formatted.
7. `uv run --offline ruff check .` — all checks passed.
8. `uv run --offline mypy src` — no issues in 90 source files.

The pytest suite used only the local PostgreSQL container, fake providers and in-process ASGI
transports; no outbound network requests were made. `uv run --offline` also prevented dependency
resolution from using the network.

## DB and index evidence

`tests/integration/test_query_plans.py` captures the exact repository SQL, verifies keyset
predicates and `LIMIT`, runs `EXPLAIN (FORMAT JSON)` with sequential scans disabled, and proves
these indexes are eligible/selected:

- `ix_trades_series`
- `ix_candles_series`
- `ix_funding_series`
- `ix_oi_series`
- `ix_statistics_series`
- `ix_ingestion_gaps_query`

The repository SQL tests also assert no `OFFSET` occurs. The concurrent/cancel test observes the
pool after work: idle size equals total size, total size is at most ten, a post-cancel `SELECT 1`
succeeds, and the mutation-count snapshot stays exactly zero.

## Cursor and semantic evidence

- Cursor tamper: one signature character is replaced; REST returns 422 `invalid_cursor`.
- Retention movement: page one signs the original effective start, then
  `raw_trade_retention_state.retained_from` advances beyond it; continuation returns 410
  `cursor_expired_by_retention` before another series read.
- Existing cursor unit fixtures cover canonical payload, HMAC, rotation, fingerprint and tuple
  bounds; same-time native-ID keyset behavior remains covered by repository tests.
- Latest-price smoke seeds a closed candle with price 999, deletes all retained aggTrades, and
  receives 404 `latest_price_not_found`; the candle is never substituted.
- Unsupported OI resolution 30 returns `unsupported_resolution` before a series read.
- All successful parity pages state `snapshot_consistency=bounded_event_time`.

## MCP discovery evidence

Exactly eleven tools are discovered, once per fresh server:

`server_info`, `server_status`, `get_latest_prices`, `get_candles`, `get_trades`,
`get_funding_history`, `get_open_interest`, `get_market_statistics`, `get_instruments`,
`check_data_freshness`, `find_data_gaps`.

No export, compare, snapshot or ping tool is present. Data tools retain structured output and
closed-world, read-only, idempotent annotations from the Task-07 implementation.

## Intentional deviations

- Phase-08's planned `008_query_gap_index.sql` was already renumbered by the controller to
  forward-only `010_query_gap_index.sql` because migrations 008-009 are owned by Phase 07. Task 8
  does not alter any migration; it verifies the existing `ix_ingestion_gaps_query` through the
  query-plan gate.
- The source plan names `tests/integration/test_mcp_lifespan.py`, but that file does not exist in
  this repository. Equivalent lifecycle coverage is in `test_lifespan.py`,
  `test_mcp_protocol.py` and `test_startup_lifecycle.py`; all were run in the MCP lifecycle gate.
- Per the controller ruling and user instruction, no file under `historian/document` was edited.
  This report at `.superpowers/sdd/08_QUERY_INTERFACES/task-8-report.md` replaces the plan's
  requested update to `document/99_MODEL_HANDOFF_TEMPLATE.md`.
- The plan allows `as_of` to differ across transport calls. The deterministic parity fixture
  freezes it, so the acceptance test compares every field, which is stricter than required.

## Files changed by Task 8

- `historian/src/historian/mcp/tools/market.py` — minimal structured unexpected-error fix.
- `historian/src/historian/lifespan.py` — bounded LIFO unwind and exception-state preservation.
- `historian/tests/integration/test_transport_parity.py`
- `historian/tests/integration/test_query_interfaces.py`
- `historian/tests/integration/test_lifespan.py`
- `.superpowers/sdd/08_QUERY_INTERFACES/task-8-report.md`

User-owned dirty documentation and unrelated files were not edited or staged.

## Review round 4: preserve the complete teardown exception state

The earlier verification counts above describe the prior review revision. This follow-up
retains the single absolute shutdown deadline and exits each runtime/MCP context in the
same task that entered it, while preserving replacement exceptions across every cleanup stage.

- Replacements splice the active exception into `__context__`, retain pre-existing intermediate
  context, and guard against creating context cycles. Readiness, supervisor, runtime exits and
  database-close failures use the same operation.
- The ambient Python exception is captured with `sys.exception()` and remains fixed throughout
  unwinding. Suppression clears the logical exception, not the ambient frame. This prevents a
  later exit failure from resurrecting an already-suppressed body error.
- Each outer exit receives the current exception type, object and traceback, including a
  traceback deliberately changed by an earlier exit. The final raise restores the saved context
  so Python cannot overwrite the carefully assembled chain with the original body exception.
- Failure while publishing readiness STOPPING no longer skips `Supervisor.stop`. Runtime/MCP
  exits and the database close/terminate path still run after a cleanup failure.
- Added real-app regressions for normal-exit and body-error replacement chains, suppression
  followed by replacement, traceback mutation, readiness/supervisor/database failures,
  replacement of cancellation, and startup-enter failure with or without a second cleanup
  failure. Existing multi-stuck-exit, active REST/MCP request, DB termination, and unsuppressed
  cancellation tests continue to pass.

RED/GREEN evidence from this revision:

1. `suppress_then_replace` failed because the new error still referenced the suppressed body;
   it passes with the fixed ambient context and suppression handling.
2. Readiness STOPPING failure left one supervised task alive; it passes with independent
   supervisor cleanup.
3. `traceback_change` failed because an outer exit received the stale traceback; it passes
   after refreshing the triple before every exit.

Final verification, exit code 0 for every command, from `historian/` with the same isolated
Timescale test DB on port 55437:

- `uv run --offline pytest -q` — **831 passed in 97.74 seconds**. This final run includes all
  Phase-08 unit, query/index/transport, MCP/auth, lifespan/startup gates and Phase-01–07
  regressions after the last code change.
- Earlier focused gates in this revision: Phase-08 units **139 passed**; combined query,
  transport, MCP/auth and lifespan/startup gates **147 passed** before adding the final
  traceback regression; that additional regression passed separately and in the final suite.
- `uv run --offline ruff format --check .` — 159 files already formatted.
- `uv run --offline ruff check .` — all checks passed.
- `uv run --offline mypy src` — no issues in 90 source files.
- `git diff --check -- historian/src/historian/lifespan.py historian/tests/integration/test_lifespan.py`
  — clean.

Intentional semantic details relative to CPython 3.13 `AsyncExitStack`: the same ambient-context
splice and final-raise preservation are used, but when there is no ambient exception we still
link successive cleanup failures instead of discarding the previous one. A cycle guard also
avoids introducing a loop if an exit reuses an exception already in the chain. Deadline-owned
timeouts remain sanitized log events, as in the prior accepted revision; ordinary replacement
errors and unsuppressed external cancellation continue to propagate.

## Fresh completion verification — 2026-09-28

Executed on branch `feature/phase-08-query-interfaces-main` with the same local TimescaleDB DSN;
all commands exited 0:

- Phase-08 unit gate: **139 passed**.
- Query repository/plan/interface/parity gate: **110 passed**.
- MCP/auth/protocol/lifespan/startup gate: **38 passed**.
- Full Historian suite: **831 passed**.
- Ruff format: **159 files already formatted**.
- Ruff lint: **all checks passed**.
- Mypy: **no issues in 90 source files**.

The only pytest warning was the environment-owned `.pytest_cache` directory being unwritable;
it did not skip or fail a test.

## Final whole-branch review fix pass — 2026-09-28

The required fresh whole-branch review found no Critical issues and four Important issues. The
single permitted fix pass resolved all four with RED-to-GREEN regressions:

- Latest-price availability is now checked for every requested aggTrade feed even when a retained
  row exists, so stale/catching-up feeds fail atomically with `latest_price_unavailable`.
- Archive-backed series consult unfinished `archive_imports` coverage scoped to the requested
  instrument, data type and range. Overlapping unfinished bootstrap work yields partial coverage
  with `archive_bootstrap_pending`; unrelated types, instruments and adjacent ranges remain
  complete.
- Runtime `query_default_limit`, `query_max_limit`, `query_max_symbols` and `cursor_max_bytes`
  are enforced by REST/MCP composition and the shared query service before repository reads or
  cursor decoding.
- A pure ASGI exception boundary now emits the sanitized `internal_error` response without
  rethrowing route exceptions to Uvicorn, preventing native exception text and tracebacks from
  reaching the server logger. Cancellation remains outside the ordinary `Exception` catch.

One review Minor is intentionally deferred: numeric Unix timestamp strings are still accepted by
the request parser even though the public contract describes RFC3339-only timestamps. Per the
execution-plan review policy, Minor findings are recorded but are not included in the Important
fix pass.

Fresh final evidence after these fixes, all exit code 0:

- Phase-08 unit gate: **139 passed**.
- Query repository/plan/interface/parity gate: **116 passed**.
- MCP/auth/protocol/lifespan/startup gate: **38 passed**.
- Full Historian regression gate: **837 passed**.
- Ruff format: **159 files already formatted**.
- Ruff lint: **all checks passed**.
- Mypy: **no issues in 90 source files**.

The only warning remained the environment-owned `.pytest_cache` permission warning; no test was
skipped or failed in the final full run.
