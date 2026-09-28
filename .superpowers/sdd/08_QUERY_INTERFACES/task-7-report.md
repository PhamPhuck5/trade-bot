# Phase 08 Task 7 implementation report

## Scope

- Added the nine Phase-08 MCP market/data tools and registered the exact eleven-tool capability list with the two existing system tools.
- Added inferred typed input/output schemas and read-only, non-destructive, idempotent, closed-world annotations to every Phase-08 tool.
- Extended `MCPApplicationContext` with the exact `MarketDataService` object used by the REST dependency.
- Kept tool handlers transport-only: each constructs one locked query command and invokes one facade method; no repository, pool, SQL, filesystem, global app, export, snapshot, comparison, or trading-advice path was added.
- Mapped all `HistorianError` failures, including command-construction validation, to compact public JSON in `ToolError` without retaining an exception chain. Cancellation remains uncaught.

## TDD evidence

- Initial discovery/composition tests failed because the context had no query facade, only two tools were registered, and the app exposed no MCP context identity.
- The first official-client tests failed until structured tools and safe `ToolError` mapping were implemented.
- A dedicated RED case showed that `TimeRange` validation happened before the original error wrapper and leaked into the SDK's generic unexpected-tool path. The wrapper now invokes a callable inside the `HistorianError` boundary, and the service is not called for an invalid command.

## Verification

- `python -m pytest tests/integration/test_mcp_mount.py -k "tools or schema" -q` — `1 passed`.
- `python -m pytest tests/integration/test_transport_parity.py -k mcp -q` — `3 passed`.
- MCP/lifespan regression group — `10 passed, 1 skipped` without the DB environment.
- `TEST_DATABASE_URL=postgresql://...@127.0.0.1:55437/historian_phase7_test python -m pytest -q` — `772 passed in 71.90s`.
- `python -m ruff format --check .` — `159 files already formatted`.
- `python -m ruff check .` — `All checks passed`.
- `python -m mypy src` — `Success: no issues found in 90 source files`.

## Notes

- MCP SDK 2.2.0 adds its standard `Error executing tool <name>: ` framing before the `ToolError` message. The message payload itself is the compact `PublicErrorEnvelope` JSON required by the contract; parity tests parse that JSON and assert secrets/native exception text are absent.
- `tests/integration/test_mcp_protocol.py` required a narrow Phase-04 regression update because its old exact-two-tool assertion and two-field context construction became invalid once Phase 08 registered eleven tools.
- No plan/document file or unrelated dirty user file was modified or staged.

## Review round 1

- Centralized public symbol normalization in the domain query contract. `MarketKey`, `LatestPricesQuery`, and `InstrumentListQuery` now all reject comma-encoded symbol lists with the same sanitized `invalid_request` error while preserving uppercase normalization, latest-request order, and instrument-list sort/deduplication.
- Kept the REST boundary guard as harmless defense in depth; the shared domain is now authoritative for both transports and every series command through `MarketKey`.
- Added RED-to-GREEN unit coverage plus official MCP-client regressions for instrument, latest-price, and trade inputs. All three reject before facade invocation and reveal neither rejected symbols nor internal exceptions. Added the matching REST series regression.
- Review-focused verification: `125 passed, 4 skipped` across cursor, REST, MCP mount/protocol, and transport tests before the fresh full gate.
- Fresh full gate: DB-backed suite `779 passed in 89.69s`; Ruff format/check and strict mypy all clean (`90` source files).
