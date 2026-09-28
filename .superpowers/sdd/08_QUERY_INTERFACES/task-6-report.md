# Phase 08 Task 6 implementation report

## Scope

- Added the exact nine authenticated `GET /v1` market/data endpoints with fixed public response models.
- Added strict query-parameter models that normalize public identity, preserve repeated list keys, reject extra aliases, naive/non-UTC ranges, invalid positive values, request bodies, and duplicate scalar keys.
- Kept handlers thin: every route constructs one locked domain command and awaits one `MarketDataService` method.
- Added normalized public error handling for request validation, domain errors, unexpected exceptions, authentication, and readiness; only `historian_not_ready` emits `Retry-After: 5`.
- Mounted `/v1` before `/mcp`, retained the public `/health/data` route, and stored the single application-composed facade in `app.state.market_data_service` for Phase 08 Task 7 reuse.

## TDD evidence

- Initial focused run failed because `create_app` had no `market_data_service` composition hook and no `/v1` routes.
- A dedicated RED case proved FastAPI otherwise accepts duplicate scalar query keys by silently selecting one value; the router gate now rejects them while allowing repeated list keys only at their documented endpoints.
- Focused route tests cover exact discovery, all nine facade calls, repeated keys, canonical normalization, auth-before-readiness, normalized validation, no GET bodies, and sanitized domain/unexpected errors.

## Verification

- `python -m pytest tests/integration/test_query_interfaces.py -q` — `50 passed`.
- `python -m pytest tests/integration/test_query_interfaces.py tests/integration/test_runtime_gates.py tests/integration/test_mcp_auth_readiness.py -q` — `61 passed`.
- `TEST_DATABASE_URL=postgresql://...@127.0.0.1:55437/historian_phase7_test python -m pytest tests -q` — `755 passed in 106.43s`.
- `python -m ruff format --check .` — `155 files already formatted`.
- `python -m ruff check .` — `All checks passed`.
- `python -m mypy src` — `Success: no issues found in 87 source files`.

## Notes for Task 7

- `app.state.market_data_service` is the authoritative shared facade object; MCP composition should inject that exact object.
- REST routes and modules below `historian.api` import neither SQL nor repositories.
- Existing auth comparison remains `secrets.compare_digest`; error-envelope normalization did not change gate ordering.
- The default application facade borrows the lifespan-owned database pool through `_ApplicationDatabase` and reads the application-scoped `ResolvedBindingCatalog`; Task 7 must inject this exact facade object into MCP rather than construct another query stack.
- No plan/document file or unrelated dirty user file was modified or staged.

## Review round 1

- Added an application-scoped `ResolvedBindingCatalog`. Lifespan configures its complete expected provider/stream set; each live provider publishes resolved `StreamBinding` values before catch-up can mark streams current. Partial provider publications remain invisible, the complete snapshot is atomically swapped as a read-only mapping, and reconnects may only republish the identical provider snapshot.
- The default `MarketQueryService` now observes that catalog instead of permanently copying `{}`. A DB-backed default-`create_app` lifecycle test proves readiness follows publication, freshness exposes the configured feed, and a series request reaches the real repository through the lifespan-owned pool.
- Rejected comma-containing individual `symbol` values for instrument/latest queries; repeated `symbol` keys remain the only list encoding.
- Replaced framing-header inference with streaming inspection of actual ASGI body chunks. A low-level no-framing ASGI regression proves a non-empty GET body is rejected before the facade.
- Expanded REST boundary coverage for database unavailable, exact decimal/time JSON, next cursor, partial raw EOL, fully EOL range, unsupported capability before repository access, latest not-found/unavailable, and response-size enforcement.
- Review verification: focused query-interface suite `61 passed`; focused query/lifecycle/startup suite `73 passed`; full DB-backed suite `766 passed in 79.60s`; Ruff format/check and strict mypy all clean (`88` source files).

## Review round 2

- Moved canonical binding resolution ahead of provider live-session startup. Every runtime now resolves its immutable `(stream_key, instrument_id, market, symbol, feed)` topology first; the coordinator publishes all configured provider snapshots atomically before it evaluates readiness or starts live/catch-up loops.
- Binance caches its one resolved binding tuple and reuses it for every live reconnect. Live sessions still republish through the catalog as an identity check, so a changed instrument ID/topology requires a process restart rather than mutating query state.
- Added a DB-backed lifecycle regression with one required current provider and one optional provider whose live session always fails. The app becomes ready from the required stream while `/v1/data/freshness` still returns both configured bindings and reports the optional candle feed as non-current with `provider_unavailable`.
- Review-round verification: focused query/lifecycle/startup suite `71 passed`; full DB-backed suite `767 passed in 69.79s`; Ruff format/check and strict mypy remain clean (`88` source files).

## Review round 3

- Moved canonical binding resolution into each provider's existing retry/backoff loop. A transient metadata-resolution failure now marks only that provider unavailable and cannot terminate the critical startup coordinator or prevent independent required providers from reaching readiness.
- Changed `ResolvedBindingCatalog` publication from an all-provider barrier to monotonic provider additions. Each provider must still publish its entire configured key set in one call; accepted provider snapshots are immutable, cannot be removed or rebound, and produce a new read-only aggregate snapshot atomically. Identical live-session republishes remain no-ops.
- Added a DB-backed lifecycle regression where required trade ingestion becomes ready and serves a real repository query while optional metadata resolution is failing. The optional binding is absent until canonical resolution recovers, then appears in the same shared `MarketDataService` without restart. Expanded the catalog regression to reject partial provider publication and verify atomic immutable additions.
- Review-round verification: focused query/lifecycle/startup suite `72 passed`; full DB-backed suite `768 passed in 65.92s`; Ruff format/check and strict mypy remain clean (`88` source files).
