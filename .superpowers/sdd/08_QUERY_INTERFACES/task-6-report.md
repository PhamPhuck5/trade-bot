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
- The default application facade borrows the lifespan-owned database pool through `_ApplicationDatabase`. Its stream-binding map is currently empty because the existing provider lifecycle exposes no immutable resolved-binding snapshot at application-composition time; custom compositions can inject a fully configured facade through `create_app(market_data_service=...)`. Phase 08 final composition must wire the startup-resolved binding snapshot before claiming production freshness/latest-unavailable parity.
- No plan/document file or unrelated dirty user file was modified or staged.
