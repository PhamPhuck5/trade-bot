# Phase 08 Task 5 implementation report

## Scope

- Added explicit public Pydantic records/envelopes and canonical page/error serialization.
- Added fixed-microsecond UTC `Z` timestamps, scale-preserving Decimal strings, recursive float rejection, deterministic unordered-map/reason-code ordering, and chronological record-order preservation.
- Added immutable allowlisted domain-error details, stable HTTP status metadata, sanitized unexpected-error correlation IDs, and UTF-8 response-size enforcement.
- Added the nine-method `MarketDataService` facade over `MarketQueryService`; every method serializes with its fixed public record model and enforces the configured cap before returning.

## TDD evidence

- Initial focused run failed during collection because `MarketDataService` and `historian.services.serialization` did not exist.
- After the initial implementation, focused tests exposed nested dataclass serialization as an invariant error; recursive dataclass handling was added and the suite passed.
- A later RED test proved `HistorianError.details` was mutable; the implementation now stores details in `MappingProxyType` and rechecks the class allowlist during serialization.

## Verification

- `python -m pytest tests/unit/test_public_serialization.py -q` — `41 passed`.
- `TEST_DATABASE_URL=postgresql://...@127.0.0.1:55437/historian_phase7_test python -m pytest tests -q` — `727 passed in 85.87s`.
- `python -m ruff format --check .` — `149 files already formatted`.
- `python -m ruff check .` — `All checks passed`.
- `python -m mypy src` — `Success: no issues found in 81 source files`.

## Notes for Tasks 6–7

- REST can use `HistorianError.http_status` and `serialize_error` directly.
- Unexpected REST failures can call `serialize_unexpected_error`; it logs only a generated correlation ID and exception type, never the native message.
- `MarketDataService` accepts `max_response_bytes`; application composition should pass `settings.query_max_response_bytes` so REST and MCP share the same configured cap.
- No plan/document file or unrelated dirty user file was modified or staged.
