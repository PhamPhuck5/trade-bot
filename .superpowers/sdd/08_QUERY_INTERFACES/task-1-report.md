# Task 1 report — query domain and HMAC cursor v1

## Scope and changed files

- `historian/src/historian/domain/query.py`: frozen query commands, cursor state, coverage metadata, and result records; identity/range/page validation.
- `historian/src/historian/domain/errors.py`: stable error codes, fixed public messages, and per-error detail allowlists.
- `historian/src/historian/config.py`: exact query defaults, capability subsets, JSON-array environment parsing, and hard ceilings.
- `historian/src/historian/services/cursors.py`: canonical fingerprint, fixed UTC cursor timestamps, signed payload encoding, and strict decode gates.
- `historian/tests/unit/test_cursor.py`, `historian/tests/unit/test_settings.py`: command, settings, error, and cursor contract tests.

No repository, facade, transport, or documentation contract file was changed. The source/test baseline was carried in commit `c3acbc6`; this completion commit adds the encoder invariants, hard-cap enforcement, additional tests, and this report.

## RED evidence

All commands ran from `historian/` with `UV_PROJECT_ENVIRONMENT=.venv-phase8-run`.

- `uv run pytest tests/unit/test_cursor.py tests/unit/test_settings.py -k "validation or query_capabilities" -q`: collection failed because `historian.domain.errors` was absent.
- `uv run pytest tests/unit/test_cursor.py tests/unit/test_settings.py -q`: collection failed because `historian.services.cursors` was absent after command/settings implementation.
- `uv run pytest tests/unit/test_cursor.py -k 'inconsistent_retention_state or operation_specific' -q`: 1 failed, 1 passed; encoder accepted a retention boundary after effective start.
- `uv run pytest tests/unit/test_settings.py -k hard_ceiling -q`: 5 failed; each configured hard cap could be raised.
- `uv run pytest tests/unit/test_cursor.py -k noninteger_version -q`: 2 failed; encoder accepted boolean and float version values.

## GREEN evidence

- `uv run pytest tests/unit/test_cursor.py tests/unit/test_settings.py tests/unit/test_config.py -q`: **102 passed**.
- `uv run pytest tests/unit -q`: **465 passed**.
- `uv run ruff check` on the four touched source files and two touched test files: **All checks passed**.
- `uv run ruff format --check` on those six files: **6 files already formatted**.
- `uv run mypy` on the four touched source files: **Success: no issues found in 4 source files**.

## Assumptions and concerns

- `query_fingerprint` hashes canonical JSON shaped as `{"fields": ..., "operation": ...}`. The locked contract requires those contents and canonical ordering, but does not prescribe the wrapper key names.
- Configured hard limits may be lowered, while the public ceilings (5,000 rows, 100 symbols/gaps, 8 MiB response, 2,048-byte cursor) cannot be raised.
- Runtime retention movement belongs to the later query service. This task defines `cursor_expired_by_retention` but does not query retention state.
- No known failing checks remain within Task 1 scope.

## Review round 1 resolution

- Cursor decode now uses the locked tuple schemas and `last_time_bounds` to distinguish series, gaps, and instruments. Series `e` must be in the original range, equal `max(request.start, r)` (or request start without `r`), and no later than the last returned time. Gap and instrument cursors require null `e` and `r`; an overlapping gap may still begin before request start.
- The three numeric capability arrays validate exact `int` members before Pydantic conversion. Boolean, float, and numeric-string members fail for direct settings and JSON-array environment values.
- Unsupported-capability errors keep requested scalar keys plus `supported_interval_seconds`, `supported_resolution_seconds`, `supported_duration_codes`, or `supported_schema_versions`. Their supported values are comma-separated strings; Task 3 should emit numeric values in ascending order and durations in value order.

RED commands (from `historian/`, with `UV_PROJECT_ENVIRONMENT=.venv-phase8-run`):

- `uv run pytest tests/unit/test_cursor.py -k 'impossible_series_effective_start or retention_state_for_nonseries or unsupported_errors_keep' -q`: **9 failed, 1 passed**. The failures showed signed impossible series states and non-series retention state were accepted, and supported detail keys were dropped.
- `uv run pytest tests/unit/test_settings.py -k coercible -q`: **6 failed, 6 passed**. The failures showed Pydantic accepted coercible numeric array members.

GREEN commands after the fixes:

- `uv run pytest tests/unit/test_cursor.py tests/unit/test_settings.py tests/unit/test_config.py -q`: **126 passed**.
- `uv run pytest tests/unit -q`: **489 passed**.
- `uv run ruff check` and `uv run ruff format --check` on the four Task 1 source and two test files: **all checks passed; six files formatted**.
- `uv run mypy` on the four Task 1 source files: **no issues found**.

No additional concerns beyond the Task 3 supported-list ordering handoff above.
