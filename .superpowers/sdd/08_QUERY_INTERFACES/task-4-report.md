# Task 4 report — instruments, latest price, freshness and durable gaps

## Scope delivered

- Added `MarketQueryService.get_instruments` with normalized-filter fingerprinting,
  database-time cutoff, public natural-key keyset pagination and metadata-only output.
- Added atomic, request-ordered `get_latest_prices` backed only by retained aggTrade data.
  Unknown instruments, non-current streams, missing retention state and missing retained trades
  use the locked stable errors; future source time is age zero with `source_time_ahead`.
- Added `check_data_freshness` using one immutable readiness snapshot and DB `as_of`; output is
  restricted to the resolved instrument and strips provider/stream/component identity.
- Added `find_data_gaps` with exact overlap predicates, normalized filters, `(gap_start,id)`
  keyset pagination and no duplication into `meta.gaps`.
- Adjusted instrument cutoff SQL from `< cutoff` to `<= cutoff`, matching the contract that only
  rows created *after* the first-page cutoff are excluded.
- Kept the existing Phase-03 `ReadinessRegistry.stream_snapshots` implementation; added coverage
  proving sorted output and detachment from later registry updates.

## TDD evidence

- Initial focused RED: 10 service tests failed with the expected missing-method errors for
  instruments/latest/freshness/gaps; the readiness snapshot regression already passed because
  Task 3 had introduced the required immutable snapshot primitive.
- Focused GREEN:
  `python -m pytest tests/integration/test_query_interfaces.py -k "instrument or latest or freshness or gap" -q`
  → 11 passed, 11 deselected.
- Repository integration:
  `python -m pytest tests/integration/test_query_repositories.py -q`
  → 5 passed against TimescaleDB on the configured Phase-07 test DSN.
- Readiness unit:
  `python -m pytest tests/unit/test_readiness.py -q`
  → 4 passed.

## Full verification

- `python -m pytest tests/unit tests/integration -q` → 686 passed.
- `python -m ruff format --check .` → 147 files already formatted.
- `python -m ruff check .` → all checks passed.
- `python -m mypy src` → success, 80 source files.
- `git diff --check` → clean.

## Contract/privacy notes

- Latest price never reads candles and never returns a partial member set.
- Instrument cursors contain only the natural public tuple; gap cursors contain the public gap
  UUID and start time. Resolved instrument IDs occur only inside the hashed query fingerprint.
- Public freshness rows contain no provider ID, stream key or component state; unknown runtime
  reason text is reduced to `diagnostic_redacted`.
- Dedicated gap pages return resolved rows when statuses are unfiltered, while series metadata
  continues to expose active gaps only.

## Concerns

- None blocking. The production `stream_snapshots` method predated this task, so Task 4 adds its
  contract test rather than rewriting already-correct Phase-03/Task-03 code.

## Review fix round 1

- Added equality assertions for the complete `source_semantics` mappings of instruments,
  freshness and durable gaps.
- RED: all three assertions failed because the facade emitted substitute/ad-hoc descriptor keys.
- Replaced them with the exact plan mappings:
  - instruments: `raw_exchange_metadata_included=false`, natural-key sort;
  - freshness: `runtime_registry=true`, `internal_stream_keys_included=false`;
  - gaps: `durable_gap_rows=true`, `synthetic_gaps_in_meta=true`, gap keyset sort.
- Focused GREEN: 3 regression tests passed; the full Task-4 selection passed 11 tests.
- Reproduced RED with `uv run pytest ... -k '<three descriptor regression tests>' -q`: all three
  failed on the exact mapping equality assertions before the facade correction.
- Final focused GREEN: `uv run pytest tests/integration/test_query_interfaces.py -k "instrument or latest or freshness or gap" -q`
  -> 11 passed, 11 deselected.
- Final suite: `uv run pytest tests/unit tests/integration -q` -> 558 passed, 128 skipped.
- Final quality checks: `uv run ruff format --check .` (147 files formatted),
  `uv run ruff check .` (clean), and `uv run mypy src` (80 source files, clean).
