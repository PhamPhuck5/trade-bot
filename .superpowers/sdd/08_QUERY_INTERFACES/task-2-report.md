# Task 2 report — indexed repositories and authoritative retention boundaries

## Scope and plan reconciliation

- Added the read-only `QueryRepository`, including canonical instrument resolution/listing,
  database clock, exact-capability market series, durable gap keysets, aggTrade-only latest
  prices, and authoritative raw/statistics retention lookups.
- Added the ingestion-gap query index and plan eligibility assertions.
- Extended retention integration coverage for multiple affected floors and transaction rollback
  after `drop_chunks` when the floor update fails.
- Updated the runtime schema version and existing schema-version assertions.
- Ruling from the controller: Phase 07 already committed migrations 008 and 009, so the planned
  `008_query_gap_index.sql` became forward-only `010_query_gap_index.sql`. Migrations 001–009
  remain byte-for-byte unchanged; the migration test applies 001–009, then 010, then reruns 010
  idempotently. The index SQL and index name remain exactly as specified.

## RED evidence

From `historian/` with
`TEST_DATABASE_URL=postgresql://historian:phase7-test-only@127.0.0.1:55437/historian_phase7_test`:

- `python -m pytest tests/integration/test_query_repositories.py
  tests/integration/test_query_plans.py tests/integration/test_migrations.py -k "query or
  migration_010" -q` failed during collection with
  `ModuleNotFoundError: historian.repositories.queries` before production implementation.

## GREEN evidence

- Focused repository/plan suite: **11 passed**.
- Migration 010 gate: **1 passed, 3 deselected**.
- Retention gate: **3 passed**.
- Unit suite: **489 passed**.
- Integration suite: **167 passed**.
- Ruff check/format on every touched Python file: clean.
- Strict mypy on `repositories/queries.py` and `db/migrations.py`: clean.

## Contract decisions and concerns

- SQL after-key predicates are omitted on page one and use strict tuple/single-time `>` on later
  pages. Tests capture the generated SQL, exact `fetch_limit`, and absence of `OFFSET`.
- Instrument resolution uses only canonical `(exchange, market_type, symbol)`; native exchange
  symbols do not alias canonical symbols. Instrument list filters are ANDed and the cutoff is
  exclusive.
- Latest price reads only retained `market_trades` in one statement. A source timestamp ahead of
  database `as_of` produces age zero; Task 4 can emit `source_time_ahead` by comparing the returned
  `price_time` with the same `as_of`.
- Missing retention rows remain `None`; neither lookup consults series minima, TTL settings, or
  Timescale chunk metadata.
- Connection loss/acquisition failures map to sanitized `DatabaseUnavailable`; schema/programming
  failures and corrupt mapped rows map to sanitized `DataInvariantError` without chained SQL or
  native error text.
- No unresolved Task 2 concern remains.

## Review fix round 1

- The initial gap EXPLAIN used a simpler lower-bound query and therefore did not prove index
  eligibility for the repository's real overlap semantics.
- RED: `python -m pytest tests/integration/test_query_plans.py -k ingestion_gaps -q` failed because
  the test query lacked `gap_start < end`, `gap_end > start`, and tuple keyset predicates.
- The gap plan case now seeds 256 durable gaps and explains the repository shape with overlap,
  snapshot cutoff, strict `(gap_start,id)` keyset, chronological order, and bound limit. It still
  checks only index-name eligibility, not costs, estimates, or a rigid plan tree.
- GREEN: `python -m pytest tests/integration/test_query_plans.py -q` — **6 passed**.
- Focused Task 2 regression suite plus migration-discovery unit test — **25 passed**.
- Ruff check/format and strict mypy for the Task 2 repository/migration sources remain clean.

## Review fix round 2

- The non-gap plan cases previously created only one row per hypertable, so disabling sequential
  scans did not represent a meaningful populated-series plan check.
- RED: `python -m pytest tests/integration/test_query_plans.py -k ix_trades_series -q` failed the
  new fixture population gate with `assert 1 >= 128`.
- The shared fixture now inserts 128 deterministic rows for trades, candles, funding, OI, and
  statistics using set-based `generate_series` statements. Trades deliberately share event time
  and differ by native aggregate ID; the single-time series use chronological minute identities.
- GREEN: all **6 query-plan tests passed** in 4.42 seconds. The focused Task 2 suite remained
  **25 passed**; Ruff check/format and strict mypy remained clean.

## Review fix round 3

- Populated fixtures alone were insufficient because the five series EXPLAIN probes still used
  abbreviated prefix queries rather than the repository's complete continuation queries.
- RED: `python -m pytest tests/integration/test_query_plans.py -k ix_trades_series -q` failed the
  new full-shape gate because the probe lacked requested-end, snapshot-cutoff, and continuation
  predicates.
- Each plan case now invokes the real `QueryRepository` method against a capture connection, then
  EXPLAINs that exact emitted SQL and bound argument tuple against TimescaleDB. Per-operation guards
  cover half-open requested end, exclusive snapshot cutoff, strict continuation keyset, interval /
  resolution / duration / schema filters, ascending order, and bound limit.
- GREEN: all **6 query-plan tests passed** in 2.48 seconds. The focused Task 2 suite remained
  **25 passed**; Ruff check/format and strict mypy remained clean.
