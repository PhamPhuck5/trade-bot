# Task 5 report - verified archive ledger and cold processing

Implemented the locked archive registration, claim, commit-result and repository interfaces plus `ArchiveWorker.run_once(now)`.

- PostgreSQL claims use short transactions and `FOR UPDATE SKIP LOCKED`; guarded verification, processing, progress, completion, retry, stale and abandoned-claim recovery transitions persist sanitized errors and deterministic retry state.
- The cold worker streams canonical parser rows through fixed-memory ordered reducers, caps namespace batches at 500, commits namespace replacements and exclusive ledger progress together, and never inserts archive rows into `market_trades`.
- Retention filtering excludes expired buckets. Checksum repair replaces counters rather than adding them; expansion writes missing retained namespaces without recomputing unchanged persisted namespaces.
- Cross-source long parents publish only after full aligned coverage exists. Component files are processed serially; coverage records ordered archive IDs and the SHA-256 of ordered component checksums. Partial parent state is never persisted, including when P1D is EOL.
- Verified current ZIP cleanup follows successful completion; deterministic retry/cancellation cleanup uses the downloader's lifecycle. Added the database-backed planning snapshot adapter for checksum/output completeness.

TDD evidence:

- Initial RED: missing archive worker module caused the planned focused import failure.
- Schema-version RED: configured version 2 incorrectly persisted version 1; propagation fixed it.
- Bounded-memory RED: a 20,000-row bucket peaked at 3,229,186 bytes; the ordered native-range accumulator removed source-row-proportional state.
- Cross-source RED: a complete weekly parent spanning January/February was absent; serial verified component reduction fixed it.
- Expansion RED: stale completed progress rejected a rebuilding batch; resetting reopened progress and skipping unchanged namespaces fixed it.

Verification (from `historian/`, database URL set without exposing credentials):

- `uv run pytest tests/integration/test_trade_pipeline.py -k archive -q` -> 6 passed.
- `uv run pytest -q` -> 310 passed in 37.88 seconds.
- `uv run ruff check src tests` -> all checks passed.
- `uv run ruff format --check` on all five touched Python files -> already formatted.
- `uv run mypy src/historian tests/integration/test_trade_pipeline.py` -> no issues in 54 source files.

No migrations, Docker files, or specification documents were edited.
