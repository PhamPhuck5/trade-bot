# Task 8 report

Implemented single-process Phase 6 runtime composition, independent data health, and lifecycle supervision.

- Default application composition creates real Binance REST/WebSocket factories, cached metadata bootstrap, and exactly one aggTrade pipeline. No candle/funding/OI pipeline placeholders, alternate modes, or private credential transmission were added.
- The lifespan-owned database is migrated and schema-verified before composition/provider/background I/O. Existing custom registry/composition hooks remain compatible; an injectable background-job factory supports offline lifecycle tests.
- The existing supervisor owns archive planning/import, hierarchy/provisional-minute reconciliation, raw retention, statistics EOL, metadata refresh, and durable health sampling. Named task duplication is rejected. Background exceptions degrade data health, log a stable retry code, and retry without terminating API/MCP or creating another owner. Cancellation closes source contexts and workers through the existing bounded shutdown.
- Archive planning separately schedules rolling daily and bounded calendar-month cold slices, consumes persisted checksum/output inspection, and supplies the planner/import ledger to expansion rebuilding. Existing archive workers retain durable progress and exact archive-triggered hierarchy repair.
- Readiness requires subscription, first persisted evidence, complete bounded recent catch-up, a committed watermark at or beyond its captured source frontier, freshness, and no unresolved required hot gap. Startup now rechecks the recovery window for zero-provider deployments and evaluates freshness periodically for provider deployments; Compose smoke exposed and verified the previously missing zero-provider recovery timer.
- `/health/data` preserves its existing fields and adds sanitized feed, gap, archive, EOL, and issue snapshots. Cold errors/queued bootstrap, retention blockers, expired EOL rows, and unresolved cold gaps degrade data health independently of hot readiness. Known diagnostic codes are allowlisted; URL-shaped labels, raw exception/upstream/ledger error bodies, checksums, and source URLs are excluded.
- Structured logs include captured catch-up frontiers, archive claim/commit identifiers/checkpoints, supervised worker retries, and raw-retention blocker codes. Existing REST/MCP authentication and compare-assets placeholder behavior remain unchanged.

TDD evidence: RED runs exposed absent degradation/hot-gap APIs, missing committed-frontier enforcement, missing periodic supervision/deduplication, missing lifespan job injection/runtime composition, absent durable EOL/cold-gap degradation, URL-shaped feed-label leakage, and the zero-provider recovery-window bug. Focused GREEN tests passed afterward. Existing Phase 6 archive/restart/retention tests remain in the complete acceptance suite.

Verification:
- Initial DB-enabled full suite: 342 passed in 60.20 seconds, no skips.
- Final DB-enabled full suite (`TEST_DATABASE_URL` set, `uv run pytest -q`): 345 passed in 61.70 seconds, no skips, exit 0.
- `uv run ruff format --check .`: 107 files formatted, exit 0.
- `uv run ruff check .`: exit 0.
- `uv run mypy src`: 58 source files, exit 0.
- Compose config/build/start: exit 0. In-container requests returned live=alive, ready=ready with no blockers, data=healthy. The app container was stopped afterward; the existing database/volumes were preserved.

Scope notes: Compose's existing disabled-provider configuration verifies packaged API/MCP/lifespan health only, not enabled Binance ingestion. Default Binance composition is tested offline; no external-exchange acceptance request was made. Cold planning cursors are bounded in-memory scheduling hints; committed work/checkpoints/checksum/output authority remain in the database and restart may rescan completed ledger facts. One existing statistics-EOL test string received a formatting-only change for the required repository-wide format check. No Docker, documentation, migration, or provider-example files were edited.
