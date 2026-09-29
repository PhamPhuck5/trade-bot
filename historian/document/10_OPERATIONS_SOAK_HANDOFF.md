# Phase 10 Operations Soak Handoff

Date: 2026-09-29 UTC
Branch: `feature/historian-phase-10-operations-soak`
Base dependency: reviewed Phase 9 commit `716c13a`

## 1. Files created or changed

- Health projection: `src/historian/api/schemas/health.py`, health routes and runtime
  readiness/data-health models now expose versioned, aggregate, public-safe health.
- Supervision/logging: existing lifespan, supervisor and structured logging owners were
  extended for explicit retry/fatal classification, cancellation and redaction. Every
  production periodic registration receives a narrow transient classifier; no parallel
  supervisor or logger was introduced.
- Container operations: production Compose has a liveness healthcheck; the production
  image remains non-root and excludes the E2E package/control route.
- Deterministic acceptance harness: `compose.e2e.yaml` and `tests/e2e/` provide the
  isolated fake provider/runtime, safe Compose driver, locked workload and eight
  acceptance scenarios. Both published ports are loopback-only. Startup failure captures
  bounded sanitized status/log diagnostics and performs project-scoped cleanup. E2E
  tests are excluded from default pytest collection.
- Traceability: `document/MVP_ACCEPTANCE_REPORT.md` maps every `Taget.md` acceptance
  statement and every required failure class to owning-phase named tests and actual runs.
- Final owner correction: `tests/integration/test_phase6_lifespan.py` now checks the
  aggregate `issues` health contract and confirms the removed `feeds` detail is private.

## 2. Implemented contract behavior

- `/health/live`, `/health/ready` and `/health/data` return stable schemas with
  `Cache-Control: no-store`; readiness severity preserves live-vs-ready behavior and
  public payloads contain no symbols, provider payloads, paths, URLs, DSNs or secrets.
- Required retryable failures restart; unexpected failures are fatal by default;
  shutdown cancels and awaits owned tasks. Structured logs allow only bounded fields.
- Production liveness stays healthy while readiness can intentionally return 503.
- The fake provider runs only in the E2E image target. The locked workload persists
  exactly 10,000 canonical trades, 2,000 candle updates, four funding observations and
  twenty OI observations through production pipelines.
- Compose scenarios verify migrations, catch-up gates, REST/MCP parity, archive and
  statistics replacement, mixed Parquet exports, staleness recovery, restart/checkpoint
  reconciliation and SIGTERM shutdown with zero pending tasks.
- Archive acceptance uses a deterministic computed checksum and the real archive
  repository/worker. Gap resolution uses `RepairScheduler` after checkpoint/range and
  sequence verification; the harness no longer directly resolves every due gap.
- Hard resource counters are peak measurements at their owning boundaries; peak RSS is
  report-only (`143515648` bytes in the final run). The suite deadline is 15 minutes and
  failure diagnostics are bounded and redacted before safe cleanup.

## 3. Commands and actual results

- `ruff format --check .`: exit 0, 191 files already formatted.
- `ruff check .`: exit 0, all checks passed.
- `mypy src`: exit 0, no issues in 104 source files.
- Default `pytest -q` without a DB URL: exit 0, 794 passed, 177 skipped and 8 E2E
  deselected in 29.86s; no Docker or network dependency.
- Full pytest with the isolated test database: exit 0, 971 passed and 8 E2E deselected
  in 168.93s.
- Dedicated `pytest -m e2e tests/e2e/test_compose_mvp.py -q`: exit 0, 8 passed in
  488.35s.
- `docker compose --profile app config --quiet`: exit 0.
- `docker compose ls --all` and `docker volume ls`: no generated E2E project or volume
  remained; the development `historian` project and `historian_historian-db` volume
  remained intact.

## 4. Acceptance mapping

The complete nine-row requirement matrix, named owner tests, command IDs, timestamps
and the eight Compose scenarios are recorded in `MVP_ACCEPTANCE_REPORT.md`. Highlights:

- Health/privacy/supervision: C0 plus Compose scenarios 1, 2, 6 and 8.
- Metadata/checkpoint/gap identity: C1 plus restart scenario 7.
- Archive/statistics/retention/sparse semantics: C2 and C3 plus scenario 4.
- Query/auth/cursor REST-MCP parity: C4 plus scenario 3.
- Durable atomic exports and recovery: C5 plus scenarios 5 and 7.

## 5. Incomplete work, blockers and assumptions

- No incomplete Phase 10 work or acceptance blocker remains.
- `uv` was not available on PATH; all Python commands used the existing lock-resolved
  Python 3.13 virtualenv with `PYTHONPATH` pinned to this worktree.
- Windows sandbox ACLs prevented pytest from reading its own `tmp_path` directories.
  Final commands ran unchanged outside the sandbox with explicit worktree-local
  `--basetemp` paths; this was an environment deviation, not a product/test relaxation.
- Export free-space thresholds are zero only in `compose.e2e.yaml` so publication is
  deterministic across developer Docker disk sizes. Production thresholds and their
  owning Phase 9 failure tests are unchanged.
- Phase 10 intentionally does not add metrics, live Binance acceptance, Kubernetes,
  multi-instance ownership, runtime modes or new market-data capabilities.
