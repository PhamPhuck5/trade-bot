# Historian documentation

`Taget.md` is the architecture source of truth. Phase 11 extends the accepted Phase 10 baseline with a versioned training-data lifecycle; it does not replace the database, query, or export invariants from earlier phases.

## Current packets

| Phase | Packet | Gate |
|---|---|---|
| 10 | [Operational conformance and MVP acceptance](./10_OPERATIONS_SOAK_HANDOFF.md) | Deterministic operational evidence accepted |
| 11 | [Training-data lifecycle](./11_TRAINING_DATA_LIFECYCLE.md) | Training runtime, static profile export, derived 5m/15m parity, and full verification pass |

The detailed Phase 11 semantics are recorded in [the design](./11_TRAINING_DATA_LIFECYCLE_DESIGN.md), [the public contract](./PUBLIC_CONTRACT.md), and [the dataset contract](./DATASET_CONTRACT.md).

## Phase 11 operator handoff

- Start the training deployment with `HISTORIAN_RUNTIME_PROFILE=training_v1`. The live-feed policy is applied at the lifespan build boundary even for a custom provider composition, while archive/background jobs retain the original configuration. `/health/data` reports the raw collector as `intentionally_disabled`; this policy state must not be counted as a worker failure.
- Treat `lifecycle.static_cutoff_status=unavailable` and issue `static_cutoff_unavailable` as a degraded export-readiness signal. The service clears prior cutoff values on a failed refresh rather than exposing them as current.
- Set `AI_PROJECT_DATA_ROOT` to the durable host root (default `D:/AIproject`). Compose mounts PostgreSQL, archive workspace, and completed exports below this root. Container-local paths are not the system of record.
- Request the canonical job through REST `POST /v1/datasets/exports/profiles/training-full-v1` or MCP `request_training_export_profile`. Keep the returned export UUID and verify manifest/artifact SHA-256 values before Phase 3.5 consumes it.
- Keep completed output until Phase 3.5 records a successful receipt. Cleanup is explicit and only then removes generated files; Historian never relies on a callback from predictEngine.
- REST/MCP candle queries allow 60/300/900 seconds. Only 60 is stored and exportable; 300/900 are query-time `derived_1m` results.

## Phase 11 invariants

- `normal` retains the existing live aggTrade/raw-retention behavior. `training_v1` disables live aggTrade persistence and raw retention while preserving archive processing and statistics production.
- `training_full_v1` expands deterministically to candle 60s, statistics `PT1M` schema 1, funding, OI 60s, and OI 300s per configured USD-M perpetual instrument.
- The default BTCUSDT/ETHUSDT/SOLUSDT profile has exactly 15 selections under one static-cutoff snapshot and one repeatable-read export job.
- Request/manifest version 2 includes lifecycle metadata. Durable version-1 export records remain readable.
- Static is a derived predicate for a logical series identity. Gap, coverage, workflow, and retention state remain separate concepts.

## Verification

Run from the Historian package root:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check src tests
.\.venv\Scripts\python.exe -m mypy src
```

Database-backed tests require the configured PostgreSQL 17/TimescaleDB test URL. Live deployment/soak evidence is recorded separately from unit and fake-runtime acceptance.
