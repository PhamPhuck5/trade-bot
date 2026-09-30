# Historian Implementation Plan

> **For agentic implementers:** REQUIRED SUB-SKILL: use `executing-plans` for one packet at a time and stop at its review checkpoint.

**Goal:** Xây Historian Python 3.13 gồm FastAPI, MCP và internal data workers trên PostgreSQL/TimescaleDB theo `../Taget.md`.

**Architecture:** Một unified Compose instance luôn chạy REST, MCP và workers; transport dùng chung service/repository. Lifespan auto-migrate, provider coordinator mở realtime rồi catch up trước readiness. Raw aggTrade chỉ hot 1–7 ngày; archives được stream thành `market_statistics`. Training export chỉ đọc DB-backed candles, funding, OI và final market statistics.

**Tech stack:** Python 3.13, FastAPI, Uvicorn, MCP Python SDK v2, asyncpg, PostgreSQL 17, TimescaleDB, PyArrow, pytest, Ruff, mypy, Docker Compose.

## Cách dùng

- Đọc `../Taget.md`, `00_ENGINEERING_CONTRACT.md`, contracts được packet dẫn và đúng một phase file.
- Thực hiện checkbox theo thứ tự test → verify failure → minimal implementation → verify pass.
- Không bắt đầu phase sau trước khi acceptance của phase hiện tại pass và reviewer duyệt.
- Mọi lệnh chạy từ repository root. Nếu repo chưa có code, phase 01 tạo `historian/pyproject.toml`; từ đó lệnh Python chạy trong `historian/`.
- Không sửa migration đã được apply; thêm migration mới.
- Commit checkpoint trong packet là khuyến nghị khi repository đã dùng Git; không tự `git init`.

## Phase index

| Phase | Packet | Depends on | Gate chính |
|---|---|---|---|
| 01 | [Package/config/Compose](./01_PACKAGE_CONFIG_DB.md) | — | Compose DB healthy, package checks pass |
| 02 | [Schema/migrations](./02_DATABASE_MIGRATIONS.md) | 01 | clean migrate + idempotent rerun + schema tests |
| 03 | [Unified ASGI startup/readiness](./03_ASGI_LIFESPAN_SUPERVISOR.md) | 02 | auto-migrate/live-first catch-up/auth gate pass |
| 04 | [MCP v2 mount/runtime](./04_MCP_MOUNT.md) | 03 | real MCP discovery/call/lifespan pass |
| 05 | [Provider/ingestion foundation](./05_INGESTION_FOUNDATION.md) | 01–04 | adapters + metadata + checkpoint/gap foundation pass |
| 06 | [Historical/realtime trade pipeline](./06_TRADE_PIPELINE.md) | 05 | rolling/cold archive + hot trades + hierarchical statistics + EOL pass |
| 07 | [Remaining market series/statistics](./07_MARKET_SERIES.md) | 06 | candles + funding/OI + unified durations pass |
| 08 | [Query/REST/MCP interfaces](./08_QUERY_INTERFACES.md) | 07 | cursor/query/transport parity pass |
| 09 | [Training exports](./09_EXPORTS.md) | 08 | finalized DB snapshot/atomic publication pass |
| 10 | [Operational conformance/MVP acceptance](./10_OPERATIONS_SOAK.md) | 01–09 | existing-owner conformance + 8 deterministic Compose scenarios + evidence report |

## Phase 11 training-data lifecycle

Phase 11 adds the versioned `normal|training_v1` composition policy. `training_v1` disables live aggTrade persistence and raw retention while preserving archive processing and statistics production. The canonical `training_full_v1` profile expands to exactly 15 selections for default BTCUSDT/ETHUSDT/SOLUSDT USD-M instruments under one static snapshot and one repeatable-read export job.

Operator handoff:

- Set `HISTORIAN_RUNTIME_PROFILE=training_v1`; `/health/data` reports `raw_trade_collector=intentionally_disabled` as policy state, not a worker failure.
- Set `AI_PROJECT_DATA_ROOT` to the durable host root (default `D:/AIproject`). Compose mounts PostgreSQL, archive workspace and completed exports below it.
- Request REST `POST /v1/datasets/exports/profiles/training-full-v1` or MCP `request_training_export_profile`, then verify manifest/artifact SHA-256 before Phase 3.5 consumes the output.
- Retain completed output until Phase 3.5 records a successful receipt. Cleanup is explicit; Historian does not rely on a predictEngine callback.
- REST/MCP candle queries accept 60/300/900 seconds. Only 60 is stored/exported; 300/900 are query-time `derived_1m` results.

See [the Phase 11 plan](./11_TRAINING_DATA_LIFECYCLE.md), [design](./11_TRAINING_DATA_LIFECYCLE_DESIGN.md), [public contract](./PUBLIC_CONTRACT.md), and [dataset contract](./DATASET_CONTRACT.md).

## Global verification after every packet

```powershell
uv run ruff format --check .
uv run ruff check .
uv run mypy src
uv run pytest -q
```

Packet có DB/protocol phải chạy thêm test integration được nêu trong packet. Ghi command, exit code và test count vào handoff theo `99_MODEL_HANDOFF_TEMPLATE.md`.

## Cross-document invariants

- `Taget.md` là chính; `TARGET.md` chỉ redirect.
- Không `instrument_versions`, `latest_market_state`, `trade_rollup_*`, Timescale CAGG hoặc raw-trade bootstrap 2020.
- Có `instrument_metadata_observations`, `market_statistics`, `raw_trade_retention_state`, `dataset_exports`, `dataset_artifacts`.
- Single-instance unified MVP dùng versioned composition policy `normal|training_v1`; đây không phải multi-worker ownership hoặc split deployment. Multi-worker ownership chỉ ở `../backlog_document/README.md`.
- Provider config là strict versioned JSON: adapter = code driver, provider = configured exchange/environment/failure domain, một provider có nhiều markets; adapter capability quyết định live/recent/archive/metadata support.
- Week bắt đầu Monday UTC; raw trade retention target mặc định 3 ngày, config 1–7. Statistics retention mặc định tắt; production profile khuyến nghị PT1M 90 ngày, PT1H 730 ngày, P1D+ vô hạn.
- Statistics hierarchy là `PT1M → PT1H → P1D` và `P1D → P1W/P1M/P1Y`; per-duration EOL dùng bounded row delete, không `drop_chunks`.
- Default symbols: BTCUSDT, ETHUSDT, SOLUSDT.

## Final self-review

- [ ] Tất cả internal Markdown link resolve.
- [ ] Không packet nào gọi table/tool/route đã bỏ.
- [ ] Phase dependency không đi ngược schema/infrastructure; không tách lại các workflow dùng chung thành packet theo table.
- [ ] Tests cover retry, cancellation, idempotency và failure—not only happy path.
- [ ] Public/schema/dataset/source/deployment contracts thống nhất.
