# Historian Backlog

Không triển khai các mục này trong MVP khi chưa có use case/benchmark và packet được duyệt.

## Deployment — worker scaling and high availability

- Nếu tách unified process thành API/worker pods, thêm deployment roles mới cùng ownership contract; MVP không có sẵn mode để scale.
- Chọn PostgreSQL advisory ownership hoặc durable lease sau failure-mode test.
- Nếu advisory lock: một dedicated owner connection/process, không một/feed.
- Mất connection phải fence all ingestion writes trước reacquire.
- Export vẫn claim `FOR UPDATE SKIP LOCKED` độc lập.
- Test takeover, split-brain, partition và graceful handoff.

## Storage — columnstore/compression

Chỉ thêm sau benchmark. Raw trade retention 1–7 ngày không mặc định columnstore.

## DatasetV2 — yêu cầu upstream từ PredictEngine Phase 3.6

Xem [datasetV2 model-input data packet](2026-10-04-dataset-v2-model-input-data.md):
OI archive feasibility, aggregate-event moments, funding cadence evidence, durable
mark/index/BBO và PIT metadata. Mỗi mục có độ khó, vấn đề, điều kiện mở và storage
boundary. Không tự triển khai, không sửa contract V1, không chặn PredictEngine V1.
Revision p36-r2 bổ sung optional availability/delivery/revision evidence (H-V2-06);
không cần upstream feature mới để thiết kế ROBUST8 fallback V1.

## Market data — mark/index/BBO

Chỉ tạo historical hypertable khi cadence/use case đã chốt. RAM latest cache không là durable contract.

## Microstructure — liquidation/order book

Xem `document/ROADMAP_MICROSTRUCTURE.md`; cần source/recovery/storage contract riêng.

## Observability — metrics and exporters

- MVP dùng structured JSON logs cùng `/health/live`, `/health/ready`, `/health/data`; không có `/metrics` hoặc in-process metrics registry.
- Chỉ thêm Prometheus/OpenTelemetry/exporter sau khi có deployment/alerting consumer cụ thể và cardinality budget.
- Packet tương lai phải định nghĩa label allowlist, histogram buckets, scrape/auth boundary, retention cost và cách metrics không trở thành state owner thứ hai.
