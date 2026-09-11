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

## Market data — mark/index/BBO

Chỉ tạo historical hypertable khi cadence/use case đã chốt. RAM latest cache không là durable contract.

## Microstructure — liquidation/order book

Xem `document/ROADMAP_MICROSTRUCTURE.md`; cần source/recovery/storage contract riêng.
