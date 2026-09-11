# Historian Architecture

> **Deprecated:** tài liệu này chỉ giữ để tham khảo lịch sử. Không dùng làm implementation contract. Source of truth hiện tại là [`Taget.md`](./Taget.md), sau đó tới [`DATA_STRATEGY.md`](./DATA_STRATEGY.md) và các packet trong [`document/`](./document/README.md).

## 1. Mục tiêu

`historian` là service dữ liệu thị trường cho dự án chatbot coin. Service có các nhiệm vụ:

- Thu thập dữ liệu thị trường realtime từ exchange.
- Backfill dữ liệu bị thiếu qua REST API.
- Chuẩn hóa, kiểm tra và lưu dữ liệu vào PostgreSQL + TimescaleDB.
- Cung cấp REST API cho chatbot và các service nội bộ.
- Cung cấp MCP tools để AI truy vấn giá và dữ liệu lịch sử.
- Xuất dataset phục vụ training và backtest.

Phiên bản đầu ưu tiên đơn giản, dễ chạy local và dễ kiểm tra. Hệ thống chưa sử dụng Redis, ClickHouse, Kafka hoặc Docker.

## 2. Phạm vi MVP

- Database duy nhất: PostgreSQL + TimescaleDB.
- Exchange đầu tiên: Binance.
- Hỗ trợ spot và perpetual futures.
- Dữ liệu ban đầu:
  - Latest ticker/price.
  - OHLCV candle 1 phút.
  - Funding rate.
- REST backfill candle sau khi collector khởi động hoặc mất kết nối.
- Ba process độc lập: collector, API và MCP server.
- Xuất dataset dạng Parquet kèm manifest.
- Chưa thu thập order book.
- Raw trades là tính năng bổ sung sau MVP, không phải yêu cầu bắt buộc ban đầu.

## 3. Kiến trúc tổng thể

```text
Exchange WebSocket / REST
            |
            v
+--------------------------+
| Historian Collector      |  Process chạy liên tục
| - WebSocket realtime     |
| - REST backfill          |
| - validate/deduplicate   |
+------------+-------------+
             |
             v
+--------------------------+
| PostgreSQL + TimescaleDB |
| - candles                |
| - funding rates          |
| - latest market state    |
| - checkpoints/gaps       |
+----------+----------+----+
           |          |
           v          v
 Historian API     MCP Server
 FastAPI           Tools cho AI
           |
           v
 Training exports
 Parquet + manifest
```

Collector không chạy bên trong MCP server. Việc tách process đảm bảo MCP hoặc API có thể restart mà không làm gián đoạn luồng thu thập dữ liệu.

## 4. Các process

### 4.1. `historian-collector`

Process chạy dài hạn và chịu trách nhiệm:

- Kết nối WebSocket của exchange.
- Nhận ticker, candle và funding rate realtime.
- Chuẩn hóa symbol và timestamp.
- Validate dữ liệu đầu vào.
- Batch insert vào TimescaleDB.
- Upsert trạng thái thị trường mới nhất.
- Theo dõi checkpoint và phát hiện gap.
- Gọi REST API để backfill dữ liệu thiếu.
- Tự reconnect với exponential backoff.

Collector sử dụng PostgreSQL advisory lock để tránh hai instance cùng crawl một stream.

### 4.2. `historian-api`

FastAPI process cung cấp:

- Latest price và market snapshot.
- Candle lịch sử.
- Funding rate.
- Trạng thái freshness và ingestion gap.
- API tạo và tải training dataset.
- Health check.

### 4.3. `historian-mcp`

MCP server là lớp mỏng dành cho AI:

- Validate tham số tool.
- Gọi query/service layer dùng chung.
- Giới hạn số symbol, time range và số record.
- Trả thêm metadata về độ mới và độ đầy đủ của dữ liệu.

MCP không cho phép model thực thi SQL tùy ý và không trả dataset lớn trực tiếp trong tool response.

## 5. Database

### 5.1. Quy ước chung

- Tất cả timestamp sử dụng UTC.
- Giá và quantity dùng `NUMERIC`, không dùng floating point.
- Tách riêng:
  - `event_time`: thời gian sự kiện tại exchange.
  - `received_time`: thời gian collector nhận được sự kiện.
  - `ingested_time`: thời gian record được ghi vào database.
- Các bảng time-series được chuyển thành TimescaleDB hypertable.
- Dữ liệu realtime dùng batch insert thay vì commit từng event.

### 5.2. `instruments`

Lưu metadata của các thị trường:

```text
id
exchange
market_type
symbol
exchange_symbol
base_asset
quote_asset
price_precision
quantity_precision
status
metadata JSONB
created_at
updated_at
```

Unique constraint:

```text
(exchange, market_type, exchange_symbol)
```

Symbol nội bộ dùng format thống nhất, ví dụ `BTC-USDT`. `exchange_symbol` giữ tên gốc như `BTCUSDT`.

### 5.3. `market_candles`

Hypertable chính cho candle:

```text
exchange
market_type
symbol
interval
open_time
close_time
open
high
low
close
volume
quote_volume
trade_count
is_closed
source
ingested_time
```

Unique key logic:

```text
(exchange, market_type, symbol, interval, open_time)
```

Candle realtime đang mở được upsert. Khi exchange xác nhận đóng candle, `is_closed` được đặt thành `true`.

### 5.4. `funding_rates`

```text
exchange
symbol
funding_time
funding_rate
mark_price
index_price
ingested_time
```

### 5.5. `latest_market_state`

Bảng read model nhỏ thay cho Redis:

```text
exchange
market_type
symbol
price
bid
ask
mark_price
index_price
funding_rate
volume_24h
event_time
received_time
updated_at
```

Primary key:

```text
(exchange, market_type, symbol)
```

Collector upsert bảng này khi nhận ticker mới. API và MCP đọc bảng này để lấy latest price mà không phải tìm record cuối trong hypertable lớn.

### 5.6. `collector_checkpoints`

```text
exchange
stream_type
market_type
symbol
last_event_time
last_event_id
last_sequence
status
updated_at
```

Checkpoint giúp collector xác định thời điểm cần backfill sau khi restart.

### 5.7. `ingestion_gaps`

```text
exchange
stream_type
market_type
symbol
gap_start
gap_end
detected_at
repaired_at
status
reason
```

### 5.8. `dataset_exports`

```text
id UUID
status
request JSONB
manifest JSONB
output_path
row_count
checksum
error
created_at
completed_at
```

Trạng thái export gồm `pending`, `running`, `completed` và `failed`.

### 5.9. Raw trades sau MVP

Nếu cần lưu từng trade, bổ sung hypertable `market_trades`:

```text
exchange
market_type
symbol
trade_id
price
quantity
quote_quantity
side
event_time
received_time
ingested_time
raw_payload JSONB
```

Raw trade có thể áp dụng retention ngắn hơn candle để kiểm soát dung lượng.

## 6. Candle aggregation

Candle 1 phút là dữ liệu gốc được lấy từ exchange. Các interval lớn hơn được tạo bằng TimescaleDB continuous aggregate hoặc `time_bucket`:

```text
market_candles 1m
        |
        +-- 5m
        +-- 15m
        +-- 1h
        +-- 4h
        +-- 1d
```

Ở MVP chỉ cần tạo continuous aggregate cho các interval thực sự được chatbot hoặc training pipeline sử dụng.

## 7. Collector workflow

```text
Startup
  -> lấy PostgreSQL advisory lock
  -> load instrument metadata
  -> đọc checkpoint
  -> REST backfill khoảng thiếu
  -> mở WebSocket
  -> normalize event
  -> validate
  -> batch insert/upsert
  -> update latest_market_state
  -> update checkpoint
  -> phát hiện gap
  -> REST repair
```

### 7.1. Exchange adapter

Mỗi exchange implement một interface chung:

```python
class ExchangeAdapter:
    async def list_instruments(self): ...
    async def stream_tickers(self, symbols): ...
    async def stream_candles(self, symbols, interval): ...
    async def stream_funding_rates(self, symbols): ...
    async def backfill_candles(self, symbol, interval, start, end): ...
```

Code domain và storage không phụ thuộc trực tiếp vào payload riêng của Binance.

### 7.2. Khả năng phục hồi

- Reconnect bằng exponential backoff có jitter.
- Có timeout để phát hiện WebSocket bị treo.
- Không cập nhật checkpoint trước khi dữ liệu được commit.
- Dùng unique constraint và `ON CONFLICT` để backfill có thể chạy lặp an toàn.
- Sau restart, collector kiểm tra khoảng từ checkpoint đến hiện tại.
- Candle chưa đóng dùng `ON CONFLICT DO UPDATE`.
- Candle đã đóng chỉ bị thay thế khi thực hiện repair có chủ đích.

## 8. REST API

### 8.1. Market data

```text
GET /v1/markets
GET /v1/prices/latest
GET /v1/market/snapshot
GET /v1/candles
GET /v1/funding
GET /v1/data/freshness
GET /v1/data/gaps
```

### 8.2. Training dataset

```text
POST /v1/datasets/exports
GET  /v1/datasets/exports/{id}
GET  /v1/datasets/exports/{id}/download
```

API không giữ request mở trong lúc tạo dataset lớn. Luồng export:

1. API tạo record `pending`.
2. Exporter chạy dưới subprocess riêng.
3. Exporter query dữ liệu theo batch và ghi Parquet.
4. Exporter tạo manifest và checksum.
5. Record được cập nhật thành `completed` hoặc `failed`.

Trong giai đoạn chưa có task queue, subprocess và bảng `dataset_exports` đủ để quản lý công việc.

### 8.3. Health endpoints

```text
GET /health/live
GET /health/ready
```

`ready` cần kiểm tra được kết nối database và freshness của feed, không chỉ kiểm tra process còn sống.

## 9. MCP tools

Bộ tool MVP:

```text
get_latest_prices
get_market_snapshot
get_candles
get_funding_history
compare_assets
check_data_freshness
find_data_gaps
request_training_export
get_training_export
```

Ví dụ input cho `get_candles`:

```json
{
  "exchange": "binance",
  "market_type": "spot",
  "symbol": "BTC-USDT",
  "interval": "1h",
  "start": "2026-09-01T00:00:00Z",
  "end": "2026-09-06T00:00:00Z",
  "limit": 500
}
```

Response phải kèm metadata:

```json
{
  "exchange": "binance",
  "market_type": "spot",
  "symbol": "BTC-USDT",
  "interval": "1h",
  "data": [],
  "as_of": "2026-09-06T05:10:32.214Z",
  "freshness_ms": 214,
  "partial": false,
  "gaps": []
}
```

Mỗi tool cần giới hạn:

- Số symbol trong một request.
- Time range tối đa.
- Số record tối đa.
- Danh sách interval hợp lệ.

Dataset lớn phải được tạo qua export API/tool và trả về file path hoặc download URL thay vì nhét toàn bộ dữ liệu vào MCP response.

## 10. Training exports

Format mặc định là Parquet. Mỗi export gồm:

```text
exports/{export_id}/
  data.parquet
  manifest.json
```

Manifest chứa:

```text
export_id
created_at
exchange
market_type
symbols
data_types
interval
start
end
row_count
schema_version
query/config
gaps
checksum
train/validation/test boundaries
```

Training split phải dựa trên thời gian, không random, để tránh look-ahead bias.

## 11. Data quality

Các validation ban đầu:

- `high >= open`, `high >= close` và `high >= low`.
- `low <= open`, `low <= close`.
- Price và volume không âm.
- `open_time < close_time`.
- Không có candle trùng unique key.
- Phát hiện interval bị thiếu giữa hai candle đóng.
- Theo dõi chênh lệch giữa `event_time` và `received_time`.
- Không trả candle đang mở cho training trừ khi request chỉ định rõ.

## 12. Cấu trúc source dự kiến

```text
historian/
|-- ARCHITECTURE.md
|-- pyproject.toml
|-- README.md
|-- .env.example
|-- migrations/
|   |-- 001_extensions.sql
|   |-- 002_tables.sql
|   |-- 003_hypertables.sql
|   |-- 004_indexes.sql
|   `-- 005_aggregates.sql
|-- src/historian/
|   |-- config.py
|   |-- domain/
|   |-- exchanges/
|   |   |-- base.py
|   |   `-- binance.py
|   |-- collector/
|   |-- storage/
|   |   |-- database.py
|   |   `-- repositories/
|   |-- api/
|   |-- mcp/
|   `-- exports/
|-- scripts/
|   |-- run_collector.py
|   |-- run_api.py
|   |-- run_mcp.py
|   `-- export_dataset.py
`-- tests/
```

## 13. Cách chạy dự kiến

Chưa dùng Docker. Mỗi thành phần chạy bằng một process local hoặc system service:

```bash
python scripts/run_collector.py
python scripts/run_api.py
python scripts/run_mcp.py
```

Database URL và exchange configuration được đọc từ environment hoặc `.env`:

```text
DATABASE_URL
HISTORIAN_EXCHANGE
HISTORIAN_SYMBOLS
HISTORIAN_MARKET_TYPES
HISTORIAN_EXPORT_DIR
```

API key chỉ cần khi nguồn dữ liệu yêu cầu authenticated stream. Secret không được lưu trong source code hoặc log.

## 14. Thứ tự triển khai

1. Khởi tạo package, config và database connection.
2. Viết migrations và tạo TimescaleDB hypertables.
3. Viết Binance adapter cho REST candle backfill.
4. Viết WebSocket collector cho candle và ticker.
5. Thêm checkpoint, advisory lock và gap repair.
6. Viết repository/query layer.
7. Viết REST API.
8. Viết MCP tools dùng chung query layer.
9. Viết Parquet exporter và manifest.
10. Thêm funding rate.
11. Thêm raw trades khi có use case rõ ràng.

## 15. Tiêu chí hoàn thành MVP

MVP được xem là hoàn thành khi:

- Collector chạy liên tục và tự reconnect.
- Restart không tạo candle trùng và tự backfill phần thiếu.
- Latest price đọc trực tiếp từ PostgreSQL với độ trễ chấp nhận được.
- API trả được latest price, candle và funding history.
- AI gọi được các MCP tools có giới hạn an toàn.
- Training pipeline tạo được file Parquet và manifest có checksum.
- Có thể xác định dữ liệu thiếu và độ mới của feed.
- API hoặc MCP restart không ảnh hưởng collector.
