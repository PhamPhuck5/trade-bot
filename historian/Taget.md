# Historian Target Architecture

> Source of truth của Historian. Nếu tài liệu khác mâu thuẫn, dừng triển khai và sửa tài liệu trước khi viết code.

## 1. Mục tiêu và phạm vi

Historian là server dữ liệu thị trường độc lập với bot/mô hình. Một Python 3.13 ASGI application cung cấp REST `/v1`, MCP Streamable HTTP `/mcp` và worker nội bộ cho realtime, repair, archive, statistics, export. PostgreSQL 17 + TimescaleDB là kho duy nhất; MVP không Redis, ClickHouse, Kafka hoặc Celery.

Dev dùng Docker Compose: một historian container, đúng một Uvicorn worker. Start app luôn start REST, MCP và các internal worker thuộc runtime profile đã chọn. `normal` giữ live aggTrade/raw retention; `training_v1` tắt live aggTrade persistence và raw-retention worker nhưng vẫn chạy archive/statistics/export. Đây là versioned composition policy trong cùng process, không phải multi-instance ownership. Kubernetes và multi-instance worker là hậu MVP.

Phạm vi:

- MVP cung cấp adapter Binance Spot + USD-M perpetual, nhưng lifecycle dùng provider registry/config và không hard-code Binance. Versioned JSON config có thể chứa một hoặc nhiều provider; một provider instance có thể chứa nhiều market.
- Allowlist mặc định `BTCUSDT`, `ETHUSDT`, `SOLUSDT` ở cả hai market type; config đổi được, không migrate.
- BTC là target/reference mặc định, ETH/SOL là market context; Historian không khẳng định causality.
- Authoritative series: hot aggTrade, exchange candle 1m, settled funding, sampled OI.
- Derived `market_statistics`, metadata observations, checkpoint/gap/repair, archive ledger, export jobs/artifacts.
- Bootstrap từ `2020-01-01`; Parquet export kèm manifest/checksum.
- Static Bearer key cho `/v1` và `/mcp`; health public-safe.

Historian không biết model cadence, decision time, labels hoặc trading strategy. Không thuộc MVP: `compare_assets`, advice, raw individual trade, liquidation/order book, mark/index/BBO history, Kubernetes và multi-instance ownership.

## 2. Runtime

```text
Clients / AI                 Binance WS / REST / archive
     |                                   |
     v                                   v
+---------------- Historian ASGI application ----------------+
| FastAPI `/v1`       MCP `/mcp`                              |
|          \          /                                      |
|        shared application/query services                    |
| lifespan supervisor: metadata, collectors, repair, archive, |
| statistics and export workers                               |
+---------------------------+---------------------------------+
                            v
                 PostgreSQL + TimescaleDB
```

REST/MCP handler không giữ durable state trong RAM và không gọi SQL trực tiếp. Optional RAM latest cache phải mất được và rebuild từ DB. MVP không có `latest_market_state`.

Startup preflight: validate provider config → connect DB → auto-migrate transactionally tới version mới nhất → verify schema → initialize MCP/supervisor. Sau đó lifespan hoàn tất để health phục vụ được trong khi `StartupCoordinator` mở realtime streams trước, capture live frontier, reconcile committed checkpoint tới frontier và start các background jobs.

Readiness phụ thuộc DB/schema/MCP/supervisor và mọi provider stream cấu hình `required_for_ready`: đã subscribe, có valid data persisted, catch-up hoàn tất và committed watermark nằm trong freshness threshold. Full archive bootstrap từ 2020 không chặn ready và được báo riêng qua `/health/data`. Required provider mất kết nối quá grace period làm ready 503 nhưng live vẫn 200; optional provider failure chỉ làm data health degraded. `/v1` và `/mcp` với key hợp lệ trả `historian_not_ready` 503 cho tới khi gate pass.

`adapter` là code driver; `provider` là một configured exchange/environment/failure domain; `market` là Spot/USD-M/... nằm bên trong provider. Adapter khai báo capability theo market/data type (`live`, `recent_backfill`, `archive`, `metadata`); config không được bật feed mà adapter/market không hỗ trợ. Reconciliation theo từng data type, không có một quy tắc overlap REST/WS/archive dùng chung. Với trades, hot readiness chỉ phụ thuộc live + recent catch-up tới frontier; archive verified chạy nền, thay exact retained `features.trades` namespaces rồi recompute theo hierarchy, không ghi raw archive vào DB và không materialize resolution đã EOL.

## 3. Database contract

Exact DDL và migration order: [`document/02_DATABASE_MIGRATIONS.md`](./document/02_DATABASE_MIGRATIONS.md).

### 3.1. Quy ước

- UTC, half-open range `[start,end)`.
- Price/quantity/notional `NUMERIC(38,18)`; rate `NUMERIC(30,18)`; sequence/count `BIGINT`.
- `ingested_time DEFAULT clock_timestamp()`; phân biệt event/received/ingested time.
- Hypertable PK/unique phải chứa time partition column.
- Decimal serialize thành string.
- Raw exchange values là authoritative; không round/suy ra từ instrument rules.

### 3.2. Instrument metadata

`instruments` giữ identity và current normalized snapshot:

```text
id, exchange, market_type, symbol, exchange_symbol
base_asset, quote_asset, margin_asset, contract_type, contract_size
status, price_precision, quantity_precision
tick_size, step_size, min_qty, max_qty, min_notional
funding_interval_minutes, onboard_time, delivery_time, metadata, created_at
```

Không có `last_seen_at`, `updated_at`. DB checks: precision không âm; tick/step/contract size/funding interval dương khi có; min/max/min-notional không âm; `min_qty <= max_qty`.

`instrument_metadata_observations` append-only:

```text
id, instrument_id, observed_at, content_hash
status, price_precision, quantity_precision
tick_size, step_size, min_qty, max_qty, min_notional
contract_size, funding_interval_minutes, metadata, ingested_at
```

Không `valid_from/valid_to`, exclusion constraint hoặc giả định exchange versions không overlap. “As known at T” chọn newest `observed_at <= T`. Replay cùng `(instrument_id,observed_at)` idempotent; append khi normalized content hash thay đổi.

### 3.3. Raw hypertables

- `market_trades(event_time)`: aggTrade realtime + recent REST repair only; identity `(instrument_id,event_time,native_aggregate_id)`; chunk 1 ngày; retention target 3 ngày config 1–7; không columnstore, không bootstrap raw 2020 vào DB.
- `market_candles(open_time)`: canonical exchange candle 1m; key `(instrument_id,interval_seconds,open_time)`; priority derived 5, WS 10, REST/archive 20; training dùng closed rows. Candle 5m/15m chỉ aggregate khi query từ các child 1m hoàn chỉnh, không persist duplicate series.
- `funding_rates(funding_time)`: settled rates only; estimates sau này là table khác.
- `open_interest(sample_time)`: observed sampled state; không `is_observed`, không interpolate raw.

Raw trade drop chỉ chạy khi archive/statistics coverage và gap gate an toàn. Nếu archive trễ, giữ raw quá target và báo degraded.

### 3.4. `market_statistics`

Một application-managed hypertable thay toàn bộ `trade_rollup_*` và Timescale CAGG:

```text
instrument_id BIGINT
duration_code TEXT
start_time TIMESTAMPTZ
end_time TIMESTAMPTZ
feature_schema_version INTEGER
source_cutoff TIMESTAMPTZ
computed_at TIMESTAMPTZ
is_final BOOLEAN
features JSONB
coverage JSONB
PRIMARY KEY (instrument_id,duration_code,start_time,feature_schema_version)
INDEX (instrument_id,duration_code,start_time DESC,feature_schema_version)
```

Durations: `PT1M`, `PT1H`, `P1D`, `P1W`, `P1M`, `P1Y`. Bucket `[start,end)` UTC: minute/hour boundary; day 00:00; week Monday 00:00; month day 1; year January 1. Month/year là calendar duration, không seconds cố định.

`features` namespaces và schema v1:

- `trades`: OHLC, VWAP, base/quote volume, taker-buy/sell base volume, aggregate-event count, underlying-trade count khi IDs cho phép, first/last sequence, min/max/mean quantity/notional.
- `candles`: OHLC, base/quote volume, trade count, taker-buy base/quote, observed/expected candles.
- `funding`: count, first/last/min/max/mean/sum rate; last settled value/time as-of end, age, availability.
- `open_interest`: count, first/last/min/max/mean, absolute/relative change; last value/time as-of end, age, availability.

Sparse policy option C: observation trong window + last-known as-of end + age + availability/mask; forward-fill không trở thành observation. `coverage` theo namespace dùng `complete|partial|missing|sparse|unavailable|provisional`, expected/observed counts, gaps và provenance. Row `is_final` chỉ true khi mọi namespace bắt buộc terminal; `sparse` có thể terminal, `provisional` không.

OI raw giữ nguyên hai lane: current poll mặc định mỗi 60 giây và historical REST ở native 5 phút. `features.open_interest` dùng canonical UTC slot 5 phút để tránh đổi trọng số thống kê tại ranh giới source: mỗi slot chọn tối đa một observation thật, ưu tiên `historical_rest` priority 20 rồi observation `current_poll` cuối slot priority 10. Không tạo value/timestamp nội suy; `coverage.open_interest` ghi raw input count, selected-slot count, native resolutions và phần lịch sử provider không còn cung cấp. Binance OI history chỉ là bounded recent source nên phần cũ hơn được đánh `unavailable`, không giả bootstrap 2020.

Aggregation hierarchy: `PT1M → PT1H → P1D`, sau đó `P1D → P1W/P1M/P1Y`. Recent recompute: `PT1M` một ngày, `PT1H` một tuần; đây là correction window, không phải yêu cầu giữ raw. Repair/archive recompute exact affected range. Cold archive parser có thể aggregate thẳng tới finest duration còn nằm trong retention thay vì ghi rồi xóa mọi `PT1M`. `source_cutoff` là event/observation time lớn nhất thực sự được tính vào row, không phải wall-clock query time. Upsert thay toàn namespace đã tính và giữ namespace khác, tuyệt đối không cộng dồn JSON.

### 3.5. Operational tables

- `collector_checkpoints`: per stream; advance cùng transaction data batch.
- `ingestion_gaps`: detected → queued → repairing → resolved/failed, có retry/error.
- `archive_imports`: natural archive identity, URL/period/checksum/size/progress/source bounds/retry.
- `statistics_retention_state`: per instrument/duration/schema `eol_through`, phân biệt intentional EOL với missing/gap và giữ boundary cũ trong lúc rebuild.
- `raw_trade_retention_state`: per instrument `retained_from`, khởi tạo sau bounded hot catch-up và chỉ tiến atomically cùng raw trade deletion; không suy từ row sớm nhất.
- `dataset_exports`: durable request/status/claim/retry/progress/snapshot/manifest.
- `dataset_artifacts`: relative path/partition/bytes/rows/min-max/checksum/`deleted_at`.

Giữ cả hai bảng export. Completed artifacts không auto-delete trong MVP; admin cleanup explicit xóa file, set `deleted_at`, giữ audit metadata. Temp/failed cleanup sau 24 giờ.

## 4. Adaptive archive pipeline

Binance có daily/monthly, không có weekly. Planner có hai lane:

1. Rolling finalization dùng daily archive để finalize các UTC day gần hiện tại; không chờ monthly.
2. Cold bootstrap dùng monthly cho tháng hoàn chỉnh khi `Content-Length <= 512 MiB`, fallback daily khi monthly lớn/không xác định/không có.
3. Coverage đã hoàn tất bằng daily không bị monthly ghi lại chỉ vì monthly xuất hiện sau đó; explicit checksum repair là ngoại lệ.
4. Một download đồng thời; ZIP hard cap 2 GiB.
5. Trước download, free space sau khi giữ chỗ phải còn `max(512 MiB,5% filesystem)`. Với known `Content-Length`, yêu cầu `free-content_length >= floor`; với unknown length, stream `.part` tới `min(hard_cap,free-floor)` rồi abort an toàn khi vượt.

Tải `.CHECKSUM` trước; stream ZIP temp trong khi SHA-256; chỉ process khi đúng hash. Không extract full CSV: stream rows và chỉ giữ current bucket accumulator. Spot timestamp từ `2025-01-01` có thể microseconds.

Archive aggTrade 2020+ không insert `market_trades`; streaming reducer chỉ persist duration đang nằm trong configured retention. `P1D` luôn là logical merge boundary cho long-horizon parents nhưng chỉ persist khi còn trong horizon; nếu đã EOL thì giữ current-day accumulator trong RAM rồi feed `P1W/P1M/P1Y`. Recent daily archive thay provisional statistics bằng verified/final output; cold monthly/daily bootstrap không materialize minute rows đã ngoài `PT1M` horizon. Same completed checksum chỉ no-op khi mọi retained output hiện được yêu cầu vẫn tồn tại; khi retention được mở rộng, missing desired coverage được rebuild từ archive dù checksum không đổi. Checksum đổi thì stale/recompute retained durations và parents. Bad partial xóa ngay; failed verified giữ tối đa 24h chỉ khi free-space floor còn an toàn, nếu không xóa sau khi ghi ledger; completed xóa sau commit.

Realtime mở trước bootstrap. Live và bounded recent-backfill dedupe theo native identity; archive reconcile độc lập theo exact closed statistics range. Overflow/discontinuity tạo gap/degraded, không silent drop.

## 5. Public query contract

REST:

```text
GET /v1/instruments
GET /v1/prices/latest
GET /v1/trades
GET /v1/candles
GET /v1/funding
GET /v1/open-interest
GET /v1/market-statistics
GET /v1/data/freshness
GET /v1/data/gaps
POST /v1/datasets/exports
POST /v1/datasets/exports/profiles/training-full-v1
GET /v1/datasets/exports/{id}
GET /v1/datasets/exports/{id}/manifest
GET /v1/datasets/exports/{id}/artifacts/{artifact_id}
```

Public query kiểm tra candle interval, OI native resolution, statistics duration và schema theo allowlist cấu hình trước khi chạm repository; allowlist chỉ được là subset không rỗng của capability pipeline thực sự tạo. Không endpoint nào đổi interval/resolution/duration/schema/source, nội suy hoặc làm tròn range để cố trả dữ liệu. Mọi range là UTC half-open `[start,end)` tùy ý; membership lần lượt theo `event_time`, `open_time`, `funding_time`, `sample_time`, `start_time`.

Latest price chỉ lấy newest retained aggTrade; tuyệt đối không fallback sang closed candle. Batch nhiều symbol là all-or-nothing và phân biệt instrument không tồn tại, aggTrade stream chưa current và current stream chưa có retained observation. Không có snapshot endpoint ghép bốn feed giả cùng interval. Raw trades chỉ phục vụ retained range và trả `raw_retained_from` từ `raw_trade_retention_state`; statistics trả `statistics_retained_from` từ `statistics_retention_state.eol_through` theo instrument/duration/schema. Không boundary nào được suy từ `MIN(series_time)`. Long history ngoài statistics retention không tự rebuild qua query. Historian không export raw aggTrade; consumer cần raw history dùng trực tiếp Binance public archive.

Signed keyset cursor gồm version, query fingerprint, snapshot cutoff, effective start, observed retention boundary và last tuple; HMAC-SHA256, constant-time compare, không OFFSET. Retention tiến qua effective start giữa các page làm cursor hết hiệu lực, không âm thầm clip lại. Instrument keyset dùng `(exchange,market_type,symbol)`, không dùng surrogate ID. HTTP chỉ bounded event-time, không giả MVCC snapshot.

MCP: `server_info`, `server_status`, `get_latest_prices`, `get_candles`, `get_trades`, `get_funding_history`, `get_open_interest`, `get_market_statistics`, `get_instruments`, `check_data_freshness`, `find_data_gaps`, `request_training_export`, `request_training_export_profile`, `get_training_export`. REST/MCP dùng chung services/serialization. Không register `compare_assets`.

## 6. Training exports

```text
exports/{id}/manifest.json
exports/{id}/market_statistics/exchange=.../market_type=.../symbol=.../duration=.../year=.../month=.../part-*.parquet
exports/{id}/candles/exchange=.../market_type=.../symbol=.../interval=60/year=.../month=.../part-*.parquet
exports/{id}/funding/exchange=.../market_type=.../symbol=.../year=.../month=.../part-*.parquet
exports/{id}/open_interest/exchange=.../market_type=.../symbol=.../resolution=.../year=.../month=.../part-*.parquet
```

Một job nhận subset bất kỳ của `market_statistics`, `candles`, `funding`, `open_interest` và dùng chung một read-only `REPEATABLE READ` snapshot, ghi `snapshot_started_at`; raw aggTrade không thuộc export contract. Candle chỉ xuất closed row, funding chỉ có settlement, OI giữ đúng native resolution, statistics chỉ xuất final row và không fallback capability. Known gaps không làm job fail nhưng phải hiện đầy đủ trong manifest; non-final row trong range làm job bị từ chối. Manifest giữ request, instrument metadata snapshot, schemas/units/source semantics, logical chronological splits, artifacts/rows/ranges/gaps/SHA. Publish theo staging-directory atomic rename rồi DB completion transaction; failure không lộ partial.

`training_full_v1` mặc định tạo đúng 15 selections cho BTCUSDT target và ETHUSDT/SOLUSDT context trên USD-M: candle 60s, statistics `PT1M` schema 1, funding, OI 60s và OI 300s cho mỗi instrument. Profile request/manifest version 2 freeze evaluation time, common static cutoff, per-selection cutoff và policy durations; version 1 cũ vẫn đọc được. Export không chứa raw aggTrade hoặc candle derived 5m/15m. Query REST/MCP hỗ trợ `{60,300,900}`, nhưng export candle capability chỉ `{60}`.

Host data root là `${AI_PROJECT_DATA_ROOT:-D:/AIproject}` và chứa durable PostgreSQL, archive workspace cùng completed exports qua Compose mounts. Completed export chỉ cleanup explicit sau khi predictEngine Phase 3.5 đã ghi nhận và verify receipt/checksum; Historian không callback consumer để tự xóa.

## 7. Retention và health

- Trades target 3 ngày config 1–7; gated. Nếu archive trễ thì raw có thể vượt target, không silent-drop.
- Candles/funding/OI giữ vô thời hạn MVP.
- Statistics TTL cấu hình riêng theo duration, mặc định tất cả `null` để phục vụ training. Production deployment profile khuyến nghị `PT1M=90 ngày`, `PT1H=730 ngày`, `P1D/P1W/P1M/P1Y=null`; đây không phải runtime mode.
- Statistics EOL xóa finalized row khỏi DB bằng bounded `DELETE`, không tạo recovery Parquet. Child chỉ xóa sau khi direct parent cần giữ đã final. Product không tự rebuild EOL range; nếu operator mở rộng retention rồi restart, desired-coverage planner mới tải lại Binance archive và rebuild phần thiếu.
- Không CAGG/columnstore trước benchmark.
- `/health/live`: process; `/health/ready`: runtime + required-provider hot catch-up; `/health/data`: startup progress, optional feeds, gaps, archive/statistics/retention/worker và lifecycle public-safe gồm active profile, raw collector state, `static_cutoff_status=pending|current|unavailable`, common/per-selection static cutoff và archive grace. Health public chỉ trả stable aggregate code/count, `Cache-Control: no-store`; trước lần ready đầu là `degraded`, còn required stream đã current rồi stale/fail quá grace hoặc required runtime/critical worker hỏng là `failed`. Cutoff refresh thất bại xóa snapshot cũ và phát `static_cutoff_unavailable`; `intentionally_disabled` không phải worker failure. MVP không có `/metrics`.

## 8. Implementation order

1. Package/config/Compose.
2. Exact schema/migrations.
3. FastAPI/lifespan/supervisor/auth.
4. MCP mount.
5. Provider/ingestion foundation: Binance adapter, metadata observations, checkpoint/gap/repair.
6. Complete trade pipeline: adaptive archive, hot aggTrade, trade statistics, reconciliation và retention.
7. Candles, funding, OI và unified multi-duration statistics.
8. Shared queries cùng REST/MCP data interfaces.
9. Durable DB-backed exports cho candles/funding/OI/market statistics; raw aggTrade dùng public archive trực tiếp.
10. Operational conformance, health projection và tám deterministic Compose acceptance scenarios; không dựng lại subsystem đã pass phase trước.
11. Training runtime, static lifecycle/profile export và derived candle 5m/15m.

Mỗi phase chỉ bắt đầu sau gate trước pass. Mark/index/BBO và microstructure nằm trong backlog, không đánh số như MVP phase. Chi tiết tại [`document/README.md`](./document/README.md).

## 9. MVP acceptance

- Compose/auth/MCP/lifecycle smoke pass.
- Metadata observation không giả validity interval.
- Rolling-daily/cold-adaptive archive, dynamic scratch floor, checksum/timestamp/retry/cleanup đúng; raw aggTrade archive chỉ phục vụ statistics ingestion, không đi qua training-export subsystem.
- Bootstrap 2020 không đưa raw trades hoặc expired fine statistics vào DB; live/recent repair không duplicate và archive replacement không double-count.
- Statistics math/alignment/coverage đúng, gồm Monday UTC và calendar month/year.
- Funding/OI option-C sparse semantics đúng.
- Raw retention blocked khi coverage/gap unsafe; statistics EOL mặc định off, blocked khi row/required parent chưa final, và atomic `eol_through` không giả ingestion gap.
- REST/MCP parity; export durable/atomic; restart reconcile đúng.
- Phase 11 profile export có đúng 15 selection dưới một snapshot, manifest v2 giữ lifecycle/static policy, final-only semantics; REST/MCP candle 5m/15m trả cùng `derived_1m` payload và không persist duplicate.
- Required provider failure/staleness làm ready 503 nhưng live 200; optional provider failure chỉ degraded. DB/schema/migration failure chặn hoặc hạ readiness.

## References

- [Binance public archive](https://github.com/binance/binance-public-data/blob/master/README.md)
- [Binance USD-M open-interest statistics](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Open-Interest-Statistics)
- [Binance USD-M funding-rate history](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Get-Funding-Rate-History)
- [Timescale time buckets](https://docs.timescale.com/use-timescale/latest/time-buckets/about-time-buckets/)
- [GRU-D](https://arxiv.org/abs/1606.01865)
- [BRITS](https://arxiv.org/abs/1805.10572)
