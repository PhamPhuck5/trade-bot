# Phase 11 — Training Data Lifecycle, Static Cutoff và Derived Candle API

**Ngày:** 2026-09-29
**Trạng thái:** Design đã thống nhất trong trao đổi, chờ review file trước khi viết implementation plan.

## 1. Mục tiêu

Phase 11 biến Historian từ một kho dữ liệu đã có export thành nguồn dữ liệu huấn luyện có thể vận
hành bằng một lần yêu cầu, nhưng không đưa feature, label hoặc model semantics vào Historian.

Phase này phải:

1. thống nhất nơi lưu dữ liệu dưới `D:\AIproject`;
2. định nghĩa rõ khi nào một logical data identity được xem là `STATIC`;
3. cung cấp training runtime profile không lưu raw realtime `aggTrade`;
4. mở một versioned export profile cho toàn bộ input mà Phase 3.5 cần;
5. cho REST/MCP candle query trả 5m và 15m bằng cách aggregate từ authoritative candle 1m;
6. giữ nguyên nguyên tắc Phase 9: export atomic, auditable, không export raw aggTrade.

Phase 11 không tự train model, không tạo feature/label, không chọn primary/fallback và không sở hữu
walk-forward hoặc locked OOS.

## 2. Quyết định kiến trúc

### 2.1. Phương án được chọn

- PostgreSQL chỉ persist authoritative candle 1m.
- Candle 5m/15m của API thường được aggregate khi query, không materialize thành bảng mới.
- Training export vẫn xuất candle 1m; Phase 3.5 tự tính rolling window 5m/15m/60m.
- Một named profile expand thành Phase-9 selections tường minh rồi lưu exact expanded request vào
  manifest. Không dùng wildcard phụ thuộc trạng thái database tại thời điểm đọc lại.
- `STATIC` là lifecycle predicate theo logical identity, không phải một enum chung được thêm vào mọi
  bảng.
- Coverage quality, workflow status và retention state tiếp tục là các khái niệm riêng.

### 2.2. Các phương án không chọn

- Không persist candle 5m/15m vì tạo dữ liệu trùng, tăng storage và tạo thêm reconciliation surface.
- Không để Historian xuất sẵn feature windows vì feature ownership thuộc predictEngine.
- Không đặt raw trade retention bằng `0`; training profile tắt producer/persistence raw trade thay vì
  phá contract retention 1–7 ngày.
- Không chặn một range trở thành static chỉ vì có bất kỳ micro-gap nào. Gap được báo cáo; các hàng
  cần anchor/outcome đầy đủ được xử lý ở Phase 3.5.
- Không thêm append-only lifecycle history trong Phase 11. Current row, timestamp, checksum và
  lineage hiện có đủ cho MVP.

## 3. Logical identity và lifecycle

### 3.1. Identity

State gắn với logical identity, không gắn với timestamp trần:

```text
instrument
× data_type
× resolution hoặc duration
× event_time hoặc bucket_start
× schema_version nếu có
```

Vì vậy cùng một timestamp có thể có candle 1m, OI 1m, OI 5m, statistics PT1M và PT1H. Mỗi identity
chỉ có một current row/effective state; chúng không phải nhiều state của cùng một identity.

### 3.2. Lifecycle state

Market data chỉ cần hai lifecycle state logic:

```text
PROVISIONAL → STATIC
```

`STATIC` nghĩa là identity đã hết routine recomputation theo policy hiện hành. Nó không có nghĩa
bất biến tuyệt đối: explicit repair, source correction hoặc checksum archive thay đổi vẫn được phép
thay thế cùng identity. Lần export sau phải phản ánh source cutoff/checksum mới.

Các giá trị `complete|partial|missing|sparse|unavailable|provisional` trong statistics coverage là
coverage quality. `pending|running|completed|failed|stale|deleted` là workflow state. `retained_from`
và `eol_through` là retention boundary. Không loại nào thay thế lifecycle predicate ở trên.

### 3.3. Static policy và default hiện hành

| Data | Điều kiện static | Delay mặc định |
|---|---|---:|
| Candle 1m | row đã đóng và `close_time` đã qua evaluation time | `0s` |
| Funding | settlement đã persist và `funding_time` đã qua evaluation time | `0s` |
| Open interest | observation đã persist và `sample_time` đã qua evaluation time | `0s` |
| Daily archive | file đã qua publication grace, verify và process | `72h` |
| Monthly archive | file đã qua publication grace, verify và process | `10d` |
| Market statistics | `is_final=true`, required namespaces đều terminal | `0s` bổ sung |

Mọi delay dùng để quyết định static phải có config riêng. Nếu operation không truyền evaluation time,
Historian chụp một UTC `now` duy nhất khi bắt đầu operation và dùng instant đó cho toàn bộ phép tính.
Clock phải injectable trong test.

`statistics_pt1m_recompute_days=1` và `statistics_pt1h_recompute_days=7` vẫn là correction windows,
không phải static delay. Các recent/historical catch-up windows cũng không bị kéo vào Phase 11 chỉ
vì chúng là mốc thời gian.

### 3.4. Common static cutoff

Với một export profile đã expand:

```text
common_static_end = min(latest_static_end(selection) for selection in required selections)
```

- Omitted export `end` được resolve một lần thành `common_static_end`.
- Explicit `end` lớn hơn `common_static_end` bị từ chối bằng stable, retryable error.
- Gaps không tự kéo cutoff lùi từng phút. Chúng nằm trong manifest để Phase 3.5 đánh giá coverage.
- Non-final statistics hoặc open candle trong requested range vẫn giữ Phase-9 behavior: từ chối
  export thay vì âm thầm bỏ hàng.

## 4. Canonical storage layout

Deployment Windows dùng layout:

```text
D:\AIproject\
├── historian\
│   ├── postgres\
│   ├── archive-tmp\
│   └── exports\
└── predict-engine\
    ├── datasets\
    ├── runs\
    └── models\
```

Python code không hard-code drive letter. Compose/deployment config map các host paths trên vào
container paths hiện hành, ví dụ PostgreSQL data dir, `/data/archive-tmp` và `/data/exports`.
Startup phải tạo leaf directory còn thiếu nhưng không được tự format, xóa hoặc di chuyển một root
đã có dữ liệu.

Manifest ở cạnh artifact mà nó mô tả; không tạo một thư mục manifest dùng chung dễ mất đồng bộ.

## 5. Training runtime profile

Thêm versioned profile `training_v1` với hành vi:

- không start live/recent aggTrade collector và không persist raw `market_trades`;
- archive planner/downloader/reducer vẫn chạy để tạo final trade statistics;
- candle 1m, funding và OI collectors vẫn chạy; OI phải tiếp tục tích lũy vì historical API bị giới
  hạn;
- statistics, retention safety, export và cleanup workers vẫn chạy;
- readiness không đòi một trade stream đã bị profile tắt;
- dataset end chấp nhận trễ theo daily archive grace thay vì dùng provisional live trade statistics.

Normal profile giữ nguyên raw retention mặc định 3 ngày và contract 1–7 ngày. Phase 11 không thêm
retention value `0`.

## 6. `training_full_v1` export profile

### 6.1. Mục đích

Một request profile phải tạo đúng một durable Phase-9 export job, dùng một repeatable-read snapshot và
một manifest. Profile là convenience/operations layer; export domain vẫn lưu request tường minh.

### 6.2. Initial deployment config

- Prediction target: Binance USD-M perpetual `BTCUSDT`.
- Context instruments: Binance USD-M perpetual `ETHUSDT`, `SOLUSDT`.
- Default source start: `2020-01-01T00:00:00Z`; instrument chưa onboard có thể có zero rows trước
  onboard time.
- Omitted end: resolved common static cutoff.
- Không gửi train/validation/test split; split ownership thuộc predictEngine Phase 4.

Cho mỗi configured instrument, profile expand các selection phù hợp capability:

```text
candles(interval_seconds=60)
market_statistics(duration_code=PT1M, feature_schema_version=1)
funding                                  # derivatives only
open_interest(resolution_seconds=60)     # realtime observations
open_interest(resolution_seconds=300)    # historical native observations
```

Exact selection list phải được validate trước khi tạo job, nằm dưới `export_max_selections`, và được
persist trong request/manifest. Unsupported capability làm request fail; không silent-drop. Zero-row
selection vẫn hợp lệ và phải hiện trong manifest.

Không thêm raw aggTrade, candle 5m/15m hoặc statistics PT5M/PT15M vào export. PT1H/P1D/P1W/P1M/P1Y
không thuộc canonical Phase-3.5 input; caller vẫn có thể dùng Phase-9 explicit export nếu cần chúng
cho mục đích khác.

### 6.3. Manifest lifecycle block

Phase 11 bump manifest contract cho profile export bằng một versioned lifecycle block, giữ tương
thích đọc với Phase-9 manifest hiện có. Block này ghi:

- profile name/version và exact expanded request;
- evaluation time được freeze khi resolve request;
- static policy values đã dùng;
- per-selection static cutoff;
- resolved common static cutoff và requested/resolved range.

Manifest không tuyên bố range gap-free hoặc model-ready. Hai lần export cùng logical range nhưng dùng
static policy/profile version khác phải có lineage phân biệt được.

## 7. Derived candle intervals cho API thường

### 7.1. Public contract

REST `GET /v1/candles` và MCP `get_candles` hỗ trợ allowlist mặc định:

```text
60   # stored authoritative 1m
300  # derived 5m
900  # derived 15m
```

`interval_seconds=60` giữ exact query hiện tại. `300` và `900` được aggregate từ stored candle 60s;
không gọi Binance và không đọc một native 5m/15m series khác.

### 7.2. Aggregation semantics

Bucket căn theo UTC epoch. Với mỗi full child set:

```text
open                   = open của child đầu tiên
high                   = max(child.high)
low                    = min(child.low)
close                  = close của child cuối cùng
base_volume            = sum
quote_volume           = sum khi mọi child có value, ngược lại null
trade_count            = sum khi mọi child có value, ngược lại null
taker_buy_base_volume  = sum khi mọi child có value, ngược lại null
taker_buy_quote_volume = sum khi mọi child có value, ngược lại null
source                 = derived_1m
```

Default `include_open=false` chỉ trả bucket có đủ 5 hoặc 15 closed/static children. Thiếu một child
thì không tạo candle giả và không trả partial bucket như một closed candle. Gap liên quan tiếp tục
được tìm qua gap interface.

Với `include_open=true`, API có thể trả current bucket từ các elapsed, consecutive 1m children và
phải đánh dấu `is_closed=false`; nó không bao giờ được export hoặc dùng như static training data.

Range vẫn là UTC half-open. Chỉ trả bucket có `bucket_start >= start`; closed result còn phải có
`bucket_end <= end`. Cursor fingerprint chứa requested interval và giữ keyset/snapshot semantics hiện
hành.

### 7.3. Static và retention inheritance

Derived candle không có lifecycle hoặc retention riêng. Một 5m/15m bucket chỉ static khi mọi child 1m
static. Repair child 1m tự làm kết quả query lần sau thay đổi; không có derived row cần invalidate.

### 7.4. Export boundary

Phase-9/11 training export vẫn chỉ chấp nhận candle interval 60. API derived interval không được tái sử
dụng để silently tạo Parquet 5m/15m. Phase 3.5 chịu trách nhiệm rolling feature windows từ export 1m.

## 8. Gap và coverage policy

- Static không đồng nghĩa gap-free.
- Historian tiếp tục ghi known gaps và coverage namespace vào manifest.
- Không block toàn range vì từng micro-gap đã nằm trong static history.
- Candle/PT1M statistics gap liên tiếp từ 5 phút trở lên phải xuất hiện như anomaly segment trong
  downstream coverage evidence; threshold này thuộc Phase 3.5 config, không thay đổi lifecycle row.
- Funding/OI/context thiếu không làm export thất bại nếu source contract cho phép sparse/zero rows.
- Historian không quyết định row nào eligible cho model.

## 9. Export cleanup

- Failed/abandoned staging giữ cleanup mặc định 24 giờ.
- Completed export không tự xóa theo timer.
- Chỉ explicit cleanup sau khi Phase 3.5 đã verify artifact checksums, publish immutable dataset và
  lưu source export ID/manifest checksum trong dataset lineage.
- Phase 3.5 áp hard cap 25 GiB cho toàn bộ dataset directory. Historian export phải nằm cùng data-root
  workflow để free-space preflight tính cả source artifacts đang tồn tại; nếu disk không đủ thì báo
  exact shortfall cho operator dọn, không áp fixed post-publish reserve.
- Cleanup xóa file, set `deleted_at` và giữ audit metadata/manifest trong database như Phase 9.
- predictEngine không gọi ngược Historian để cleanup; operator/orchestrator thực hiện bước này.

## 10. Error handling

Phase 11 cần stable error codes ít nhất cho:

- requested end vượt common static cutoff;
- training profile chứa unsupported instrument/data capability;
- expanded selection count vượt giới hạn;
- derived interval không thuộc allowlist hoặc không chia hết cho 60;
- invalid/unaligned range không thể chứa một full derived bucket;
- child candle duplicate/out-of-order;
- partial current bucket được yêu cầu như closed data;
- data root hoặc mount target không an toàn/không ghi được.

REST và MCP phải map cùng domain error, không tự triển khai aggregation hoặc static logic riêng.

## 11. Observability và evidence

Data health phải hiển thị riêng:

- active runtime profile;
- latest static cutoff theo required selection và common static cutoff;
- trạng thái cutoff `pending|current|unavailable`; refresh thất bại phải xóa snapshot cũ và phát
  aggregate issue `static_cutoff_unavailable`, không quảng bá cutoff stale như còn current;
- archive grace/finality lag;
- training export profile expansion/status;
- raw trade collector intentionally disabled, không báo nó như worker failure;
- derived candle query failures/omitted incomplete bucket count ở aggregate level, không log từng
  minute gap như lỗi hệ thống.

Phase 11 chỉ cung cấp auditable source manifest. Coverage evidence cho model chỉ tồn tại sau khi
Phase 3.5 chạy trên dữ liệu thật và sinh coverage report.

## 12. Verification strategy

Implementation plan phải có test cho:

1. static predicate dùng injected clock và đúng default 0s/72h/10d;
2. một identity chỉ có một effective lifecycle state, còn nhiều resolution/version cùng timestamp
   vẫn hợp lệ;
3. training profile không start raw trade collector nhưng archive/statistics/export vẫn hoạt động;
4. profile expansion deterministic, persisted và không silent-drop capability;
5. omitted end resolve đúng common static cutoff; explicit future/non-static end bị từ chối;
6. REST/MCP parity cho 1m/5m/15m;
7. OHLCV aggregation, UTC alignment, nullable sums, incomplete child và open bucket semantics;
8. export vẫn từ chối candle 300/900 và raw aggTrade;
9. Docker/Windows host path mapping không hard-code trong Python;
10. completed export chỉ bị xóa qua explicit cleanup.

## 13. Exit criteria

- Một configured command/request tạo được canonical full training export cho BTC target và ETH/SOL
  context trong một snapshot.
- Export chỉ chứa candle 1m, PT1M statistics, funding và native OI; raw aggTrade không được lưu trong
  training profile và không được export.
- Common static cutoff/config được ghi vào versioned manifest lifecycle block và health, reproducible
  tại evaluation time.
- REST/MCP candle query trả 5m/15m derived đúng từ 1m mà không persist duplicate series.
- Micro-gap không block toàn static range; manifest vẫn bảo toàn gaps/coverage.
- Phase 3.5 có thể consume export directory hoàn toàn bằng file/manifest, không cần database access
  hoặc Historian network client.
