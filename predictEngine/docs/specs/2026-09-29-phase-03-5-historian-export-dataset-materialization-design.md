# Thiết kế Phase 3.5 — Historian Export Dataset Materialization

**Ngày:** 2026-09-29
**Trạng thái:** Design đã thống nhất trong trao đổi, chờ review file trước khi viết implementation plan.

## 1. Mục tiêu

Phase 3.5 nối artifact boundary đã tồn tại giữa Historian Phase 9/11 và predictEngine Phase 1–3:

```text
Historian export manifest + Parquet
                 ↓
            MarketDataBatch
                 ↓
           PointInTimeView
                 ↓
     FeatureRow tại từng decision_time
                 ↓
       feature variants + outcome bars
                 ↓
      immutable Phase 3 dataset artifact
```

Phase này tạo dataset có thể đưa thẳng vào Phase 4–6, cùng source lineage và coverage evidence. Nó
không tự gọi Historian, Binance hoặc database; external operator/orchestrator truyền export directory
và config vào một local entrypoint.

Phase 3.5 không kết thúc ở mức thư viện hoặc test fixture. Deliverable bắt buộc của phase là chạy
entrypoint trên completed Historian export thật, publish canonical dataset thật dưới data root và ghi
coverage/size evidence của lần materialization đó. Dataset binary nằm ngoài Git.

## 2. Boundary và non-goals

Phase 3.5 sở hữu:

- verify Historian manifest, artifact paths, schemas và SHA-256;
- đọc Historian Parquet thành canonical `MarketDataBatch`;
- materialize point-in-time features, natural/simulated variants và strict outcomes;
- ghi immutable dataset cùng coverage report và source lineage;
- xử lý multi-year input theo bounded-memory shards.
- thực hiện canonical real-data materialization và kiểm soát toàn bộ storage budget.

Phase 3.5 không sở hữu:

- Historian scheduling, pagination, retry, archive download hoặc export cleanup;
- raw Binance aggTrade archive;
- primary/fallback routing;
- `ModelInputContract` selection;
- walk-forward folds, locked OOS boundary hoặc model training;
- candle 5m/15m files. Các window này được tính từ candle/statistics 1m.

Phase 4 mới freeze candidate `ModelInputContract` và materialize model-relative populations. Global
`FeatureRow.quality_tier`/`gap_profile` trong Phase 3.5 chỉ là diagnostics.

## 3. Phương án kiến trúc

### 3.1. Phương án được chọn

Thêm một file-backed `HistorianExportSource` độc lập với `ArchiveFileSource` và
`HistorianServiceSource`:

- `ArchiveFileSource` tiếp tục chỉ đọc Binance aggTrade ZIP.
- `HistorianServiceSource` tiếp tục normalize payload đã được caller materialize.
- `HistorianExportSource` hiểu đúng Phase-9/11 manifest và Parquet schemas.

Source mới phát các `MarketDataBatch` chuẩn, sau đó tái sử dụng nguyên vẹn Phase 2 feature pipeline,
Phase 3 label/dataset semantics. `InputSource` có identity mới `historian_export`; không giả export file
là live service payload.

Full history được xử lý theo decision shards có overlap, không tạo một `PointInTimeView` chứa toàn bộ
nhiều năm Pydantic records và không giữ toàn bộ `DatasetBuildResult` trong RAM.

### 3.2. Phương án không chọn

- Không đọc thẳng PostgreSQL của Historian.
- Không chuyển toàn bộ Parquet thành một JSON payload cho `HistorianServiceSource`.
- Không build một global in-memory `PointInTimeView` cho dataset từ 2020.
- Không yêu cầu Historian materialize candle 5m/15m hoặc feature rows.
- Không để Phase 3.5 chọn feature subset cuối cùng theo primary/fallback model.

## 4. Canonical input

### 4.1. Export package bắt buộc

Input là một completed Historian export directory có:

- canonical manifest;
- artifacts được manifest tham chiếu;
- exact schema version, byte size và SHA-256 khớp;
- request/snapshot/source cutoff và instrument metadata;
- selection summaries cùng known gaps.

Canonical `training_full_v1` package gồm, cho target/context instruments:

```text
candles interval=60
market_statistics duration=PT1M schema=1
funding settlements
open_interest resolution=60
open_interest resolution=300
```

Raw aggTrade, candle 300/900 và PT5M/PT15M không phải input requirement.

### 4.2. Canonical research config đầu tiên

- Prediction target: Binance USD-M perpetual `BTCUSDT`.
- Context: Binance USD-M perpetual `ETHUSDT`, `SOLUSDT`.
- Decision cadence: 1 phút.
- Label horizons: 5, 15 và 60 phút.
- Maximum feature lookback hiện hành: 60 phút.
- Effective outcome lookahead: `max(horizons) + 1m = 61 phút`.
- Preferred source start: `2020-01-01T00:00:00Z`.
- Source end: Historian common static cutoff đã freeze trong export manifest.

Context instrument chưa onboard hoặc thiếu history không làm core target biến mất. Nó tạo missing
mask/age/coverage đúng semantics hiện hành. Funding và OI cũng là optional/enriched families, không
phải universal prerequisite để tạo một target feature row.

## 5. Manifest verification và source identity

Reader phải fail closed trước khi đọc logical rows nếu:

- manifest không canonical/không support version;
- artifact path thoát export root, là symlink hoặc không nằm trong manifest;
- file size/SHA-256 không khớp;
- Arrow schema/schema metadata không khớp selection;
- duplicate selection/artifact identity;
- source directory chưa phải final atomically-published directory hoặc thiếu completed manifest;
- request chứa raw aggTrade hoặc unsupported candle/statistics shape cho canonical run.

Dataset source identity là content identity, không chỉ là một path:

```text
source_snapshot_id = historian-export:<export_id>:<manifest_sha256>
```

Phase 3.5 copy canonical source manifest vào dataset artifact để dataset vẫn audit được sau khi
Historian completed export files bị explicit cleanup.

## 6. Parquet → `MarketDataBatch`

### 6.1. Mapping

Mỗi selection/instrument được stream thành các bounded batches, giữ exact Decimal/timestamp/source
semantics:

| Historian dataset | predictEngine record |
|---|---|
| `candles.v1` | `CandleRecord` |
| `funding.v1` | `FundingRecord` |
| `open_interest.v1` | `OpenInterestRecord` |
| `market_statistics.v1` | `MarketStatisticsRecord` |

`MarketDataBatch` phải giữ:

- `input_source=historian_export`;
- exact instrument key và data kind;
- source cutoff từ verified export snapshot/selection;
- gaps giao với batch/shard;
- deterministic batch coverage derived từ selection semantics, không từ việc file đọc thành công.

File verification là integrity evidence; nó không biến partial market coverage thành complete.

### 6.2. Coverage mapping

- Dense candle/PT1M selection không có known gap trong shard: `COMPLETE`.
- Dense selection có gap giao shard: `PARTIAL`.
- Funding/OI có observation hợp lệ nhưng không dense theo từng phút: `SPARSE`.
- Zero-row selection: `MISSING`, trừ khi manifest/source capability khai báo `UNAVAILABLE`.
- Statistics giữ native namespace coverage trong record; batch coverage không được overwrite nó.

Micro-gap vẫn được giữ trong `DataGap`, nhưng không làm reader fail và không tự loại cả shard.

## 7. Bounded-memory materialization

### 7.1. Storage budget bắt buộc

Ổ `D:` còn khoảng 33 GiB tại thời điểm thiết kế. Canonical Phase-3.5 run có một hard limit:

```text
max_dataset_bytes = 25 GiB = 26_843_545_600 bytes
```

`max_dataset_bytes` áp dụng cho toàn bộ final dataset directory, không chỉ `dataset.parquet`: Parquet,
omissions, coverage, manifest và copied source manifest đều được tính. Available space được đo trên
volume chứa output sau khi Historian source export đã tồn tại; không áp một mức free-space reserve cố
định sau publish.

Materializer phải:

- chạy preflight estimate từ schemas, configured decision range/horizons/scenario set và sample row
  groups trước khi full write;
- so sánh projected required bytes với actual available bytes trước full write;
- stream thẳng từ source artifacts vào một staging dataset trên cùng volume, không copy toàn bộ input
  hoặc tạo intermediate uncompressed dataset;
- dùng Parquet Zstandard và bounded row groups;
- kiểm tra cumulative bytes sau mỗi closed row group/file;
- fail bằng `dataset_size_budget_exceeded` nếu artifact dự kiến vượt 25 GiB; nếu ổ đĩa hiện không đủ
  cho projected/actual write thì fail bằng `dataset_disk_space_insufficient`, báo required/available/
  shortfall bytes để người dùng dọn ổ, xóa staging an toàn và không publish partial dataset;
- báo projected/actual bytes theo dataset component và row/variant/horizon counts để operator biết
  phần nào chiếm dung lượng.

Không được tự rút ngắn history, bỏ horizon, bỏ feature variant, giảm precision hoặc đổi scenario set
để ép vừa 25 GiB. Những thay đổi đó làm đổi research contract và chỉ được thực hiện bằng config/version
mới do người dùng chọn. Atomic rename trên cùng volume không tạo bản copy thứ hai của final dataset.

### 7.2. Decision shards

Canonical implementation dùng monthly decision shards. Mỗi shard có ba vùng:

```text
[feature overlap 60m] [decision interval] [outcome overlap 61m]
```

Reader chỉ load records cần cho vùng mở rộng đó cùng last-known funding/OI observation cần thiết trước
feature overlap. `PointInTimeView` được tạo mới cho từng shard và giải phóng sau khi shard đã được
materialize.

Decision times thuộc đúng shard interval, nên overlap không được sinh duplicate example. Stable base
example/variant IDs phải giống hệt dù đổi physical shard size.

### 7.3. Ordering và dedupe

- Input artifacts được đọc theo manifest order và record identity order.
- Duplicate logical identity giữa parts/selections là hard error.
- Context và target instruments cùng nằm trong view, nhưng chỉ configured target instruments sinh
  dataset examples.
- Decision start thực tế là minute đầu tiên có đủ configured feature lookback.
- Decision end thực tế phải để toàn bộ 61 phút outcome lookahead nằm trước source end.

## 8. Feature và label materialization

### 8.1. Không cần candle 5m/15m

Phase 2 đã tính các windows từ minute bars/PT1M statistics:

- returns: 1m, 5m, 15m, 60m;
- volatility: 5m, 15m, 60m;
- imbalance: 1m, 5m, 15m;
- OI change: 5m, 15m, 60m;
- context return: 5m, 15m, 60m.

Phase 3 labels 5m/15m/60m dùng `h+1` consecutive one-minute outcome bars. Candle 5m/15m riêng vừa
không cần vừa không đủ để kiểm tra minute continuity và realized risk.

### 8.2. Feature rows

Cho mỗi target `instrument × decision_time`:

1. build original/natural `FeatureRow` bằng existing `FeaturePipeline`;
2. giữ values, missing masks, ages, per-feature/family coverage, source quality, global tier/profile;
3. không recompute feature từ dữ liệu sau decision time;
4. không omit row chỉ vì optional funding/OI/context thiếu;
5. row mất price/time anchor có thể thành `UNAVAILABLE` theo Phase-2 contract và bị Phase 3 omit.

### 8.3. Variants

- Original/natural-gap variant phản ánh observations thật trong export.
- Simulated variants chỉ hide/stale input tại hoặc trước decision time theo versioned scenario set.
- Không tạo synthetic price, funding, OI, return hoặc outcome.
- Mọi variant của cùng base example dùng chung strict target và stable scenario lineage.
- Phase 3.5 không gọi variant nào là primary hoặc fallback eligible.

### 8.4. Outcomes

Outcome source luôn là closed candle 1m của target instrument. Với horizon `h`, phải có đủ `h+1`
consecutive bars và execution proxy hợp lệ. Thiếu ground truth làm omit toàn bộ variants của base
example/horizon với stable reason; không forward-fill.

## 9. Streaming dataset publication

Current `DatasetBuilder`/`DatasetWriter` semantics được giữ, nhưng Phase 3.5 cần một bounded-memory
orchestrator/writer:

1. materialize một decision shard;
2. build examples/omissions theo existing Phase-3 rules;
3. append deterministic Parquet row groups và omissions records vào staging;
4. cập nhật incremental logical digests/counts/distributions;
5. sau shard cuối, finalize manifest và content-derived dataset ID;
6. verify files rồi atomic rename staging directory.

Changing shard size không được đổi logical row order, digest hoặc dataset ID.

Canonical output tại `D:\AIproject\predict-engine\datasets\<dataset_id>\`:

```text
dataset.parquet
manifest.json
omissions.jsonl
coverage.json
source-manifest.json
```

Python code nhận output root qua config/CLI và không hard-code Windows drive.

Final manifest phải ghi `dataset_byte_size`, byte size theo component, configured 25-GiB cap,
available bytes tại preflight/publication và compression settings. Các performance-only batch/shard sizes không thuộc
logical dataset identity; compression/config làm thay đổi physical artifact checksum nhưng không được
làm thay đổi logical row digest.

## 10. Dataset manifest và cleanup receipt

Dataset manifest hiện hành được mở rộng để giữ ít nhất:

- Historian export ID;
- canonical source manifest SHA-256;
- source artifact IDs/checksums;
- resolved source/decision start-end;
- target/context instrument lists;
- feature/label/cost/scenario versions;
- coverage report và copied source-manifest checksums;
- logical rows/omissions và Parquet checksums hiện có.

Một successfully published dataset với các checksum trên là consumption receipt. Sau đó
operator/orchestrator có thể gọi Historian explicit cleanup. Phase 3.5 không gọi network và không xóa
source export directory.

## 11. Coverage evidence

`coverage.json` là evidence của một lần chạy dữ liệu thật, không phải tuyên bố tự động rằng dữ liệu
đủ cho mọi model. Nó phải báo ít nhất:

- row/time bounds/checksum theo selection, instrument và native resolution/duration;
- expected/observed dense-minute counts cho candle/PT1M statistics;
- known gap count, total duration, longest contiguous gap và anomaly segments từ 5 phút;
- funding/OI observation counts, first/last time, age và native-resolution distributions;
- feature missing/coverage/age distributions theo family và instrument;
- candidate decision count, produced base examples/variants và omission reasons theo horizon;
- source/static cutoff cùng feature lookback/outcome truncation ở hai biên;
- context availability theo thời gian, bao gồm pre-onboard periods.

Funding/OI không bị đánh giá như dense one-minute series. Một missing optional family không làm report
fail; report chỉ mô tả sự thật để Phase 4 thiết kế/freeze `ModelInputContract`.

Phase 11 + Phase 3.5 code chưa phải coverage evidence. Chỉ artifact từ real-data run đã verify mới là
evidence.

## 12. Error handling và restart

Stable failures tối thiểu:

- source manifest/artifact checksum/schema/path invalid;
- required canonical selection missing hoặc duplicate;
- input record duplicate/out-of-order/type mismatch;
- source range không đủ feature/outcome boundary;
- shard overlap sinh duplicate example;
- feature schema/version bị mixed;
- no valid examples;
- output dataset ID đã tồn tại;
- insufficient disk hoặc atomic publication failure.

Failure không được publish partial dataset. Staging có thể bị xóa/rebuild; completed dataset không bị
overwrite. Restart chạy lại từ immutable source tạo cùng logical digests/dataset ID, dù không bắt buộc
resume giữa một Parquet file đang viết.

## 13. CLI/application boundary

Phase 3.5 cung cấp một local command/application service nhận:

- source export directory;
- dataset output root;
- target/context instruments;
- optional decision start/end nằm trong verified source range;
- feature, label, cost và missingness scenario configs;
- shard/batch sizing chỉ ảnh hưởng performance, không ảnh hưởng identity.

Command không nhận Historian URL/API key và không tải artifact. Transport/scheduling nằm ngoài
predictEngine đúng roadmap boundary.

Canonical phase completion command phải chạy trên real export, không dùng fixture, và in ra ít nhất:

- dataset ID/path và total byte size;
- source export ID/manifest checksum;
- decision/example/variant/omission counts;
- coverage report path/checksum;
- remaining free space;
- explicit statement rằng artifact nằm dưới 25-GiB cap.

## 14. Verification strategy

Implementation plan phải có test cho:

1. manifest/path/schema/checksum verification fail closed;
2. exact Parquet decimal/timestamp/source mapping vào mọi `MarketDataBatch` kind;
3. gap/coverage mapping không nhầm file integrity với market completeness;
4. 1m input tạo đúng rolling 5m/15m/60m features mà không cần candle 5m/15m;
5. strict `h+1` outcome continuity và omission behavior;
6. target/context separation và optional pre-onboard context;
7. natural/simulated variants giữ chung target, stable IDs và không tạo synthetic values;
8. monthly shard overlap không duplicate/mất decision time;
9. đổi shard/batch size vẫn cho cùng logical digests/dataset ID;
10. bounded-memory writer, atomic publication, existing-artifact refusal và disk failure;
11. coverage report dense-vs-sparse semantics và anomaly threshold 5 phút;
12. dataset lineage đủ để explicit cleanup source export mà vẫn audit độc lập;
13. Phase 3.5 không có HTTP/MCP/database/Binance client hoặc model-role selector.
14. preflight/streaming writer enforce 25-GiB dataset cap và báo exact disk shortfall khi available
    space không đủ;
15. vượt estimate hoặc actual budget không silent-truncate history/horizon/variant và không publish
    partial artifact;
16. canonical acceptance chạy trên real Historian export và ghi size/coverage evidence ngoài Git.

## 15. Downstream Phase-4 handoff đã chốt

Phase 3.5 không tạo folds hoặc chọn model, nhưng artifact phải đủ thông tin để canonical Phase-4 run
dùng các default đã thống nhất:

- locked OOS là 180 ngày static cuối cùng của dataset;
- expanding minimum train span 365 ngày;
- validation span 30 ngày, step span 90 ngày;
- minimum evaluable folds là 8, mục tiêu report 12–24 khi history cho phép;
- purge/gap/embargo lấy từ effective lookahead 61 phút, không nhập một giá trị ngắn hơn.

Định hướng `ModelInputContract` đầu tiên cũng thuộc Phase 4, không được encode thành Phase-3.5 filter:

- contract riêng theo `task × horizon × role × model_version`;
- core candidates bắt đầu từ price/return, volatility/range, liquidity và trade activity/flow có
  coverage đủ;
- funding, OI và context bắt đầu như optional enriched challengers, chỉ promote qua ablation/OOS;
- fallback có thể support contracted missing/stale auxiliary families nhưng không support mất
  price/time anchor;
- feature mà model không dùng không được tự làm row mất primary eligibility.

Coverage report là input để Phase 4 xác nhận hoặc sửa các candidate contract này; nó không tự freeze
contract.

## 16. Exit criteria

- Một local command biến completed `training_full_v1` export thành immutable Phase-3 dataset.
- Dataset dùng decision cadence 1m, features từ 1m/PT1M và labels 5m/15m/60m đúng point-in-time.
- Multi-year input được xử lý bounded-memory; physical shard size không đổi logical artifact identity.
- Dataset giữ source manifest/checksums, coverage evidence, omissions và variant lineage.
- Canonical real-data dataset đã được materialize dưới `D:\AIproject\predict-engine\datasets`, toàn bộ
  directory không vượt 25 GiB; nếu disk không đủ thì phase dừng sạch và báo số byte cần dọn.
- Missing optional funding/OI/context không bị biến thành dataset-wide failure.
- Không có primary/fallback selection hoặc concrete `ModelInputContract` trong Phase 3.5.
- Phase 4 có đủ per-feature health và coverage evidence để nghiên cứu rồi freeze contract riêng cho
  từng `task × horizon × role × model_version`.
