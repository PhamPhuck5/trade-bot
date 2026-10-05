# Phase 3.5 report — Dataset output/export contract

Ngày đối chiếu: 2026-10-05.

Đây là contract bàn giao dữ liệu của predictEngine Phase 3.5 cho Phase 3.6 và
Phase 4–6, cùng receipt real-data acceptance của snapshot hiện hành. Contract được
đối chiếu với spec Phase 0–3.5 và implementation trên nhánh
`feature/predict-engine-phase-3-5-dataset-materialization`, revision `07587ec`.
Không giả định main đã merge implementation này. Không thêm schema máy, API hay
thay đổi hành vi pipeline bằng tài liệu này.

Review cuối đã chốt và sửa một lượt ba finding Important: bind coin/series của
source, chặn replay sparse vượt bảy ngày và sửa accounting projection dung lượng.
226 tests PredictEngine pass; Historian 871 pass / 193 skip / 8 e2e deselect;
Ruff/mypy pass. Kiểm tra lại identity/series toàn bộ 2,133,621 source rows pass.
Dataset thật không đổi bytes/labels hay generation revision `07587ec`.
Chi tiết, giới hạn coverage và Minor đã defer nằm trong
[real-data acceptance](../acceptance/2026-09-29-phase-03-5-real-data.md).

## 1. Hai output boundary khác nhau

Historian xuất market data; predictEngine Phase 3.5 xuất training dataset:

```text
Historian training_full_v1: manifest + market-data Parquet
    → MarketDataBatch → PointInTimeView → FeatureRow tại decision_time
    → observed/natural variants + strict candle outcomes
    → Phase 3.5: dataset.parquet + manifest + omissions + coverage + source manifest
```

Phase sau nhận **dataset directory đã publish**, không nhận Docker volume,
PostgreSQL connection, archive ZIP hoặc một `MarketDataBatch` in-memory.
predictEngine không tự gọi Historian/Binance hoặc tải dữ liệu.

Historian profile có 5 selections cho mỗi instrument: candle 60s, statistics
`PT1M` schema 1, funding, native OI 60s và native OI 300s; default 3 instruments
là 15 selections trong cùng snapshot. Không xuất raw aggTrades. Statistics có
namespace trades được Historian tính từ aggTrades, nhưng không phải raw trades.
Funding/OI có thể sparse hoặc zero-row; có selection không có nghĩa là có đủ
lịch sử quan sát. Context có thể thiếu hoặc chưa onboard.

## 2. Package được bàn giao

```text
D:\AIproject\predict-engine\datasets\<dataset_id>\
├── dataset.parquet       # long-format features + targets
├── manifest.json         # DatasetManifest schema_version=4
├── omissions.jsonl       # lý do example/horizon/variant không được xuất
├── coverage.json         # CoverageReport version=1
└── source-manifest.json  # bản manifest Historian đã verify, version=2
```

| File | Consumer dùng để làm gì |
|---|---|
| `dataset.parquet` | Chọn feature/health columns và target cho từng task × horizon |
| `manifest.json` | Khóa versions, lineage, schema, row counts, checksums và size |
| `omissions.jsonl` | Audit selection bias và phần ground truth/anchor không dùng được |
| `coverage.json` | Đọc evidence về coverage, missingness, age và counts |
| `source-manifest.json` | Audit nguồn, schema, static cutoffs, gaps và source artifact checksums |

Chỉ dùng final directory; không đọc `.dataset-staging-*`. Publish bằng atomic
rename trên cùng volume. Dataset đã tồn tại không bị overwrite.
`dataset_id` là 24 ký tự hex từ content identity; không dùng path hoặc timestamp
đặt tên làm dataset identity.

Default hard cap là **25 GiB = 26,843,545,600 bytes cho cả 5 file**, không chỉ
Parquet. Operator hiện cho phép tối đa 30,000,000,000 bytes tổng PGDATA và scoped
archive/export/dataset; effective dataset cap có thể thấp hơn 25 GiB và phải đọc
`manifest.max_dataset_bytes`. Không có reserve bắt buộc 8 GiB. Thiếu disk/cap thì
fail sạch, không tự bỏ history, horizon, precision hay variants để vừa ổ đĩa.

## 3. Canonical configuration và thời gian

| Thuộc tính | Canonical run hiện hành |
|---|---|
| Target sinh rows/labels | `binance:usd_m_perpetual:BTCUSDT` |
| Context chỉ cung cấp features | `binance:usd_m_perpetual:ETHUSDT`, `...:SOLUSDT` |
| Decision cadence | 1 phút, UTC, minute-aligned |
| Feature version | `market_v1` |
| Feature lookback theo config | 60 phút |
| Label version / decision policy | `label_v1` / `feature_as_of_v1` |
| Horizons | `[5,15,60]` phút, configurable |
| Execution proxy | `next_minute_vwap_v1` |
| Effective lookahead | `max(horizons)+1 = 61` phút |
| Cost version | `research_cost_v1`: 10 bps round-trip + 5 bps margin |
| Scenario set | `gap_scenarios_v1`, `scenarios=[]` trong canonical config |
| Physical processing | Calendar-month decision shards, Zstandard Parquet |

Source range là UTC half-open `[request.start, request.end)` đã freeze trong
Historian manifest. Preferred start dài hạn là 2020-01-01 hoặc onboarding thực tế.
Sau khi backup/xóa volume cũ, operator chọn clean restart ba coin từ 2026-01-01.
Lượt hiện hành dùng completed export `198d7990-de7b-4866-b472-a33c206e8b01`,
freeze range `[2026-01-01T00:00:00Z,2026-09-04T16:33:00Z)`. Đây là cấu hình
của snapshot, không phải ngày hard-code trong contract hay claim đã có sáu năm.
Tiến độ và bằng chứng thực tế nằm trong
[real-data acceptance](../acceptance/2026-09-29-phase-03-5-real-data.md).

Planner mặc định chọn decision interval half-open:

```text
start = ceil_minute(source_start + configured_lookback)
end   = floor_minute(source_end - effective_lookahead)
decision_time ∈ [start,end), bước 1 phút
```

Config có thể chỉ định decision bounds hẹp hơn trong feasible interval, nhưng
không tự động rút ngắn canonical full run để vượt acceptance. Trong **dataset
manifest**, `decision_start`/`decision_end` là min/max decision time của rows
thực sự xuất; `decision_end` ở đó là **inclusive maximum**, không phải exclusive
planner end. Omissions có thể làm hai biên khác nhau.

## 4. `dataset.parquet`: row và column contract

Một row là:

```text
instrument × decision_time × horizon_minutes × feature_variant
```

Không có một file 5m hoặc 15m riêng; lọc `horizon_minutes` để lấy training task.
Ba target direction/return/risk nằm cùng row, không tạo thêm row theo task.
Thứ tự deterministic:
`decision_time, (exchange,market_type,symbol), horizon_minutes, feature_variant_id`.

### 4.1. 22 cột nền

| Cột | Arrow type | Ý nghĩa |
|---|---|---|
| `base_example_id` | string | SHA-256 của instrument, decision time, horizon, label version |
| `feature_variant_id` | string | `original`, `natural:<gap_profile>` hoặc `simulated:<sha256>` |
| `variant_kind` | string | `original`, `natural_gap`, `simulated_gap` |
| `missingness_scenario_id` | string, có thể null | Chỉ non-null cho simulated variant |
| `exchange`, `market_type`, `symbol` | string | Public target identity; market type hiện là `usd_m_perpetual` |
| `decision_time` | timestamp[us, tz=UTC] | `FeatureRow.as_of`, thời điểm ra quyết định |
| `horizon_minutes` | int32 | Horizon của target bundle |
| `feature_set_version` | string | Feature pipeline version |
| `quality_tier` | string | `full`, `degraded`, `minimal`; unavailable bị omit |
| `gap_profile` | string | Global diagnostic profile, không phải model role |
| `quality_reasons` | string | JSON array được encode thành string, không phải Arrow list |
| `anchor_time` | timestamp[us, tz=UTC], có thể null ở schema | Timestamp của price anchor |
| `target_direction` | string | `up`, `flat`, `down` — giá trị serialize là lowercase |
| `target_forward_return` | float64 | Simple return, không phải phần trăm/bps |
| `target_realized_risk` | float64 | Realized log-return risk, không annualize |
| `direction_threshold_return` | float64 | Default 0.0015 = 15 bps |
| `entry_price`, `exit_price` | string | Decimal text của execution proxy, không phải float hay Arrow decimal |
| `label_end_time` | timestamp[us, tz=UTC] | Exclusive end của outcome window |
| `execution_proxy` | string | Proxy version đã dùng để sinh label |

Physical Arrow schema hiện khai báo các field `nullable=True`; không diễn giải
điều đó thành domain cho phép null tùy ý. Writer chỉ xuất successful examples
qua contracts. Consumer phải validate null/enum/range theo semantics, không chỉ
theo Arrow nullable flag.

`feature_variant_id` lặp giữa nhiều decisions/horizons; không dùng nó một mình
làm primary key. Trong một dataset, khóa row là
`(base_example_id, feature_variant_id)`. Cùng `base_example_id` có cùng strict
target ở mọi variant; các horizons khác nhau có base IDs khác nhau.

### 4.2. Năm companion columns cho mỗi feature `<name>`

| Pattern | Arrow type | Ý nghĩa |
|---|---|---|
| `f__<name>` | float64 | Giá trị feature; missing được persist bằng null |
| `m__<name>` | bool | `true` khi giá trị missing |
| `a__<name>` | float64, có thể null | Age theo giây, không có quan sát thì có thể null |
| `c__<name>` | float64 | Coverage trong `[0,1]` |
| `sq__<name>` | string | `verified`, `observed`, `provisional`, `derived`, `missing` |

Trong `FeatureRow` in-memory missing là `NaN`; writer chuyển nó thành Parquet
null. Khi materialize model matrix, giữ missing/NaN theo model contract; không
zero-fill toàn bộ. Với missing feature: `m__=true`, `sq__=missing`, `f__=null`.
Coverage và age mô tả observation semantics, không được suy từ file đọc thành công.

Ngoài ra có `fc__<family>` kiểu float64 `[0,1]` cho 10 families:
`return`, `volatility`, `range`, `liquidity`, `flow`, `trade_activity`, `funding`,
`open_interest`, `market_context`, `calendar`.

### 4.3. Feature catalog của default `market_v1`

| Family | Tên feature, trước khi thêm prefix |
|---|---|
| return | `return_1m`, `return_5m`, `return_15m`, `return_60m` |
| volatility | `vol_5m`, `vol_15m`, `vol_60m` |
| range | `range_1m` |
| liquidity | `log_quote_volume_1m`, `volume_ratio_5m`, `vwap_distance_1m` |
| flow | `imbalance_1m`, `imbalance_5m`, `imbalance_15m` |
| trade_activity | `log_agg_event_count_1m`, `log_underlying_trade_count_1m`, `underlying_per_agg_event_1m`, `log_mean_agg_quantity_1m`, `log_mean_agg_notional_1m`, `quantity_range_ratio_1m`, `notional_range_ratio_1m` |
| funding | `funding_rate`, `funding_age_seconds` |
| open_interest | `open_interest`, `oi_change_5m`, `oi_change_15m`, `oi_change_60m`, `oi_age_seconds` |
| market_context | `ctx_ETHUSDT_return_5m`, `ctx_ETHUSDT_return_15m`, `ctx_ETHUSDT_return_60m`, `ctx_SOLUSDT_return_5m`, `ctx_SOLUSDT_return_15m`, `ctx_SOLUSDT_return_60m` |
| calendar | `tod_sin`, `tod_cos`, `dow_sin`, `dow_cos` |

Default config có 38 features: `22 + 38×5 + 10 = 222` columns. Đây là catalog
của config hiện tại, **không phải fixed allowlist cho mọi model hoặc version**.
Lấy ordered column list thực tế từ `manifest.columns` và đối chiếu Parquet
schema. Các feature names được writer duyệt sorted; không tự suy thứ tự vector
từ thứ tự bảng trên.

Không đưa checksum, sequence IDs, archive IDs hoặc current instrument metadata
vào predictors. Metadata nguồn hiện tại không trở thành point-in-time feature.

## 5. Point-in-time và strict label semantics

Features chỉ dùng records available tại/trước `decision_time`:

- Closed candle: `max(close_time,received_time) <= decision_time`.
- Funding/OI: `received_time <= decision_time`; last-known value đi cùng age.
- Final PT1M statistics: `max(end_time,source_cutoff) <= decision_time`.
  `computed_at` là lineage, không thay thế availability bằng thời điểm backfill.
- Không dùng outcome để sửa features; 5m/15m/60m windows tính từ minute inputs.

Strict outcomes chỉ dùng **closed target candles 60s**, không lấy statistics làm
label và không lấy context candles làm target. Với horizon `h`, cần đủ `h+1`
consecutive bars bắt đầu ở `decision_time + i phút`, `i=0..h`:

```text
p_i = quote_volume_i / base_volume_i
entry_price = p_0       của [decision_time, decision_time+1m)
exit_price  = p_h       của [decision_time+h, decision_time+h+1m)
label_end_time = decision_time + (h+1)m
target_forward_return = exit_price/entry_price - 1
target_realized_risk = sqrt(sum(log(p_i/p_(i-1))^2, i=1..h))
```

VWAP thiếu, base volume không đủ để tạo giá hoặc outcome continuity/coverage
không đủ thì omit; không silently fallback sang close hay fill outcome.
`up` nếu return `> threshold`, `down` nếu `< -threshold`, còn lại `flat`, kể cả
đúng bằng threshold. Cost/margin là research assumptions, không phải trading
profitability/cost production. Đổi proxy/cost/labels phải tạo version/artifact mới.

## 6. Variants và `omissions.jsonl`

Default `scenarios=[]`: mỗi decision có **một observed variant**, là `original`
nếu `full + gap_profile=none`, còn lại là `natural_gap`. Không sinh đồng thời cả
original và natural cho cùng một observed feature row; không bắt buộc có simulated
rows trong canonical artifact. Simulation là opt-in config cho lượt riêng; chỉ
thay input, không thay strict targets.

Global `gap_profile` values:
`none`, `missing_trade_activity`, `missing_funding`, `missing_open_interest`,
`missing_market_context`, `partial_core_window`, `multi_family_gap`.
Thiếu optional family không tự loại row nếu price/time anchor vẫn an toàn.
`quality_tier`/`gap_profile` không chọn primary hoặc fallback.

Mỗi dòng UTF-8 JSONL trong `omissions.jsonl` là một `OmittedExample`, gồm đúng:

```text
base_example_id, feature_variant_id,
instrument {exchange,market_type,symbol},
decision_time, horizon_minutes, reason
```

Các reason hiện được code sinh:
`decision_time_not_minute_aligned`, `outcome_series_missing`,
`outcome_tail_incomplete`, `outcome_bar_missing`, `outcome_coverage_insufficient`,
`execution_price_missing`, `feature_row_unavailable`.
Outcome lỗi làm omit mọi variants của **base/horizon đó**, không nhất thiết
omit các horizon ngắn hơn có ground truth hợp lệ. Unavailable feature variant
bị omit riêng. File có thể rỗng nếu không có omissions.

## 7. `manifest.json`: version, identity và integrity

Phase 3.5 streaming output dùng `DatasetManifest.schema_version=4`; không nhầm
với legacy Phase-3 writer schema 3 chỉ có package 3 file. Historian source
manifest là một contract khác, `version=2`, không phải dataset schema version.

| Nhóm | Fields hiện được persist |
|---|---|
| Identity / nguồn | `schema_version`, `dataset_id`, `source_snapshot_id`, `code_revision`, `target_instruments`, `context_instruments`, `instruments`, `source_artifact_checksums` |
| Versions / labels | `feature_set_version`, `label_set_version`, `decision_policy_version`, `cost_model_version`, `missingness_scenario_set_version`, `execution_proxy`, `horizons_minutes`, `effective_lookahead_minutes`, `label_config_sha256`, `cost_config_sha256` |
| Rows / diagnostics | `row_count`, `omitted_count`, `decision_start`, `decision_end`, `columns`, `variant_kind_counts`, `gap_profile_counts`, `joint_distribution_counts`, `scenario_ids` |
| Digests / files | `logical_rows_sha256`, `logical_omissions_sha256`, `parquet_sha256`, `omissions_file_sha256`, `coverage_sha256`, `source_manifest_sha256` |
| Physical storage | `dataset_byte_size`, `component_byte_sizes`, `compression`, `max_dataset_bytes`, `available_bytes_at_preflight`, `available_bytes_after_publish` |

`source_snapshot_id = historian-export:<export_id>:<manifest_sha256>`.
`source_artifact_checksums` map source artifact UUID strings tới SHA-256.
`component_byte_sizes` gồm cả `manifest.json`; tổng bằng `dataset_byte_size`.
Không có manifest self-checksum bên trong manifest.

Streaming writer tính logical digests trên canonical JSON của từng flattened
row/omission cộng newline, theo ordered stream; không hash lại Parquet bytes
để gọi đó là logical digest. Dataset ID bao gồm source identity, code revision,
target/context, source checksums, feature/scenario version, label/cost config và
logical digests. Đổi shard/batch size không được đổi logical identity; physical
Parquet checksum có thể khác khi layout/compression khác.

Manifest giữ config hashes/versions nhưng **không nhúng toàn bộ preparation
config**. Downstream phải giữ config của lượt chạy cùng code revision trong
experiment lineage; copied source manifest không đủ để tự regenerate dataset
nếu đã xóa source Parquet. Nó đủ để audit nguồn/checksums, không thay raw inputs.

## 8. `coverage.json`: evidence, không phải eligibility

`CoverageReport.version=1` có các nhóm fields:

| Nhóm | Nội dung |
|---|---|
| Source | `source_export_id`, `source_manifest_sha256`, `source_start`, `source_end`, `source_cutoff` |
| `selections` | Exact selection key/type/instrument, expected dense minutes, observed count, first/last event time, known gap count/total seconds/longest gap, anomaly count, native resolution counts |
| `batches` | Read-time series counts, coverage-state batch counts, native resolution counts và gap count |
| `features` | Instrument/feature, observed/missing counts, coverage bins và age bins |
| `families` | Instrument/family và coverage bins |
| `instruments` | Public identity, onboard time, pre-onboard seconds |
| Counts | `candidate_decision_count`, `base_example_count`, `variant_count`, `example_count`, `omitted_count`, `variant_kind_counts`, `omission_counts_by_horizon`, `omission_reason_counts` |

Diễn giải counts đúng:

- `candidate_decision_count`: target × decision trước khi omit, chưa nhân horizon.
- `base_example_count`: successful unique instrument × decision × horizon.
- `variant_count`: successful unique instrument × decision × variant, chưa nhân horizon.
- `example_count`: số Parquet rows sau nhân horizon/variants, bằng manifest `row_count`.
- `omitted_count`: số JSONL records theo horizon/variant, không phải số phút mất dữ liệu.
- `features`/`families` quan sát successful variants một lần, không đếm lại theo
  horizon; không bao gồm toàn bộ candidate rows bị omit.
- `selections` lấy source manifest counts. `batches` là số records đọc qua các
  shards; overlap và sparse seeds có thể được đọc nhiều lần. Không coi batch
  counts là source unique counts hoặc duplicate market data.

Candle/statistics là dense-minute series; funding/OI là sparse/native series,
không đòi một observation mỗi phút. Expected dense minutes hiện tính trên toàn
request range, kể cả pre-onboard; đọc cùng `instruments` để không gọi mọi thiếu
trước onboarding là collection failure.

Anomaly threshold hiện là known gap duration `>=300` giây. Gap total/longest là
thống kê các gap records trong source manifest, không phải cam kết đã hợp nhất
mọi overlap hay tìm mọi gap không được source khai báo. Micro-gaps được bảo toàn,
không tự làm export fail hoặc đòi mọi phút dữ liệu phải hoàn hảo.

Coverage bins: `0`, `(0,0.5)`, `[0.5,0.95)`, `[0.95,1)`, `1`.
Age bins (giây): `missing`, `0-60`, `61-300`, `301-3600`, `>3600`;
đọc như categorical labels của implementation, không parse tên bin thành age
nguyên (raw ages có thể là float). Source static policy/cutoffs nằm trong
`source-manifest.json.lifecycle`, không phải thêm field giả vào coverage report.

## 9. CLI receipt và acceptance thật

CLI `predict-engine-prepare-dataset` nhận local source/output/config paths và
`--code-revision`. Thành công trả exit 0 và một JSON object qua stdout, gồm:

```text
dataset_id, dataset_path, dataset_byte_size,
source_export_id, source_manifest_sha256,
row_count, omitted_count, coverage_sha256,
available_bytes_after_publish, candidate_decision_count, variant_count
```

Đây là `DatasetPreparationReceipt`, không phải file thứ sáu bắt buộc trong
dataset directory. Operator có thể lưu receipt ngoài package như acceptance
evidence. Disk shortfall trả error cùng required/available/shortfall bytes; nếu
OS hết chỗ giữa compressed write, con số shortfall có thể chỉ là lower bound
chứ không phải estimate chính xác cho toàn phần còn lại.

Snapshot ba coin 2026 đã materialize thành dataset `0aa3e6db161885506c93509b`:
1,065,336 rows, 355,112 decisions/variants, zero omissions, 151,396,242 bytes.
Kiểm tra độc lập toàn artifact đã PASS; Task 9 real-data acceptance đạt cho snapshot này.
Receipt smoke 2020 cũ đã superseded. Dataset giữ ETH/SOL context dù chỉ BTC sinh
target rows; exact path, hashes và component sizes ở real-data acceptance record.

Không diễn giải gate cấu trúc thành model-ready: 852,294 rows là `minimal`,
213,042 là `degraded`, không có `full`. Funding/OI features đều missing: funding
được nhận sau decision range, OI native không có lịch sử trong snapshot này.
Global statistics cutoff lấy max các namespace (OI300 làm nhịp availability 5 phút),
nên nhiều return features missing dù source candle/PT1M dense. Phase 3.5 giữ
availability contract, không backdate, relabel quality hoặc chọn model.
Source span 246.69 ngày không đủ cho default multi-year folds của Phase 4.

## 10. Consumer gate cho phase sau

Trước khi dùng dataset, consumer phải:

1. Nhận exact immutable dataset directory/ID; từ chối staging, thiếu file hoặc
   unsupported schema/feature/label/proxy versions. Không chọn directory mới
   nhất tùy ý rồi coi đó là accepted research snapshot.
2. Kiểm SHA-256 của Parquet, omissions, coverage và copied source manifest theo
   dataset manifest; đối chiếu source manifest với source snapshot identity và
   source artifact checksums. Xác minh file sizes/tổng cap và Parquet row count.
3. Đối chiếu ordered `manifest.columns` với Arrow schema; validate key uniqueness,
   target/context, UTC timeline, horizon và enum/null/mask semantics. Không tự
   merge package legacy schema 3 với streaming schema 4.
4. Giữ features point-in-time, strict target chung giữa variants, và
   `label_end_time = decision_time + (horizon_minutes+1)m`. Không đưa `target_*`,
   `entry_price`, `exit_price`, `label_end_time` hay source IDs vào predictors.
5. Đọc coverage/omissions để hiểu population; không suy `full → primary` hoặc
   `natural_gap → fallback`. Chọn ordered predictors/companions/eligibility theo
   contract của candidate, không dùng mọi cột làm model input mặc định.
6. Phase 4 tạo temporal folds, giữ mọi variants của cùng base trong cùng fold,
   áp dụng purge/gap/embargo theo effective lookahead (default 61 phút), không
   random split. Record dataset/source/config/code checksums trong experiment.

Phase 3.6 chỉ nghiên cứu/propose input contracts theo spec riêng, không đọc
target values/execution outcomes/model metrics hay locked-OOS rows. Report
coverage hiện tổng hợp full materialization range, không tự có pre-OOS view;
không coi aggregate full-range evidence là đã đáp ứng research isolation.
Phase 4 mới review/freeze `ModelInputContract` và khóa populations/folds.
Phase 5 dùng frozen contracts để train/calibrate; Phase 6 đánh giá bundle/OOS
đã khóa. Report này không freeze các lựa chọn đó.

Sau khi real dataset/receipt đã verify, operator mới quyết định explicit
Historian export cleanup. predictEngine không xóa source export; completed
dataset/coverage/manifest vẫn giữ để train và audit. Archive scratch được
Historian dọn sau xử lý là một lifecycle khác, không phải xóa dataset/export.

## 11. Nguồn đối chiếu

- [Roadmap Phase 0–3](../plans/2026-09-20-predict-engine-phase-roadmap.md).
- [Phase 1 inputs](../plans/2026-09-20-phase-01-data-inputs-implementation.md),
  [Phase 2 point-in-time features](../plans/2026-09-20-phase-02-point-in-time-features-implementation.md),
  [Phase 3 labels/dataset](../plans/2026-09-21-phase-03-multi-horizon-labels-dataset-implementation.md).
- [Phase 3.5 spec](../specs/2026-09-29-phase-03-5-historian-export-dataset-materialization-design.md)
  và [implementation plan](../plans/2026-09-29-phase-03-5-historian-export-dataset-materialization-implementation.md).
- [Historian dataset contract](../../../historian/document/DATASET_CONTRACT.md).
- [Phase 3.6 manual research spec](../specs/2026-09-29-phase-03-6-model-input-contract-research-design.md).
- [Real-data acceptance record](../acceptance/2026-09-29-phase-03-5-real-data.md).
- Implementation revision `07587ec`: `src/predict_engine/data/contracts.py`,
  `data/historian_export/contracts.py`, `features/contracts.py`,
  `features/point_in_time.py`, `labels/contracts.py`, `labels/outcomes.py`,
  `labels/targets.py`, `datasets/contracts.py`, `datasets/preparation_contracts.py`,
  `datasets/shards.py`, `datasets/materialization.py`, `datasets/builder.py`,
  `datasets/artifacts.py`, `datasets/streaming_artifacts.py`, `datasets/coverage.py`,
  `datasets/preparation.py`, `cli.py` và `config/training_full_v1.json`.
