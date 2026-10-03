# Phase 3.5 — real-data acceptance (2026-10-01)

## 2026-10-03 — tiếp tục backfill sau khi dọn ổ C

Trạng thái: **in progress / chưa đạt full-history acceptance**. Phạm vi vẫn
2020/onboarding đến `2026-09-28T00:00:00Z`; không thu hẹp lịch sử, không chạy train
hoặc mô phỏng gap. Các receipt smoke phía dưới đã superseded.

Nguyên nhân mới đã xác nhận bằng stack Python: archive worker đọc lại aggTrades
để tính parent tuần/tháng trong vòng lặp đồng bộ, không nhường event loop.
API unhealthy và candle/statistics finalization đứng hơn 4 giờ dù CPU cao.
Không phải lỗi permission Docker hay thiếu storage ở snapshot này.

Bản sửa đã triển khai:

- Nhường event loop mỗi 1.000 trade ở primary scan và parent scan.
- `training_v1` chỉ chuẩn bị statistics PT1M ở archive planner/worker, không
  đọc lại archive để dựng coarse parents. Normal runtime giữ hành vi cũ.
  Đây là cùng phạm vi với dirty replay PT1M của training; 5m/15m tính downstream.
  Consumer training khác cần coarse statistics phải rebuild riêng.
- Không xóa/reset PostgreSQL volume, source rows hoặc checkpoints.
- Image: `sha256:c7ea20af487b1a8e2bf0b7493ed33b574b3d0dba5ec38d7232ae424ae7b850b9`.
- TDD RED→GREEN: real ZIP/event-loop heartbeat; isolated PostgreSQL test
  chứng minh training 1.440 PT1M, normal thêm 24 PT1H + 1 P1D, raw trades bằng 0;
  planner bỏ qua archive đủ PT1M thay vì re-register vì thiếu coarse output.
- Historian suite: **1.036 passed / 8 e2e deselected**, Ruff pass, mypy 110 files pass.
  Database test chỉ là `historian_test`, không reset schema của source `historian`.

Snapshot `2026-10-03T07:24:08Z` (14:24 giờ Việt Nam/Thái Lan):

| Evidence | Giá trị |
| --- | --- |
| App / PostgreSQL | healthy / healthy |
| API live dưới tải archive | HTTP 200, khoảng 0,405 giây |
| ETH May 2020 archive progress | 431.194 → 2.543.950 rows trong khoảng 108 giây |
| BTC PT1M candle / final | 139.680 / 100.997 |
| ETH PT1M candle / final | 129.600 / 90.720 |
| SOL PT1M candle / final | 127.520 / 0 (trade archives chưa tới SOL) |
| Raw `market_trades` | 0 |
| Scoped storage PGDATA + D archive/export/dataset | 6.140.549.681 / 30.000.000.000 bytes |

Guardian đã được resume, PID ghi nhận lúc khởi động: `20332`; state vẫn
`waiting_for_full_sources` và cập nhật mỗi phút trong workspace plan.
Job sẽ đợi đủ full source, request real export, dừng ingestion sau export,
materialize dataset, verify receipt rồi dọn đúng aggTrade scratch.
Chưa có full export/dataset mới; máy và Docker phải tiếp tục chạy.
Dataset giữ cap 25 GiB và cap operator theo ngân sách tổng còn lại, không yêu cầu
reserve 8 GiB. Nếu thiếu dung lượng, giữ dữ liệu và báo shortfall thay vì tự rút scope.



## Kết quả và phạm vi

**Superseded / chưa được dùng làm gate hoàn tất:** lần chạy dưới đây PASS về cấu trúc artifact
trên chunk lịch sử thật `[2020-09-15T00:00:00Z, 2020-09-16T00:00:00Z)`, nhưng review độc lập sau đó
phát hiện lỗi semantics (outcomes chưa candle-only và future-gap/PIT/source-integrity issues).
Dataset cũ được giữ để audit, không được tuyên bố model-ready. Phải sửa và materialize lại.
Đây là acceptance end-to-end của Phase 3.5, **không phải** bằng chứng đã backfill toàn bộ
2020–hiện tại hoặc đủ population cho Phase 4–6. User chọn lịch sử chia đoạn với ngân sách
aggTrade 20 GiB; lần này chỉ materialize chunk đầu. Không chạy train hay chọn primary/fallback.
Ngày 2026-10-02, user làm rõ: compact source data phải backfill 2020/onboarding → hiện tại;
chỉ việc xử lý archive aggTrade chia đoạn, không thu hẹp lịch sử dataset. Công việc hiện ưu tiên
Historian backfill, chưa chạy lại materialization hay simulated gaps.

- Branch: `feature/predict-engine-phase-3-5-dataset-materialization`.
- Rebased onto main `5b534412cffd636c62aeb76fb222c0fa2eb77b2d`; artifact code revision `966d793`.
- Source export: `6fd39b06-c161-4038-ba52-9a336e9fee32`.
- Source root: `D:\AIproject\historian\exports\6fd39b06-c161-4038-ba52-9a336e9fee32`.
- Dataset ID: `b554f6cb74d4fe76193e2d6e`.
- Dataset root: `D:\AIproject\predict-engine\datasets\b554f6cb74d4fe76193e2d6e`.
- Source manifest SHA-256: `558657b00d7d055e80d9f241d52d9b254a8ada87a4c7be4ab28aeffcf9f1b26b`.
- Dataset Parquet SHA-256: `07907a52377678e05aaf0e7045a90e6bdc7e9e20d762a897c6aca280c1f51d5e`.
- Coverage SHA-256: `744d45c72b7161e0f76e5d9798fbdc3047d319bac2f4bbb7d2da571920438a4d`.
- Logical rows SHA-256: `065cc80b42c88f6cd6b05587721d1363e425aa439eac137d7f5330a9838c1c45`.

## Real source và storage

Historian chạy Docker image từ nhánh trên, profile `training_v1`, provider
`providers.training-v1.json`: BTC target, ETH/SOL context, đều Binance USD-M.
Archive Binance ngày 2020-09-15 được tải và xác minh CHECKSUM qua downloader hiện có;
worker tạo PT1M statistics, candle worker nhập candle 1m, coordinator tính ba namespace
candles/funding/OI. Không cập nhật `is_final` hay audit checksum thủ công.

| Symbol | aggTrades ZIP bytes | 1m candle ZIP bytes | PT1M final rows |
| --- | ---: | ---: | ---: |
| BTCUSDT | 5,880,745 | 62,057 | 1,440 |
| ETHUSDT | 4,699,385 | 58,407 | 1,440 |
| SOLUSDT | 647,472 | 45,980 | 1,440 |

Raw aggTrade rows trong DB: **0**. Archive raw chỉ là scratch, được discard sau xử lý.
Compose giới hạn 512 MiB cho monthly archive, 2 GiB cho một archive; downloader mặc định
một download tại một thời điểm. Đây **không phải** hard cap 20 GiB cho tổng scratch directory:
coarse recomputation có thể giữ nhiều auxiliary files. Chunk này nhỏ hơn 20 GiB; scratch
đo trong lần chạy là 10,580,130 bytes và trước shutdown là 3,244,657 bytes.
Không tự mở rộng acceptance thành nhiều năm. App Historian đã dừng sau export;
PostgreSQL và dữ liệu được giữ lại.

DB chunk: `historian_training_202009` trong Linux named volume
`historian_historian-training-db`; tại kiểm tra cuối, DB khoảng 87 MB.
DB `historian` (backfill từ January 2020) và legacy volume `historian_historian-db` được giữ nguyên.
PGDATA bind mount ổ D không dùng được vì Docker/Windows từ chối chmod; DB nằm trên Docker disk,
không thuộc dataset-directory cap. Archive/export/dataset vẫn ở `D:\AIproject`.
Không yêu cầu reserve cố định 8 GiB; dataset directory cap vẫn 25 GiB.

## Export gate

POST `/v1/datasets/exports/profiles/training-full-v1` với start/end chunk trên,
không bypass static guard. Các yêu cầu trước khi đủ finality trả HTTP 409:
`static_cutoff_unavailable`, rồi `requested_end_after_common_static_cutoff`.
Yêu cầu cuối được nhận và hoàn tất lúc `2026-10-01T16:48:07.875306Z`:

- Manifest v2, 15 selections, 6 Parquet artifacts, 8,640 source rows.
- Candle và PT1M statistics: mỗi loại/symbol đủ 1,440 phút, 0 known gaps, 0 anomaly segments.
- Funding, OI 60s và OI 300s: **0 source rows trong chunk 2020 này**.
  Không giả lập, backdate hoặc resample dữ liệu thiếu.

## Dataset gate

Chạy canonical config không override decision range: dùng toàn bộ source export,
feature lookback 60m, effective label lookahead 61m, horizons 5/15/60.

- 1,319 candidate decisions và 1,319 observed feature variants.
- 3,957 horizon-specific base examples/rows: 1,319 cho mỗi horizon.
- Decision timestamps: `2020-09-15T01:00:00Z` đến `2020-09-15T22:58:00Z`, inclusive.
- Omissions: **0**; file omissions rỗng là kết quả thật, không phải thiếu evidence.
- Variants: natural_gap 3,957 rows; quality degraded 789, minimal 3,168; không có FULL rows.
  Dense source coverage không đồng nghĩa full feature quality: sparse feeds thiếu và
  point-in-time availability vẫn được giữ nguyên (không backdate received_time).
- Directory total: **642,213 bytes**, dưới cap **26,843,545,600 bytes**.

| File | Bytes |
| --- | ---: |
| dataset.parquet | 589,800 |
| manifest.json | 7,753 |
| omissions.jsonl | 0 |
| coverage.json | 19,062 |
| source-manifest.json | 25,598 |

Independent verification exit 0: exact five-file set, all component sizes and total bytes,
source/artifact checksums, copied source-manifest byte identity, recomputed logical Parquet
row digest, omission file/logical digests, Parquet row count, unique base/variant counts,
horizon counts, target/context identities, anchor <= decision < label end, no staging sibling.
Source export retained; no explicit export cleanup was invoked.

## Commands và diagnostics

Reproduction from the Phase-3.5 branch checkout:

```powershell
cd predictEngine
$env:PYTHONPATH = (Resolve-Path src).Path
.\.venv\Scripts\python.exe -m predict_engine `
  --source-export 'D:\AIproject\historian\exports\6fd39b06-c161-4038-ba52-9a336e9fee32' `
  --output-root 'D:\AIproject\predict-engine\datasets' `
  --config 'config\training_full_v1.json' --code-revision 966d793
```

An identical destination already exists; do not overwrite it. For an intentional repeat,
use a different output root, then compare logical digests.

Starting the retained training deployment from main checkout:

```powershell
cd historian
$env:AI_PROJECT_DATA_ROOT = 'D:/AIproject'
$env:HISTORIAN_API_KEY = '<local token>'
$env:HISTORIAN_TRAINING_START = '2020-09-15T00:00:00Z'
$env:HISTORIAN_TRAINING_DATABASE = 'historian_training_202009'
docker compose -p historian -f compose.yaml -f compose.training.yaml --profile app up -d --no-build historian
```

This uses the retained image with the USD-M endpoint fix. Rebuilding from unmerged main
would lose that fix; integrate the branch before a main-checkout rebuild.
Start does not impose a bootstrap end: planner will continue beyond the acceptance chunk.
Keep the app stopped until choosing the next explicit chunk/export; do not treat
per-archive limits as a global 20-GiB storage guarantee.

Runtime prerequisite fixed: USD-M market streams now route through
`wss://fstream.binance.com/market`; legacy connected but delivered no klines.
Reference: [Binance WebSocket migration](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/Important-WebSocket-Change-Notice).

Other observed prerequisites: fresh cold-start metadata refresh races stopped metadata
and archive-plan workers (`MetadataConflictError`); restarting after metadata was cached
restored them. This pre-existing Historian race is not fixed by the endpoint change.
SQL migration bytes in the worktree were formatted to match main's mixed LF/CRLF baseline
before building; no migration history or SQL semantics were changed.

Verification baseline: predictEngine **177 passed**, Ruff passed, mypy passed (39 files).
Endpoint fix watched RED→GREEN; Historian suite **834 passed, 184 skipped, 8 deselected**,
Ruff passed, mypy passed (110 files). Skips/deselections require DB/e2e harness and are not
claimed as verified. Sandbox tmp-path permission failures were rerun outside sandbox
with an explicit task-owned basetemp.

## Source backfill đang chạy — 2026-10-02 (Asia/Bangkok)

Mục tiêu hiện tại: full compact history từ 2020/onboarding đến thời điểm hiện tại;
aggTrade ZIP chỉ là scratch tuần tự để tạo statistics. Chưa chạy train hoặc simulated gaps.

Snapshot xác nhận trong database `historian`, không phải database smoke-check một ngày:

| Source | BTCUSDT | ETHUSDT | SOLUSDT |
|---|---:|---:|---:|
| Funding thật | 7,398 | 7,398 | 6,701 |
| Native OI 300s gần 30 ngày | 8,639 | 8,639 | 8,639 |
| Candle 60s tại snapshot | 797,834 | 797,834 | 427,334 |

Funding bắt đầu 2020-01-01 với BTC/ETH, 2020-09-14T08:00:00.008Z với SOL;
kết thúc 2026-10-01T16:00:00.003Z. OI300 đã lấy
[2026-09-01T17:50:00Z, 2026-10-01T17:40:00Z] theo observations thật.
Không tuyên bố có native OI60 lịch sử từ 2020. REST OI chỉ có gần 30 ngày;
nguồn archive OI khác chưa được tích hợp trong contract hiện tại.

Candle historical max ở snapshot là 2021-06-30T23:59Z cho cả ba symbol, còn worker tiếp tục;
latest live candle không chứng minh phần lịch sử giữa hai đầu đã đầy đủ.
BTC aggTrade tháng 01/2020 đã process, worker đang chuyển sang ETH tháng 01/2020.
Statistics vẫn cần reconciliation/finality; chưa đủ nguồn để tuyên bố full training export hoàn tất.

- Raw `market_trades`: **0 rows**.
- Archive scratch snapshot: **24,840,055 bytes**, configured aggregate cap **20 GiB**.
- Independent compact-candle scratch: `exports/.operations/candle-tmp`, cap 64 MiB,
  không chạy downloader thứ hai trong aggTrade scratch directory.
- DB snapshot: khoảng **790 MiB**, nằm trong Linux Docker named volume
  `historian_historian-training-db` (Docker disk/C drive), không phải native D PostgreSQL bind.
- Export/dataset/scratch paths vẫn dưới `D:\AIproject`.
- Không xóa hai database hoặc source export/dataset cũ.

Operational logs:

- `D:\AIproject\historian\exports\.operations\sparse-backfill-20261002.log`
- `D:\AIproject\historian\exports\.operations\oi-backfill-20261002.log`
- `D:\AIproject\historian\exports\.operations\candle-backfill-20261002.log`

Funding/OI dùng operation-owned checkpoints; không reset live collector position.
OI lần đầu bị newest-page/stalled, được sửa và replay toàn cửa sổ bằng namespace
`training-backfill-oi-v2`; lần replay đầu cũng bị checkpoint regression khi dùng namespace cũ,
không có transaction nào ghi backward. Namespace mới đã chạy xong cả ba symbol.

Source prerequisites committed: `356d005`.

- Funding: chỉ decode exact empty optional markPrice thành null; invalid nonempty price vẫn reject.
- OI: request từng khoảng tối đa 500 native samples, không bỏ phần đầu của historical range.
- Scratch: account cả files đang giữ trước mỗi serialized download; cap optional, normal defaults unchanged.
- TDD regressions RED→GREEN; full Historian **842 passed / 184 skipped / 8 deselected**;
  Ruff pass, mypy pass (110 files). Skipped DB/e2e không được tính là passing evidence.
- Built image identity:
  `sha256:ff8f8bf176b103c705256f644833bb9fb949277dc446f73018d0bc15c59a31f4`.
  OI module đã được triển khai vào running disposable container cho process backfill mới;
  image rebuild chứa cùng fix. Không recreate container khi compact-candle job đang chạy.

Các operator scripts hiện được giữ trong workspace của plan:
`.superpowers/sdd/2026-09-29-phase-03-5-historian-export-dataset-materialization-implementation/ops-backfill-*.py`.
Bản chạy nằm tại `/tmp/phase35-backfill-{sparse,oi,candles}.py` trong container.
Container recreation xóa /tmp và dừng các job này; cần copy scripts lại và resume.
Background server archive planner/worker vẫn dùng durable archive ledger.
Đây là progress receipt, **không phải acceptance full-history hay hoàn tất Phase 3.5**.


## 2026-10-02 — tiếp tục full-history, ngân sách mới 30 GB

Trạng thái vẫn **in progress**, chưa có full export/dataset và chưa công nhận acceptance.
Ngân sách operator mới là **30,000,000,000 bytes** cho scoped data
(PostgreSQL PGDATA trên C + archive/export/dataset trên D); dataset vẫn tối đa 25 GiB.
Không đặt reserve 8 GiB. Theo dõi cả C và D; source download có admission headroom
cho một archive đang chạy. Trước materialization, effective dataset cap được lấy
bằng min(25 GiB, phần ngân sách tổng còn lại), ghi rõ trong config/manifest;
nếu không đủ thì fail, không rút lịch sử/horizon hay tự thêm gap simulation.

Source run freeze từ 2020/onboarding đến **2026-09-28T00:00:00Z**, theo daily
publication frontier lúc bắt đầu. Không gọi một-day smoke là full acceptance.

- Runtime confirmed: training_v1, scratch_max_bytes=30000000000; không collect raw aggTrade.
- Final-review fixes committed: 6609564; PredictEngine 193 passed, Ruff/mypy 39 files pass.
  Labels chỉ lấy closed candle 1m, không lấy statistics; feature vẫn point-in-time.
  Đã sửa future-gap/clipping leakage, multi-target shard ordering, source byte
  integrity, sparse seed availability, ENOSPC cleanup/bounded row groups và preflight double count.
- Historian fixes committed: 08d68a5; 845 passed / 184 skipped / 8 deselected,
  Ruff pass, mypy 110 files pass. Không gọi skipped DB/e2e là đã verify.
  Recompute không giữ toàn bộ historical writes trong RAM; archive replay bỏ tải
  thừa chỉ khi checksum không đổi và toàn bộ retained PT1M trade namespaces còn nguyên.
  Checksum đổi/thiếu minutes vẫn phải xử lý lại.
- Image deployed: sha256:9db9b0f984084f924847f53def8877a261bafa55568ad5ac048ad6b5d011e2be.
  App đã restart có kiểm soát; recover 3 orphan claims bằng repository khi tất cả
  workers app dừng, không xóa source rows/checkpoints. Compact job resume từ ledger.
- Snapshot 2026-10-01T18:59Z: candle BTC 2,420,788; ETH 2,390,148; SOL 2,043,088.
  Cold endpoints BTC/SOL 2024-07-31, ETH 2024-07-10 (endpoint không chứng minh
  gap-free coverage). Không có unresolved candle gaps được ghi ở snapshot này.
  Scoped data 4,036,411,835 bytes; C free 22,286,237,696; D free 42,285,137,920.
  Raw market_trades count đã verify bằng 0.

Finite operator job: ops-full-acceptance.py trong workspace của plan,
PID hiện tại **38900**, state full-acceptance-state.json, stdout/stderr
full-acceptance.log / full-acceptance.stderr.log. State hiện tại waiting_for_full_sources.
Job kiểm tra completed archive intervals và final PT1M; khi đủ mới request
training_full_v1 export thật, dừng ingestion sau export completed rồi chạy CLI,
verify checksums/counts/lineage/horizons/size. Khi thành công mới dọn đúng các
aggTrade ZIP/partial trong scratch; giữ compact data/dataset/manifest.
Job failure hoặc storage pressure không phải acceptance; job dừng ingestion
và để evidence cho operator. Máy/Docker cần tiếp tục chạy để job tiến triển.

Một lần thử rerun smoke source cũ trả historian_export_root_invalid: directory
6fd39b06-c161-4038-ba52-9a336e9fee32 không còn tại D ở snapshot này.
Chưa xác định ai/cơ chế nào đã dọn; không suy diễn là automatic expiry.
Dataset smoke cũ còn giữ để audit, không phải dataset full mới.
