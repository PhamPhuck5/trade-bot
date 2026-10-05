# Phase 3.5 — real-data acceptance (2026-10-05)

## 2026-10-05 — current acceptance run (2026 three-coin restart)

This section supersedes the older 2020/full-history and smoke operational snapshots below.
The operator subsequently backed up/deleted the old volume and selected BTC/ETH/SOL
history beginning **2026-01-01**. It does not claim six years of source data.

Current frozen source: `[2026-01-01T00:00:00Z, 2026-09-04T16:33:00Z)` UTC,
the common static end captured at run start; no finality policy was bypassed.

- Completed source export: `198d7990-de7b-4866-b472-a33c206e8b01`, manifest v2,
  15 selections, 81 Parquet artifacts, 2,133,621 rows.
- Each BTC/ETH/SOL selection has 355,233 closed 1m candles and 355,233 final PT1M
  statistics. Native funding was backfilled through the frozen range: 741 settlements
  per coin. Native OI 60s/300s has zero rows in this range; expired historical OI
  cannot be recovered by changing configuration and is not synthesized.
- Superseded export `f09f47cb-9b12-418a-b6c5-57c258973d46` had only four funding
  settlements per coin. Its materialization was stopped; it is not the acceptance source.
- Preparation revision: `07587ec0526fa1a7dc096be86529ba89a4c450c9`.
  Target BTC; ETH/SOL context; 1m decisions; horizons 5/15/60; `scenarios=[]`.
- Ingestion stopped after export. Dataset published at `2026-10-05T06:25:54Z`:
  `D:\AIproject\predict-engine\datasets\0aa3e6db161885506c93509b`.
  Independent artifact verification passed: **Task 9 real-data acceptance PASS**
  for this exact immutable snapshot; not a model/fold/training-readiness claim.
- 355,112 candidate decisions / observed variants, 1,065,336 base examples / rows,
  zero omissions. Decision bounds are `2026-01-01T01:00:00Z` through
  `2026-09-04T15:31:00Z` inclusive, with 355,112 rows per horizon.
- Actual package total: 151,396,242 bytes (about 144.4 MiB), exactly five files:

  | Component | Bytes |
  |---|---:|
  | `dataset.parquet` | 151,280,970 |
  | `manifest.json` | 15,764 |
  | `coverage.json` | 20,050 |
  | `source-manifest.json` | 79,458 |
  | `omissions.jsonl` | 0 |

  Source manifest SHA-256: `b5700d8652845c007a029b79d5d180ddb56cc966ecac4302674370b15fe2d8d2`.
  Dataset Parquet SHA-256: `8057d3d1fce26662484faed1206f5391a779165c55ea7bf0161f619d9000b978`.
  Coverage SHA-256: `f0e763a072864a72be1f2ccb33e9f0229d2c7c03e2d73be0b29ec45e296ba0ba`.
  Logical rows SHA-256: `b973b1aba436860d97d8a5701ec418d5495ae3d8c4864fe2a5b67c6127215b5f`.
  Both omission digests are SHA-256 of empty bytes:
  `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`.
- Canonical dataset upper bound remains 25 GiB. This run uses the smaller runtime cap
  24,181,820,781 bytes, keeping existing scoped DB/source files plus dataset within
  the operator's 30,000,000,000-byte budget. No fixed 8-GiB reserve or time-range
  reduction is imposed.
- Current verification: 226 PredictEngine tests passed, Ruff passed, mypy passed
  for 39 source files. Independent verification passed all physical source/output
  hashes, exact five files/self-inclusive sizes, canonical logical digests, every
  row's key/order/base identity, strict candle entry/exit/return/direction and label
  chronology, mask/age consistency and actual funding availability. Realized risk
  was independently recomputed on 533 deterministically dispersed rows.
- Fresh operational audit before evidence archival: PGDATA 5,202,304,746 bytes;
  scoped D scratch/source/export/dataset files 767,270,715 bytes; combined
  5,969,575,461 bytes, below 30 GB. D free 19,427,229,696 bytes. No staging sibling,
  no raw aggTrade scratch, no raw trade DB rows. Ingestion stays stopped; DB is healthy.

Verification commands (run from the feature worktree, no training):

```powershell
.\predictEngine\.venv\Scripts\python.exe -m pytest predictEngine/tests -q -p no:cacheprovider --basetemp .tmp-phase35-final-20261005
.\predictEngine\.venv\Scripts\python.exe -m ruff check predictEngine/src predictEngine/tests
.\predictEngine\.venv\Scripts\python.exe -m mypy predictEngine/src
.\predictEngine\.venv\Scripts\predict-engine-prepare-dataset.exe --help
```

Operational evidence is archived outside Git at
`D:\AIproject\historian\exports\.operations\phase35-acceptance-20261005`:
exact CLI receipt, effective config, independent verifier/result, run logs and ledger.
Recheck the artifact with the worktree's Python and the archived
`verify-real-20261005.py`; it imports no production dataset/feature helper.
The archived operator materializer is an audit record tied to its original worktree
location; normal regeneration uses the public CLI and the saved effective config.

Real-run prerequisites preserve semantics: bounded PIT lookups, checksum-verified
dense row-group pruning, exact UTC-microsecond decoding, bounded immutable bar
reuse, and native gap scope. In particular an OI gap does not mark verified trade
price bars incomplete; auxiliary gap metadata is retained, not erased.

Funding backfill retains actual `received_time`; source availability and feature
availability are different. Historical funding rows are not retroactively declared
available at older decision times. OI/funding missingness must remain visible to
Phase 3.6/4 rather than becoming model routing inside Phase 3.5.

Important coverage evidence, not a model-ready claim:

- All 1,065,336 rows are observed `natural_gap`, with `multi_family_gap` diagnostics;
  no simulated variants, no model routing. Quality counts: 852,294 `minimal`,
  213,042 `degraded`, zero `full`.
- Funding source has 741 settlements per coin, but every BTC funding row was
  received after this historical decision range. Funding/OI features are missing
  on all 355,112 decisions; they are not backdated or fabricated.
- Historian row-level statistics `source_cutoff` is the maximum namespace cutoff.
  A sampled PT1M row ending 00:01 has trades cutoff 00:01 but native OI cutoff 00:05.
  The existing Phase-2 PIT contract waits for the global cutoff, so price/context
  anchors often lag by 1–4 minutes; BTC `return_1m` is missing on 284,089 decisions.
  Missing return features are therefore not evidence of absent candles/archive rows.
  This materialization does not silently switch to namespace-specific availability.
  Such a contract/producer change needs a separate explicit review.
- No raw aggTrade rows are persisted (`market_trades=0`). The stopped worker's
  single zero-byte aggTrade partial was removed; candle scratch and both source
  exports are preserved. Dataset preparation does not delete source Parquet.

The 246.69-day source population (nine calendar-month shards) does **not** satisfy Phase 4's multi-year
default fold protocol (365-day minimum training span, 180-day locked OOS, eight folds).

### Final whole-branch review and fix pass

The fresh reviewer inspected all 33 commits through `0584649`; no Critical finding.
The three Important findings were reproduced RED and fixed in one pass:

- Bind requested selections to unique summary identities; check every consumed
  Parquet row's exchange/market/symbol and native series parameters before mapping.
- Bound **actual expanded** funding/OI dirty replay to seven days, not just the
  input checkpoint prefix; persist the propagation tail and retain concurrent appends.
- Include the not-yet-written pinned source manifest in the estimator's inclusive
  sample accounting, so a small first shard cannot zero the variable size estimate.

Fifteen PredictEngine regressions and sixteen sparse replay cases failed before
the fixes. The resulting gates passed: 226 PredictEngine tests; Historian
871 passed / 193 skipped / 8 e2e deselected without a configured test database;
Ruff and mypy passed (39 / 110 source files). Skipped tests are not passing claims.

The strengthened verifier also passed on the immutable real source. A separate
read-only column audit checked identity and series parameters for **all 2,133,621
source rows / 81 files**; dataset hashes and 151,396,242-byte package are unchanged.
These changes do not regenerate features or labels, and the dataset's actual
generation revision remains `07587ec`, not the later hardening revision.

Deferred Minor findings: the writer's decision timestamp list grows with rows;
whole-source checksum rescans remain per shard despite dense decode pruning;
`available_bytes_after_publish` is observed before the final manifest write and
is not an exact final-free-space guarantee. No second review was dispatched.


## 2026-10-03 — chẩn đoán worker đứng và tạm ưu tiên BTC

Theo yêu cầu operator, chỉ **xử lý BTC tạm thời**. Đây không phải thay đổi
population của dataset: canonical export/config và acceptance guard vẫn cần
BTC/ETH/SOL cho toàn bộ frozen range `[2020-01-01,2026-09-28)` UTC.
Không xóa dữ liệu, archive ledger hay checkpoint ETH/SOL. Muốn hoàn thành
full-history acceptance phải bật lại ETH/SOL sau lượt ưu tiên BTC.

Đã đối chiếu lại yêu cầu Phase 0–3.5 và các contract input/feature/label/dataset/
Historian export: PT1M schema 1 và candle 60s là nguồn chuẩn, 5m/15m được suy ra
downstream; không thêm model selection, training hay gap simulation.

Hai lỗi mới gây đứng, không phải thiếu storage:

- Archive worker gặp `httpx.ReadTimeout`, lỗi chưa được chuyển sang lỗi nguồn
  retryable nên worker chết. Claim BTC ngày 2021-01-05 mắc ở `downloading`.
- REST đánh nến 10:21 là closed ngay lúc 10:21:11 dù close_time là
  10:21:59.999. Dirty replay xử lý phút chưa đóng và vi phạm
  `source_cutoff <= computed_at`, làm reconciliation worker chết.

Container/API liveness không chứng minh các worker còn tiến triển.
Khi dừng app để sửa, BTC đã xử lý 200,248,836 aggregate rows đến hết 2021-01-04;
ETH 107,807,497 rows đến cùng ngày, SOL 12,158,804 rows đến hết 2021-01-31.
Export không chứa raw aggTrades nhưng vẫn phải đọc archive để tính trade
statistics; không thể suy ra trade namespace từ candle để bỏ bước này.

Bản sửa giới hạn cả archive claims và dirty replay theo configured instrument IDs,
chuyển lỗi network checksum/download/body sang retryable và dọn partial,
giữ nến chưa đóng là provisional, hoãn replay phút hiện tại nhưng giữ dirty tail.
Training source preparation không chạy raw-trade finalizer hoặc coarse-parent
reconciliation; normal profile giữ nguyên. Mở lại ETH/SOL bằng danh sách symbols
trong `historian/providers.training-v1.json`, không reset ledger.

Verification: Historian suite **1046 passed / 8 e2e deselected** trong 399.00s
trên `historian_test` riêng; Ruff pass, mypy 110 source files pass.
Không gọi e2e deselected là đã verify. Không thay PredictEngine production code.
Docker deploy image
`sha256:0d21def531d173be8fee7718fa35988c2bca53e821ae0bded31dd8d18030b13c`;
config trong container chỉ `BTCUSDT`. Recover đúng một abandoned claim BTC
Jan5 khi app dừng, không reset dữ liệu.

Live snapshot `2026-10-03T11:16:58Z`:

- BTC đã hoàn tất archive 2021-01-05, chuyển sang 2021-01-06.
- Final PT1M BTC tăng từ 413,477 (11:13:59Z, trước deploy) lên 423,557.
- Readiness ready, workers running=9 / retrying=0 / failed=0.
  Data health vẫn degraded vì archive bootstrap/gaps/optional OI chưa current;
  không gọi đây là full data coverage.
- ETH/SOL archive job counts/attempts/last-update và toàn bộ checkpoint
  hashes/updated_at giống snapshot trước deploy: không xử lý hai symbol này.

**Chưa nhận full export/dataset mới**, Task 9/full acceptance vẫn pending.
Guard vẫn 30,000,000,000 bytes tổng PGDATA + scoped D data; snapshot trước deploy
9,738,860,735 bytes, raw `market_trades=0`, guardian `waiting_for_full_sources`.
Không đặt reserve 8 GiB và không thu hẹp lịch sử để vượt acceptance.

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
