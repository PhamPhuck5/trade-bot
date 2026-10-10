# predictEngine

## Phase 6 locked-OOS validation

Engine/fixture implementation complete on 2026-10-10; 718 full-suite tests PASS, full Ruff/mypy/offline build passed. One whole-branch review and one verified fix pass closed.

`predict-engine-validate` provides checked local preflight/run/exact-replay, paired native/reference
metrics, shared accounting, canonical raw stress and immutable 17-file reporting. Current real
sources are blocked before fit/scan/unlock; OOS remains sealed. Controlled six-native-model fixtures
exercise first consumption and deterministic replay. See the [operator handoff](docs/reports/phase-06-report.md)
and [acceptance evidence](docs/acceptance/2026-10-08-phase-06-locked-oos-validation.md).

## Phase 5 offline GBDT candidates

Current research priority is predictive quality; h5 latency/RAM optimization is secondary.
The updated report includes per-class diagnostics and preserves the frozen run outcome.

Real 2026 snapshot research completed on 2026-10-07: 18 units evaluated, 13 predictive PASS,
no eligible bundle (h5 resource rejection; h15/h60 predictive rejection). OOS remains sealed.
See [acceptance](docs/acceptance/2026-10-07-phase-05-gbdt-research.md) and
[artifact handoff](docs/reports/phase-05-report.md).

The implementation follows the original
[Phase 5 design](docs/specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md).
Phase 3.5 exported only the snapshot beginning in January 2026; this is not full history.
Phase 5 reuses the accepted Phase 4 dataset, frozen input contracts, nine development folds,
reference baselines and sealed OOS. It does not fetch additional history or replan folds.

From `predictEngine`, with its own synchronized environment:

```powershell
uv run predict-engine-candidates --stage preflight `
  --dataset D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b `
  --phase04 D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea `
  --config config/phase05_2026_v1.json `
  --output-root D:/AIproject/predict-engine/candidates `
  --tracking-root D:/AIproject/predict-engine/mlruns
```

Use the same arguments with `--stage freeze`, then `--stage run`; `--stage replay` reloads
native models and compares representative development predictions without refitting.
The frozen default budgets remain 20 LightGBM trials and 10 XGBoost trials per task/horizon/role,
followed by full development folds and three fixed seeds. Workers run sequentially on one CPU
thread with a 3-GiB process limit; trial/study timeouts and storage limits are versioned in config.
Changing code, config or accepted data produces a new generation.

Direction calibration uses only earlier-fold OOF logits, records warmup and group metrics, and
publishes identity when shared calibration fails its gates. Fallback condition discovery is
followed by one supported-population refit; all three seeds must pass. Horizon fusion requires
both roles for all three tasks and their common supported conditions/populations. Existing
Phase 4 anomaly detectors are exported to canonical JSON without refitting.

Complete checkpoints are immutable and checksummed. Incomplete caches are rebuilt atomically;
resume reuses complete fits. A generation becomes complete after its report and local MLflow
publication finish. Predictive rejection, insufficient support and resource exhaustion remain
explicit research outcomes. Only eligible clean-revision horizons receive native loadable bundles.
OOS remains `SEALED/NOT_EVALUATED`; Phase 6 owns locked evaluation.

## Phase 4 offline baseline experiments

Real snapshot run/replay, fresh whole-branch review and one TDD fix pass complete on 2026-10-06.
303 tests PASS; current acceptance experiment is 62cc731ed40ac53f86d513ea. Code integrated into main on 2026-10-10.
See [acceptance](docs/acceptance/2026-10-06-phase-04-baseline-experiment.md) and
[Phase-5 artifact handoff](docs/reports/phase-04-report.md). No production promotion or OOS evaluation.

Run from the synchronized project environment:

```powershell
python -m predict_engine.experiments.cli --stage review-inputs `
  --dataset D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b `
  --config config/phase04_2026_short_history_v1.json `
  --output-root D:/AIproject/predict-engine/experiments `
  --tracking-root D:/AIproject/predict-engine/mlruns
```

Inspect the health-only input review before using `--stage freeze-inputs` with an explicit
`--review-note "ACCEPT ..."`. Then use `--stage run` with the same four paths. No source fetch,
Historian mutation, dataset extension or OOS evaluation occurs. The existing snapshot ends
2026-09-04, which is accepted for this experiment; it is not presented as current-to-today data.

The approved short-history protocol explicitly overrides the generic defaults described below:
90-day initial expanding train, 14-day validation/step, last 30 days sealed OOS; **eight evaluable
folds are still required**. Primary CORE14 and fallback ROBUST8 have independently fitted pipelines.
Missing unused OI/funding does not force fallback. Insufficient model or mandatory-condition
support is retained in machine-readable output and yields partial acceptance, never a promotion.

Completed outputs are immutable and checksummed; exact replay verifies them without refitting.
Native joblib artifacts are trusted local outputs only: do not load untrusted joblib files.
The logical experiment cap is 2 GB. Generated experiment + tracking/metadata allocation has a
configurable 6-GB ceiling, reserved before work; the operator allocation scope stays 30 GB.
Cluster-rounded file sizes plus entry metadata conservatively bound usage, including tracker
growth. Low space/budget requires cleanup, not silent data truncation; no residual 8-GiB reserve.
baseline-support.json requires >=8 evaluable folds for every required non-diagnostic baseline,
not only the selected reference. corruption_v2 reports distinct mutations and affected support.

`predictEngine` là subsystem input-driven. Engine công bố input contract của model/bundle;
caller/orchestrator materialize dữ liệu phù hợp rồi truyền payload vào adapter. Engine không
tự tải archive, không polling Historian và không đọc database của Historian.

## Archive file flow

```python
from datetime import UTC, datetime, timedelta
from pathlib import Path

from predict_engine.data import MarketType
from predict_engine.data.sources import ArchiveFileSource, ArchiveSpec

start = datetime(2025, 1, 2, tzinfo=UTC)
batches = ArchiveFileSource().iter_batches(
    ArchiveSpec(
        path=Path("BTCUSDT-aggTrades-2025-01-02.zip"),
        exchange="binance",
        market_type=MarketType.SPOT,
        symbol="BTCUSDT",
        period_start=start,
        period_end=start + timedelta(days=1),
    )
)
```

## Historian service flow

External orchestrator lấy payload theo interface do predictEngine công bố rồi truyền payload đó
vào adapter:

```python
from predict_engine.data.sources import HistorianServiceSource


def normalize_historian_payload(payload: dict[str, object]):
    return HistorianServiceSource().iter_batches(payload)
```

Payload phải chứa `data_type`, `instrument`, `rows`, `coverage`, `gaps`, `source_cutoff` và
`next_cursor`. Supported `data_type`: `agg_trade`, `candle`, `funding`, `open_interest`,
`market_statistics`.

## Boundary

- Không có HTTP/MCP client trong package data source.
- Không có direct database query.
- Không có downloader.
- Không có feature engineering hoặc prediction trong Phase 1.

## Point-in-time features

`FeaturePipeline` dùng chung cho training và live. Caller ingest các `MarketDataBatch` vào
`PointInTimeView`, sau đó yêu cầu feature row tại một UTC `as_of`.

```python
from predict_engine.features import FeaturePipeline, PointInTimeView

view = PointInTimeView()
for batch in batches:
    view.ingest(batch)

row = FeaturePipeline().build(view, instrument, as_of)
```

Mỗi feature có value, missing mask, age, coverage và source quality. Missing value là `NaN`,
không phải zero. `market_v1` đọc trực tiếp trade statistics chuẩn hóa từ Historian khi có final
`PT1M market_statistics`; raw archive aggTrade được reduce theo cùng semantics.
Quality tier gồm `FULL`, `DEGRADED`, `MINIMAL`, `UNAVAILABLE`; `FULL` chỉ đi với
`gap_profile=none`. Thiếu trade activity, funding, OI hoặc context cap row ở `DEGRADED` nhưng
không chặn việc tạo feature row; thiếu/stale price anchor mới tạo `UNAVAILABLE`. `gap_profile`
được derive deterministic từ coverage/gap metadata và là diagnostics của feature-set version.
Phase 4–7 đánh giá lại eligibility theo input contract của từng model: missing feature mà model
không dùng không tự kích hoạt fallback.

## Multi-horizon labels và dataset

Phase 3 nhận `FeatureVariant` point-in-time và closed `MinuteBar` outcome do caller cung cấp.
Nó không tự gọi Historian. Mặc định mỗi base example sinh target cho horizon 5m, 15m,
60m; mọi original/natural/simulated variant của cùng base dùng lại target đó.

```python
labels = LabelConfig(horizons_minutes=(5, 15, 60))
costs = CostModelConfig()
result = DatasetBuilder(labels, costs).build(feature_variants, outcome_series)
artifact = DatasetWriter().write(result, output_root, labels, costs, lineage)
```

Execution proxy mặc định dùng VWAP của minute bar bắt đầu tại decision time và VWAP của bar
bắt đầu tại `decision_time + horizon`. Outcome thiếu hoặc không liên tục bị ghi vào
`omissions.jsonl` cho mọi variant của base example; không forward-fill label. Gap simulation
chỉ được thay input tại/trước decision time và có stable scenario ID. Dataset directory được
đặt theo content-derived ID, chứa `dataset.parquet`, `manifest.json` và `omissions.jsonl`, và
không bị overwrite.

`research_cost_v1` giả định 10 bps round-trip cộng 5 bps safety margin chỉ để nghiên cứu.
Không diễn giải assumption này thành cost hoặc profitability production.

## Phase 3.5 — Historian export dataset materialization

Phase 3.5 nhận một completed Historian manifest-v2 export directory qua local file boundary và tạo
immutable Phase-3 dataset. Command không có Historian URL, API key, database client hoặc source
cleanup side effect:

```powershell
predict-engine-prepare-dataset `
  --source-export D:\AIproject\historian\exports\<export-id> `
  --output-root D:\AIproject\predict-engine\datasets `
  --config config\training_full_v1.json `
  --code-revision <git-sha>
```

Canonical preparation dùng BTCUSDT làm target, ETHUSDT/SOLUSDT làm context, cadence 1 phút,
`market_v1`, horizons 5/15/60 và hard cap 25 GiB (`26_843_545_600` bytes). Candle/PT1M là dense
core; funding/OI là sparse optional inputs. Candle 5m/15m và PT5M/PT15M không phải input — rolling
features và strict outcomes được tính từ dữ liệu 1 phút.

Output directory theo content-derived dataset ID gồm đúng:

- `dataset.parquet`
- `omissions.jsonl`
- `coverage.json`
- `source-manifest.json`
- `manifest.json`

Writer stream monthly shards vào staging cùng volume, kiểm tra projected/actual total directory size,
disk free space và chỉ publish bằng atomic rename. Disk shortage trả
`dataset_disk_space_insufficient` cùng `required_bytes`, `available_bytes`, `shortfall_bytes`; pipeline
không tự cắt history/horizon/variant. Dataset manifest giữ source export/artifact checksums,
target/context identities và coverage checksum để audit độc lập sau explicit Historian cleanup.

Canonical `scenarios=[]`; gap simulation chỉ dành cho config/artifact riêng.
[Real-data acceptance](docs/acceptance/2026-09-29-phase-03-5-real-data.md) ghi receipt và giới hạn
nguồn. Snapshot hiện hành dài 246.69 ngày, không đủ cho default multi-year folds của Phase 4.
Đọc [output contract](docs/reports/phase-03-5-report.md) và coverage trước khi chọn input:
funding/OI features đều missing, global PT1M cutoff khiến nhiều return features missing.

Phase 3.5 chỉ mô tả observed/natural/simulated variants và coverage facts. Nó không chọn
primary/fallback, không freeze `ModelInputContract`, không tạo folds hoặc locked OOS. Phase 4 dùng
artifact này để nghiên cứu/freeze contract và áp dụng defaults: locked OOS 180 ngày cuối, minimum
expanding train 365 ngày, validation 30 ngày, step 90 ngày và purge/gap/embargo tối thiểu 61 phút.


## Phase 5.5: development strategy simulation

`predict-engine-simulate` exposes checked local `preflight`, `run` and deterministic `replay`
stages. The frozen h5/BTCUSDT config is `config/phase055_2026_v1.json`; OOS remains sealed.
The 2026-10-08 real run published an immutable `DIAGNOSTIC_PARTIAL` artifact with no selected
policy or Phase6 eligibility. Upstream rejection, missing payment evidence and support failures
remain explicit. Independent actual accounting/source verification passed at verifier `cbb3655`;
canonical producer `b2f33da` role summaries retain older continuity semantics. Baseline controller
gates passed (560 tests); fixed code `5b2f0a868e6e5e5864a239ac3349975c027f2848` then passed
564 full-suite tests in 373.26 seconds, full Ruff, mypy (89 files) and offline build.
The later closing commit changes documentation only. The correction addresses review issue I1;
the final scoped verdict and durable supplemental audit are recorded under
`D:/AIproject/predict-engine/simulations/.operations/phase055-20261007/closure-20261008/`
(review record: `final-fix-re-review.md`).
Deferred Minor limits are extreme finite arithmetic overflow and omitted prefix/wholly unsupported
gap-summary spans; see the report for their scope.
See [acceptance evidence](docs/acceptance/2026-10-07-phase-05-5-strategy-simulation.md) and
[operator report](docs/reports/phase-05-5-report.md) for receipts, limits and verification scope.

## Phase 7: passive inference runtime

Active bundles publish the unchanged canonical `ModelInputContract` for every
`task × horizon × role`, alongside processing bindings and deterministic input requirements.
The external caller materializes normalized observations and supplies `MarketDataBatch` payloads.
Runtime owns the PIT cutoff, exact projection, role-specific processing/models/calibration,
anomaly gate and frozen fusion. It never queries Historian, an exchange or a broker.

Primary runs only when all primary task contracts pass. Dedicated fallback runs only for
validated data degradation when all fallback task contracts pass and every material class
belongs to the validated horizon intersection. Global feature tier/profile is diagnostic.
Malformed health, schema/artifact errors and inference exceptions fail closed. The next
healthy request returns to primary. A failed horizon preserves the others.

Late arrival is configurable. Future clock skew is rejected or clamped to `received_at`;
records unavailable at that effective cutoff stay excluded. Optional append-only JSONL audit
includes payload fingerprint, contract assessments, role/model/processing/calibration/uncertainty
lineage and latency. Audit failure adds a warning without rerunning models or losing predictions.
No audit sink means `disabled`, rather than a fictitious write acknowledgment.

```python
from pathlib import Path
from predict_engine.models.bundles import load_horizon_bundle
from predict_engine.runtime import BundleCatalog, InferenceRuntime, JsonlAuditSink, PredictionRequest

bundle = load_horizon_bundle(Path("artifacts/activation-h5.json"))
runtime = InferenceRuntime(BundleCatalog.from_loaded((bundle,)),
                           audit_sink=JsonlAuditSink(Path("artifacts/predictions.jsonl")))
request = PredictionRequest.model_validate_json(Path("request.json").read_bytes())
prediction = runtime.predict(request)
```

```powershell
uv run predict-engine-runtime describe --runtime-config config/runtime_v1.example.json --instrument binance:usd_m_perpetual:BTCUSDT --horizons 5,60
uv run predict-engine-runtime predict --runtime-config runtime-config.json --request request.json
```

`bundle_paths` in runtime config point to local activation **descriptor JSON files**, not an
unvalidated model directory. Descriptor fields: `schema_version: 1`, `bundle_root`,
`evaluation_root`, `evaluation_checksums_sha256`, and `feature_manifest_path`. Relative paths
resolve from the containing descriptor/config. Admission verifies the frozen Phase-6 candidate
digest, canonical consumption receipt, gate decision and feature configuration reference before
loading any estimator. `describe` verifies local publication hashes and reads metadata; it does
not deserialize native estimators or open raw market batches/dataset/prediction tables.
`predict` loads only selected role estimators. Publications are trusted, immutable local artifacts.

`PRIMARY_ONLY_VALIDATED` requires `policy.allow_primary_only_diagnostics: true` and is reported
as restricted diagnostics, with no active fallback. It does not establish paired V1 readiness.
The supplied example has no active bundles: the real Phase-6 handoff is still **BLOCKED** and
real OOS remains sealed. Runtime fixture tests do not promote those rejected research artifacts.
CLI JSON records individual activation failures; exit `0` means a request/description was
processed, while invalid config/request JSON exits `2`. Consumers inspect each prediction status.
