# Phase 4 — Baseline Experiment Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. The user selected inline execution. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build and run a reproducible, input-driven primary/fallback baseline platform on the accepted 2026 Phase-3.5 dataset, retaining sealed OOS and reporting every insufficient-support unit honestly.

**Architecture:** An immutable artifact guard and restricted development reader feed a pre-metric input-contract review, global expanding folds, and independent role-specific sklearn pipelines. Supervised and deduplicated anomaly experiments publish immutable JSON/Parquet/Markdown/PNG artifacts and local MLflow lineage. No source acquisition, GBDT, calibration fitting, strategy simulator or OOS evaluation belongs here.

**Tech Stack:** Python 3.13, existing Pydantic/PyArrow contracts, NumPy, scikit-learn, SciPy, joblib, Matplotlib, MLflow local file backend; uv lock, pytest, Ruff, mypy. Resolve Python-3.13-compatible versions and commit exact versions in `uv.lock` before fitting; do not claim dependency verification until that command succeeds.

**Spec:** [Phase-4 design](../specs/2026-09-24-phase-04-baseline-experiment-design.md).

**Additional authorities:** [Phase-3.5 design](../specs/2026-09-29-phase-03-5-historian-export-dataset-materialization-design.md), [output contract](../reports/phase-03-5-report.md), [Phase-3.6 proposals](../research/phase-03-6-model-input-contracts/candidate-contract-proposals.md), [paired pipeline design](../research/phase-03-6-model-input-contracts/dual-pipeline-design.md).

**Status at authoring:** This plan was written and self-reviewed before implementation.

**Execution approval/status (2026-10-06):** All ten tasks complete. One fresh whole-branch review and one TDD fix pass complete; 303 tests PASS. Clean fixed revision 06b4778 published real experiment 62cc731ed40ac53f86d513ea with all 594 supervised / 18 anomaly fits and all 60 required baseline groups ×9 evaluable folds PASS. Independent representative replay PASS; OOS stays sealed. No merge/push. See the [acceptance receipt](../acceptance/2026-10-06-phase-04-baseline-experiment.md).

## Global Constraints

- Input is immutable schema-4 dataset `0aa3e6db161885506c93509b`; never regenerate or overwrite it in Phase 4.
- Dataset generation revision is `07587ec0526fa1a7dc096be86529ba89a4c450c9`; the hardened producer branch currently ends at `65dac82`. These are different lineage identities.
- Exact source decision range is `[2026-01-01T01:00:00Z, 2026-09-04T15:32:00Z)`; manifest `decision_end` is inclusive. Do not describe it as data through 2026-10-05.
- The five-file artifact has 1,065,336 rows, horizons 5/15/60, zero omissions and 151,396,242 bytes. Verify these, rather than trusting this document.
- Dataset Parquet SHA-256 is `8057d3d1fce26662484faed1206f5391a779165c55ea7bf0161f619d9000b978`; source-manifest SHA-256 is `b5700d8652845c007a029b79d5d180ddb56cc966ecac4302674370b15fe2d8d2`.
- Only `f__`, `m__`, `a__`, `c__`, `fc__` are selectable predictors. Targets, execution prices, label timestamps, IDs, instruments, quality tier/profile and `sq__` are not predictors.
- Natural `original` and `natural_gap` rows may be primary if their selected inputs pass. Missing unused OI/funding/context does not force fallback.
- Fallback has its own inputs, eligibility, train-fitted preprocessing and model; it does not inherit primary fitted state.
- Structural violations fail closed. Expected contracted degradation is not a structural violation or an estimator-error fallback trigger.
- `minimum_evaluable_folds=8`; fewer folds gives `INSUFFICIENT_FOLD_COUNT`, not canonical success.
- Purge/gap/embargo use manifest effective lookahead, currently 61 minutes, with exact label-end checks.
- Direction probability order is `DOWN`, `FLAT`, `UP`; fit only with at least two observed training classes, and never invent missing-class probabilities.
- Calibration is diagnostics only. Risk persistence is explicitly deferred, never approximated with `vol_h`.
- Canonical baseline configs and anomaly settings are frozen before predictive metrics. Changes create a new experiment/config identity.
- No HTTP, database, Binance, raw aggTrade acquisition/retention or Historian configuration changes. No automatic augmentation in the canonical 3.5 artifact.
- Dataset cap stays 25 GiB; preserve the existing 30,000,000,000-byte operator scope. Check remaining budget before writing experiment outputs; no mandatory 8-GiB free-space reserve.
- Keep docs visible in the main checkout. Implement code in a separate `feature/predict-engine-phase-04-baselines` worktree after plan approval; do not resolve the unrelated `historian/Taget.md` conflict or stage other user changes.
- No automatic merge, push or model promotion. Phase 4 cannot complete the later full-V1 paired validation objective by reporting primary-only success.

## Proposed 2026 protocol — one user review before execution

The old 365-day training / 180-day OOS / 30-day validation / 90-day step defaults cannot fit this artifact. Phase-4 spec §7 allows explicit dataset-relative durations; this proposal changes the experiment configuration, not the minimum-eight-fold gate.

| Field | Proposed value |
| --- | --- |
| Protocol ID | `phase04_2026_short_history_v1` |
| Mode | expanding |
| Initial training span | 90 days |
| Validation span / step | 14 days / 14 days, non-overlapping validation windows |
| Locked OOS duration | Last 30 days of this exact immutable artifact |
| Locked OOS start | `2026-08-05T15:32:00Z` |
| Locked OOS exclusive end | `2026-09-04T15:32:00Z` |
| Lookahead / train-to-validation gap | 61 minutes from manifest |
| Minimum train / validation rows per unit | 5,000 / 1,000 |
| Minimum metric-slice rows | 100 |
| Intended material-class train / validation support | 500 / 100; report unsupported classes explicitly |
| Cost snapshot | `research_cost_v1`: round-trip 10 bps, safety margin 5 bps |
| Cost-config SHA-256 | `5db81d438e17cae6cc45da45fbfe0983f4c624b332629b582bd755d5c73aa760` |
| Robust z warning / unsafe | 6 / 12, training median/MAD; deterministic zero-scale handling |
| Isolation Forest state score quantiles | training weighted 0.99 / 0.999 |
| Seeds / canonical CPU parallelism | 42 / one estimator worker |
| Initial profiles | CORE14 primary paired with ROBUST8 fallback; CORE21 deferred |
| Required material operating classes | partial core window and bounded freshness delay, separately counted even when condition ID is shared |
| Canonical augmentation | disabled; natural evidence only, insufficient classes remain pending |

Metadata-only calendar calculation gives **nine candidate folds**, not nine already evaluable model folds. Training begins at `2026-01-01T01:00:00Z`; first validation begins `2026-04-01T02:01:00Z`; final validation begins `2026-07-22T02:01:00Z`. Every fold still needs independent role/task/class support checks.

History coverage through September 4 is accepted for this experiment only. A later dataset needs a new identity, explicit protocol and seal, not silent append or reuse of these reports. No inference about the OOS feature distribution or targets enters this configuration proposal.

The 3.5 receipt records global-namespace statistics cutoff causing 1–4-minute anchor lag and missing return features despite dense sources. Preserve those PIT semantics. Audit selected-input health on development rows; do not backdate funding, infer expired OI, switch cutoff namespaces or weaken eligibility merely to force support. If the chosen profiles cannot support eight folds, the real run must say so.

## Review Focus

1. Arrow scanning of a row group spanning the OOS boundary must not expose locked rows to the health assessor/trainer; add a poison-row isolation test in Task 2.
2. Expanding folds intentionally reuse historical training examples, but validation OOF assignment and variants must remain unique; add expanding-reuse/non-overlapping-OOF tests in Task 3.
3. Constant/all-null columns and absent direction classes must not produce library-dependent matrix/class ordering; add fit/replay and class-remapping tests in Tasks 5–6.
4. Unsupported delay versus structural invalidity must not be collapsed into a supported partial-window condition; add material-class/invalidity tests in Task 4.
5. A failed tracker/write, interrupted seal or output-path collision must not publish apparently complete evidence or overwrite immutable artifacts; add atomicity tests in Tasks 2 and 9.

## Files and execution setup

All code paths below are relative to the implementation worktree. New modules live under `predictEngine/src/predict_engine/experiments/`; do not restructure existing feature/label/materialization modules. Tests live under `predictEngine/tests/experiments/`.

After approval, create the named branch from the accepted Phase-3.5 branch (currently `65dac82`), not main's older feature implementation. Bring the approved current main Phase-4 spec, this plan, Phase-3.6 research authorities and their direct dependencies into that branch as scoped documentation changes. Preserve original authorship/content and record exact imported document hashes. Do not merge or commit the unrelated main worktree changes. If permissions prevent safe branch creation or the branch already exists, inspect and report rather than overwriting it.

Before Task 1: verify clean baseline with the project suite; initialize executing-plans workspace/ledger for this plan; record task-interface preflight. Use the worktree's Python/environment, never imports resolved accidentally from main's virtual environment. `uv sync --project predictEngine` and dependency resolution need normal network/package access; report actual permission or compatibility failure without claiming a pinned environment.

Commands below run from that worktree. `PY` means `predictEngine/.venv/Scripts/python.exe` on Windows (or the equivalent environment executable); use an explicit writable task-specific pytest basetemp. Run the whole PredictEngine suite before each task's completion record. Stage only the listed task files.

### Task 1: Experiment configuration and canonical identities

**Files:** Create `experiments/__init__.py`, `experiments/contracts.py`, `tests/experiments/test_contracts.py`, `tests/experiments/conftest.py`; modify `predictEngine/pyproject.toml`, `predictEngine/uv.lock`.

**Interfaces:**
- Consumes: existing `FrozenModel`, `UtcDateTime`, `DatasetManifest`, `CostModelConfig`.
- Produces: frozen `ExperimentConfig`, `WalkForwardConfig`, `AnomalyConfig`, `ModelInputContract`, `FeatureRule`, `ProcessingSpec`; `canonical_id(value: FrozenModel) -> str`; `ExperimentError(code: str)`; `DatasetRef(root: Path, manifest: DatasetManifest)`; `FoldSpec` with UTC train/validation boundaries and `fold_id`.
- Test helpers: `write_dataset(tmp_path: Path, rows: list[dict[str, object]]) -> Path` produces a checksum-correct tiny schema-4 five-file package; `row_at(time: datetime, **changes: object) -> dict[str, object]` has schema-accurate keys, f/m/a/c and strict target timestamps; `config_for(root: Path) -> ExperimentConfig` supplies explicit settings. Fixtures stay in test utilities, not production classes.

- [x] Write tests: `test_config_requires_calendar_support_cost_and_anomaly_fields`, `test_contract_excludes_target_audit_and_instrument_columns`, `test_contract_identity_changes_with_role_rules_order_or_implementation`, `test_minimum_evaluable_folds_cannot_be_below_eight`. Assert missing required values fail; ordering/version changes alter IDs; unknown or forbidden predictors fail stable codes.

  ```python
  with pytest.raises(ValidationError):
      ExperimentConfig.model_validate({})
  changed = contract.model_copy(update={"role": "FALLBACK"})
  assert canonical_id(changed) != canonical_id(contract)
  ```

- [x] Run `PY -m pytest predictEngine/tests/experiments/test_contracts.py -q`. Expected: FAIL because experiment contracts are not implemented.
- [x] Implement typed frozen configuration and contract validation; use existing canonical JSON conventions, no NaN JSON. Add required scientific/MLflow dependencies, resolve and persist exact lock versions. Record estimator APIs/versions, use multinomial `lbfgs` and deterministic Ridge `svd`; no HPO or unpinned remote tracker.
- [x] Run the task tests and whole PredictEngine suite; expected PASS. Run `PY -m ruff check predictEngine/src predictEngine/tests` and `PY -m mypy predictEngine/src`; expected zero errors. Commit scoped files: `feat(predict-engine): define phase 4 experiment contracts`.

### Task 2: Artifact guard, restricted reader and atomic OOS seal

**Files:** Create `experiments/dataset.py`, `experiments/oos.py`, `tests/experiments/test_dataset.py`, `tests/experiments/test_oos.py`.

**Interfaces:**
- Consumes: Task-1 configuration/errors and existing schema-4 manifest/checksum serialization.
- Produces: `verify_dataset(root: Path) -> DatasetRef`; `DevelopmentReader(ref: DatasetRef, locked_oos_start: datetime)` with `scan(start: datetime, end: datetime, columns: tuple[str, ...]) -> pa.Table`; `seal_oos(ref: DatasetRef, start: datetime, end: datetime, output: Path) -> LockedOosSeal` (frozen Task-2 type).
- Seal exposes only source identity, UTC boundaries, row count, logical digest and `SEALED/NOT_EVALUATED`; no row, targets, health distribution or metric is returned.

- [x] Write tests `test_guard_rejects_checksum_schema_columns_cost_or_row_count_mismatch`, `test_reader_rejects_request_touching_locked_interval`, `test_boundary_rowgroup_poison_never_reaches_development_consumer`, `test_seal_replay_is_exact_and_collision_fails`, `test_interrupted_seal_never_publishes_complete_receipt`. Assert SHA/schema mismatch fails closed, development predicate is applied before returning data, locked requests raise `LOCKED_OOS_ACCESS_DENIED`.

  ```python
  with pytest.raises(ExperimentError, match="LOCKED_OOS_ACCESS_DENIED"):
      reader.scan(locked_start, locked_start + timedelta(minutes=1), ("decision_time",))
  assert all(t < locked_start for t in development["decision_time"].to_pylist())
  ```

- [x] Run `PY -m pytest predictEngine/tests/experiments/test_dataset.py predictEngine/tests/experiments/test_oos.py -q`; expected FAIL for missing guard/reader/sealer.
- [x] Implement streaming file verification, strict ordered Arrow schema/key/timeline checks on consumed development rows and predicate-restricted scans. Hash the complete physical file without exposing its rows. Only the private sealer may stream locked rows once to hash/count; no assessor/evaluator hooks inside it. Atomic seal publication refuses conflicting content and accepts exact existing seal replay without returning locked data.
- [x] Run named tests, whole suite, Ruff and mypy; expected PASS. Commit `feat(predict-engine): guard datasets and seal locked OOS`.

### Task 3: Global expanding fold planner and strict assignments

**Files:** Create `experiments/folds.py`, `tests/experiments/test_folds.py`.

**Interfaces:**
- Consumes: `DatasetRef`, `WalkForwardConfig`, `FoldSpec`, restricted `DevelopmentReader`.
- Produces: `plan_folds(ref: DatasetRef, config: WalkForwardConfig) -> tuple[FoldSpec, ...]`; `read_fold(reader: DevelopmentReader, fold: FoldSpec, columns: tuple[str, ...]) -> FoldData`; frozen `FoldData` contains Arrow train/validation tables, purge counts, lookahead and embargo end. `FoldManifest` binds global boundaries and assignment rules.

- [x] Write `test_2026_protocol_has_nine_calendar_folds`, `test_label_ends_and_sixty_one_minute_gap_do_not_cross_boundaries`, `test_variants_share_fold_and_validation_oof_is_unique`, `test_expanding_train_reuse_is_not_false_leakage`, `test_insufficient_calendar_folds_is_explicit`. Assert the proposed first/final validation starts, nine candidate folds, lookahead from manifest rather than hard-coded horizons, and no validation outcomes reaching OOS.

  ```python
  assert len(folds) == 9
  assert folds[0].validation_start == datetime(2026, 4, 1, 2, 1, tzinfo=UTC)
  assert folds[-1].validation_start == datetime(2026, 7, 22, 2, 1, tzinfo=UTC)
  assert all(f.validation_start - f.train_end >= timedelta(minutes=61) for f in folds)
  ```

- [x] Run `PY -m pytest predictEngine/tests/experiments/test_folds.py -q`; expected FAIL for missing planner.
- [x] Implement UTC half-open windows advancing exactly `step_span`. All instruments/roles use the same folds. Use explicit label-end checks and manifest lookahead for train/validation purge; persist embargo end. Reject overlapping canonical validation windows, duplicate OOF assignment and train/validation base overlap within a fold. Earlier observations may recur in later expanding training windows: that is not leakage. Respect each fold's temporal exclusion windows; do not derive them from roles or counts.
- [x] Run task tests and full checks; expected PASS. Commit `feat(predict-engine): plan global walk-forward folds`.

### Task 4: Pre-metric contract review and role-specific populations

**Files:** Create `experiments/assessment.py`, `experiments/populations.py`, `tests/experiments/test_assessment.py`, `tests/experiments/test_populations.py`, `predictEngine/config/phase04_2026_short_history_v1.json`.

**Interfaces:**
- Consumes: `ModelInputContract`, `FeatureRule`, `ProcessingSpec`, `DevelopmentReader`, `FoldData`.
- Produces: `assess_inputs(rows: pa.Table, primary: ModelInputContract, fallback: ModelInputContract) -> pa.Table` returning row keys/role/material classes/stable reasons; `select_population(rows: pa.Table, assessment: pa.Table, role: str) -> pa.Table` adding base-normalized `sample_weight`; `review_inputs(reader: DevelopmentReader, config: ExperimentConfig) -> InputReview`; `freeze_review(review: InputReview, config: ExperimentConfig, output: Path) -> FrozenReview` (frozen Task-4 types). Frozen review binds accepted contracts, proposal IDs/deltas, processing specs, intended classes and development support.

- [x] Write `test_unused_oi_and_natural_gap_do_not_reject_primary`, `test_partial_window_and_bounded_delay_have_separate_class_counts`, `test_invalid_age_mask_coverage_or_future_anchor_fails_closed`, `test_fallback_uses_robust8_not_primary_projection`, `test_fallback_variant_weights_sum_to_one`, `test_review_reads_no_targets_or_oos`, `test_frozen_review_cannot_change_after_training`. Assert role invariance for missing unused families, ordered shapes 14/32, independent contract IDs, and unsupported degradation is not relabeled supported.

  ```python
  assert healthy_assessment["role"].to_pylist() == ["PRIMARY"]
  assert fallback_two_variants["sample_weight"].to_pylist() == [0.5, 0.5]
  assert delayed_assessment["role"].to_pylist() == ["FALLBACK"]
  assert len(primary_contract.predictor_columns) == 14
  assert len(fallback_contract.predictor_columns) == 32
  ```

- [x] Run both test files; expected FAIL for missing assessment/population APIs.
- [x] Implement CORE14/ROBUST8 from exact p36-r2 ordered definitions as proposals, not universal hard-coded mappings. Use their proposed selected-input thresholds (P coverage .95/ages 120s; F essentials range/log-quote coverage .60/ages 300s, other six nullable, anchor 300s), with structural guards before eligibility. Accept/modify/reject proposals only from development input health before predictive metrics and record reasons/deltas. A profile with insufficient support stays pending; never automatically relax it. Freeze task/horizon/role IDs and explicit implementation revision/source-time policy. Version any separate augmentation proposal but keep this run natural-only.
- [x] Run task tests/full checks; expected PASS. Commit `feat(predict-engine): freeze paired input contracts and populations`.

### Task 5: Independent fold-local preprocessing and artifact replay

**Files:** Create `experiments/preprocessing.py`, `tests/experiments/test_preprocessing.py`.

**Interfaces:**
- Consumes: frozen role contract/processing spec and population sample weights.
- Produces: sklearn-compatible `ContractPreprocessor(contract: ModelInputContract)` with `fit(X, y=None, sample_weight=None)`, `transform(X)` and `get_feature_names_out()`; `make_pipeline(contract: ModelInputContract, estimator: object) -> sklearn.pipeline.Pipeline`.

- [x] Write `test_transform_fits_only_training_population`, `test_primary_fallback_state_is_not_shared`, `test_constant_and_all_null_train_columns_drop_in_stable_order`, `test_validation_missingness_does_not_change_output_columns`, `test_masks_unscaled_and_observation_metadata_unchanged`, `test_all_predictors_dropped_reports_insufficient_train_support`. Assert serializing/reloading preserves fitted columns/matrix, extreme validation values do not alter fitted medians/scales, and no test-only method exists in production.

  ```python
  # Fixture has one varying feature, one constant and one all-null feature.
  assert processor.get_feature_names_out().tolist() == ["f__range_1m"]
  before = processor.transform(validation)
  np.testing.assert_allclose(restored_processor.transform(validation), before)
  assert primary_processor is not fallback_processor
  ```

- [x] Run `PY -m pytest predictEngine/tests/experiments/test_preprocessing.py -q`; expected FAIL for missing transformer.
- [x] Implement training-only column filter, median imputation and continuous standardization; leave masks 0/1, no extra missing indicators. Freeze ordinary training-row median/scaler policy (population weights remain estimator/metric weights, not silently substituted preprocessing semantics). Persist retained/drop order, statistics and checksums in one Pipeline artifact. Task/horizon/role owns its fitted state; no schema mutation or observed-market fill.
- [x] Run task tests/full checks; expected PASS. Commit `feat(predict-engine): isolate fold-local role preprocessing`.

### Task 6: Fixed naive/linear baseline suite and OOF predictions

**Files:** Create `experiments/baselines.py`, `tests/experiments/test_baselines.py`.

**Interfaces:**
- Consumes: role pipelines, `FrozenReview`, `FoldData`, task-specific population tables.
- Produces: `baseline_configs(task: str) -> tuple[BaselineConfig, ...]` (frozen Task-6 type); `fit_predict_baseline(train: pa.Table, validation: pa.Table, contract: ModelInputContract, config: BaselineConfig) -> BaselineResult`; result contains status, predictions keyed by base/variant/fold, Pipeline artifact, processing lineage and ordered classes.

- [x] Write `test_train_prior_laplace_and_always_flat_class_order`, `test_logistic_class_order_remapping_and_missing_class_support`, `test_return_naive_ridge_and_elastic_net_fixed_configs`, `test_risk_preserves_raw_output_and_nonnegative_evaluation`, `test_risk_persistence_deferred_unless_valid_mapping`, `test_weighted_fit_and_pipeline_replay_are_stable`. Assert TrainPrior alpha 1.0, AlwaysFlat `(0,1,0)`, risk `max(0,raw)` with raw preserved, and stable support failure rather than fake probabilities.

  Persist direction columns `prob_down`, `prob_flat`, `prob_up`; regression columns `raw_prediction`, `evaluated_prediction`.

  ```python
  flat = result.predictions.select(["prob_down", "prob_flat", "prob_up"])
  assert flat.to_pylist() == [{"prob_down": 0.0, "prob_flat": 1.0, "prob_up": 0.0}]
  assert risk_result.predictions["raw_prediction"].to_pylist() == [-0.02]
  assert risk_result.predictions["evaluated_prediction"].to_pylist() == [0.0]
  ```

- [x] Run baseline tests; expected FAIL for absent suite.
- [x] Implement spec §9 exactly: LR C=1/intercept/2000 iterations/tol 1e-6/seed 42/unweighted-class loss (base sample weights still honored); Ridge alpha 1/intercept/tol 1e-6/SVD; EN alpha .0001/l1 ratio .5/intercept/5000/tol 1e-6/cyclic/seed 42. Balanced LR is declared diagnostic-only, excluded from selection. Include all named naive baselines; RiskPersistence enabled only with implemented explicit unit-validated mapping, otherwise persist deferred reason. LR with fewer than two training classes is insufficient; a class absent in training cannot be fabricated for three-class scoring. Persist explicit metric availability/support.
- [x] Run task tests/full checks; expected PASS. Commit `feat(predict-engine): train fixed primary fallback baseline suite`.

### Task 7: Weighted metrics, diagnostics and reference selection

**Files:** Create `experiments/metrics.py`, `tests/experiments/test_metrics.py`.

**Interfaces:**
- Consumes: Task-6 OOF results, original strict targets, frozen verified costs/support thresholds.
- Produces: `evaluate_predictions(predictions: pa.Table, config: ExperimentConfig) -> MetricReport`; `select_references(reports: tuple[MetricReport, ...], config: ExperimentConfig) -> tuple[ReferenceBaseline, ...]` (frozen Task-7 types). Selection key is task/horizon/role/contract; report carries counts/evaluable folds/status and comparator lineage.

- [x] Write hand-calculated tests `test_weighted_logloss_brier_f1_and_probability_clipping`, `test_weighted_regression_mae_rmse_median_and_rank_correlation`, `test_cost_diagnostic_does_not_subtract_margin_twice`, `test_unsupported_slice_remains_visible`, `test_reference_selection_uses_median_worst_dispersion_and_eight_folds`. Assert log-loss clip 1e-15 then renormalize, weighted Spearman equals weighted Pearson of ranks, and direction cost is action*return minus execution cost only for non-flat action.

  For hand-calculated unit fixtures use explicit support threshold 1 (only row thresholds; minimum-eight-fold selection is still enforced). Inspect emitted metric records by task/horizon/role/metric name, rather than building expected metrics with production helpers.

  ```python
  # Absolute errors 1 and 3, weights .75 and .25: weighted MAE is 1.5.
  assert mae_record["value"] == pytest.approx(1.5)
  # UP return .003, execution cost .001, margin .0005: net diagnostic .002.
  assert net_record["value"] == pytest.approx(0.002)
  assert unsupported_record["status"] == "INSUFFICIENT_SUPPORT"
  assert insufficient_unit["status"] == "INSUFFICIENT_FOLD_COUNT"
  ```

- [x] Run metrics tests; expected FAIL for missing evaluators.
- [x] Implement primary/secondary metrics in spec §11, reliability/ECE/probability diagnostics without calibrator fitting, risk underprediction/top-risk/clip rate, support-aware class and condition slices. Natural/simulated/combined remain separate. Correlation/AUC/ratios undefined by support are explicit, never NaN JSON or fake zero. Compare profiles on own and common eligible populations when alternatives are enabled; default run has only C14/R08. Reference selection excludes diagnostics and units below eight evaluable folds; use specified deterministic tie-breaking.
- [x] Run task tests/full checks; expected PASS. Commit `feat(predict-engine): evaluate weighted OOF baseline evidence`.

### Task 8: Deduplicated rules, robust statistics and Isolation Forest

**Files:** Create `experiments/anomaly.py`, `tests/experiments/test_anomaly.py`.

**Interfaces:**
- Consumes: development fold rows, frozen role contracts/preprocessors, `AnomalyConfig`.
- Produces: `anomaly_view(rows: pa.Table, assessment: pa.Table, role: str) -> pa.Table`; `fit_anomaly(train: pa.Table, contract: ModelInputContract, config: AnomalyConfig) -> AnomalyArtifact`; `score_anomaly(artifact: AnomalyArtifact, validation: pa.Table) -> pa.Table`; `benchmark_corruptions(artifact: AnomalyArtifact, validation: pa.Table) -> AnomalyReport` (Task-8 types).

- [x] Write `test_dedup_cross_horizon_detects_feature_mismatch`, `test_anomaly_weights_normalize_by_instrument_decision_not_base_id`, `test_primary_fallback_detectors_and_thresholds_fit_separately`, `test_hard_rule_precedes_unsafe_then_warning_scores`, `test_corruption_copies_never_enter_training`, `test_no_unavailable_rows_are_scored`. Assert unique decision/variant count is independent of horizon multiplication.

  ```python
  # Two decision times, each repeated for 5m/15m/60m, one variant each.
  assert anomaly_view(rows, assessment, "PRIMARY").num_rows == 2
  assert hard_invalid_score["anomaly_state"].to_pylist() == ["UNSAFE"]
  assert primary_artifact is not fallback_artifact
  ```

- [x] Run anomaly tests; expected FAIL for missing detector pipeline.
- [x] Implement deterministic structural/age/coverage/price-volume/source-quality checks where schema provides evidence; robust training median/MAD; exact spec IF config 200 trees/max_samples min(4096,n)/max_features1/bootstrap false/contamination auto/seed42/n_jobs1. Normalize larger score=more anomalous. Use deterministic base-weighted sampling with replacement of n training rows for IF where pinned API cannot honor fit weights; record sampled-key digest and multiplicities. Derive score quantiles using training population weights, not validation. Train/serialize role-specific preprocessing/detectors. Corruptions are isolated evaluation-only copies for the five spec scenario IDs; not canonical market observations or claimed real anomaly precision/recall.
- [x] Run task tests/full checks; expected PASS. Commit `feat(predict-engine): benchmark role-specific anomaly baselines`.

### Task 9: Local tracker, immutable reports and CLI orchestration

**Files:** Create `experiments/tracking.py`, `experiments/reporting.py`, `experiments/runner.py`, `experiments/cli.py`, `tests/experiments/test_runner.py`, `tests/experiments/test_reporting.py`; modify `predictEngine/pyproject.toml`, `predictEngine/README.md`.

**Interfaces:**
- Consumes: all prior typed artifacts; verified dataset/costs, freeze receipt, seal and global folds.
- Produces: `run_experiment(dataset_root: Path, config_path: Path, output_root: Path, tracking_root: Path, stage: str) -> ExperimentReceipt` (frozen Task-9 type); `main(argv: list[str] | None = None) -> int`; console command `predict-engine-baselines`.
- Stages: `review-inputs` emits development-only proposed review; `freeze-inputs` validates/persists explicit review dispositions without training; `run` requires matching frozen review and seal. No stage unlocks OOS or edits the dataset.

- [x] Write `test_runner_requires_review_freeze_before_fit`, `test_runner_reproduces_ids_and_logs_support_failures`, `test_dirty_revision_not_canonical_and_patch_hash_recorded`, `test_tracker_failure_or_path_collision_does_not_publish_complete_result`, `test_report_numbers_reconcile_and_replay_pipeline_predictions`, `test_cli_exposes_no_network_or_oos_unlock`. Assert report contains failed/deferred units, seal state, dependency/code lineage and independent role transforms.

  ```python
  assert published_seal["state"] == "SEALED/NOT_EVALUATED"
  assert published_manifest["experiment_id"] == replay_manifest["experiment_id"]
  assert not interrupted_output.exists()
  assert "INSUFFICIENT_FOLD_COUNT" in support_report_text
  ```

- [x] Run runner/reporting tests; expected FAIL for absent command/report pipeline.
- [x] Implement staged orchestration with bounded per-fold/role matrices, no global million-row Pydantic objects. Track parent/unit/fold local MLflow runs; record dirty flag/patch hash and clean-revision canonical distinction. Bind environment lock checksum, approved source-time semantics, config IDs, proposal/review deltas and artifact hashes. Publish immutable experiment/contract/processing/fold/seal manifests, health/support reports, OOF Parquet, native pipelines, metrics, anomaly artifacts, Markdown report and PNG timeline/reliability/confusion/coefficients/slice plots. Stage atomically; no overwrite. Derive all report values from machine-readable evidence and cross-reference MLflow IDs. Store artifacts under `D:/AIproject/predict-engine/experiments/<experiment_id>` and tracking under `D:/AIproject/predict-engine/mlruns` via caller-provided paths; scope/count writes against remaining operator budget, never duplicate datasets or raw archives.
- [x] Run fixture CLI integration, whole suite, Ruff and mypy; expected PASS. Verify help distinguishes stages and no broker/source credentials. Commit `feat(predict-engine): publish reproducible phase 4 experiments`.

### Task 10: Real 2026 acceptance and Phase-5 handoff

**Files:** Create `predictEngine/docs/acceptance/2026-10-05-phase-04-baseline-experiment.md`, `predictEngine/docs/reports/phase-04-report.md`; modify scoped README/roadmap status after evidence exists. Real binary artifacts stay outside Git.

**Interfaces:**
- Consumes: Task-9 CLI and immutable machine-readable outputs, approved protocol/config and frozen review.
- Produces: evidence-backed Phase-4 status, replay receipt and Phase-5 reference/OOF/fold/contract/processing/anomaly handoff. No GBDT bundle or OOS validation claim.

- [x] Run metadata/checksum preflight for the exact accepted dataset. Expected: five files match pinned identity, physical checksums/schema/sizes; proposed calendar has nine folds. No locked rows returned or analyzed.
- [x] Run `predict-engine-baselines --stage review-inputs --dataset D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b --config predictEngine/config/phase04_2026_short_history_v1.json --output-root D:/AIproject/predict-engine/experiments --tracking-root D:/AIproject/predict-engine/mlruns`. Expected: development-only input review, no training predictions or target statistics. Explain material gaps/lag under the unchanged PIT contract; do not derive role from global tier counts.
- [x] Record accept/modify/reject decisions and exact selected inputs/numeric rules based only on the pre-metric review. Freeze declarations with the CLI's `freeze-inputs` stage. Expected: immutable paired contracts/processing specs, support gates, mandatory partial-window and delay classes, proposal/config/source-time lineage; otherwise stable insufficient-support output with no relaxed gates.
- [x] Run the same command with `--stage run` after freeze and clean code/environment gates. Expected: complete experiment artifacts and local tracking, OOS remains `SEALED/NOT_EVALUATED`. At least eight evaluable folds per canonical unit, or that unit explicitly `INSUFFICIENT_FOLD_COUNT`; no hiding insufficient fallback classes. A failed gate does not become PASS because the command exits successfully.
- [x] Replay frozen pipeline artifacts on development validation examples and independently recompute representative weighted metrics from OOF files, keyed by fold/role/task/horizon. Expected: same prediction matrices/class order, reconciled support/metrics and unchanged dataset hashes; no OOS read.
- [x] Run `PY -m pytest predictEngine/tests -q`, `PY -m ruff check predictEngine/src predictEngine/tests`, `PY -m mypy predictEngine/src`; expected zero failures/errors. Record actual commands/counts/versions and resource/runtime/storage evidence. Do not copy historical Phase-3.5 test counts as current verification.
- [x] Write real acceptance/handoff documents with experiment IDs/checksums, scope, failed/deferred units and repeatable commands. Record separate implementation/real-run/paired-support completion classifications; if any acceptance prerequisite fails, Phase 4 remains partial/pending, with the reason and no production claim. Make docs visible in main without staging unrelated changes. Commit scoped branch documents `docs(predict-engine): record phase 4 real baseline evidence`.
- [ ] Use executing-plans' required whole-branch fresh-context reviewer once, including this plan/spec, imported research authorities, review focus and ledger rulings. Re-grade findings; one TDD fix pass for Critical/Important; ledger Minors. Run whole suite after fixes, then use finishing-a-development-branch; no automatic integration.

## Self-review and acceptance map

- Spec §1–6 input/roles/contracts/weights: Tasks 1, 2, 4, 5.
- Spec §7 chronology/sealed OOS/eight folds: Tasks 2, 3, 7, 10.
- Spec §8–9 preprocessing/naive-linear suite/class order/risk: Tasks 5, 6.
- Spec §10 anomaly dedup/weights/corruption/thresholds: Task 8.
- Spec §11–12 weighted metrics/calibration diagnostics/slices/PIT market buckets: Task 7; optional development-only market buckets, if enabled, use training-fit thresholds and the same immutable report policy, never future labels.
- Spec §13–16 tracking/report/CLI/stable failures: Tasks 1–9; all errors carry stable machine-readable codes, all expected insufficient-support units are persisted.
- Spec §17–20 test evidence/replay/Phase-5 handoff/acceptance: every task's tests plus Tasks 9–10 and final independent review.
- Task consumers use the same named types/signatures as producers; new typed artifacts are defined by their owning task. No unfinished placeholders, no product code or model metrics are included in this plan.

**Original review request (approved 2026-10-06):** Confirm this plan and the proposed 2026 protocol before inline implementation. The chosen execution method is already `executing-plans`; do not ask the user to select it again.
