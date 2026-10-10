# Phase 7 review and fix record

Historical review applies to 01904bb. I1 was reproduced in eight real-file/service cases and fixed at cb184e3; eight regressions PASS, Ruff and strict mypy PASS. Final full-suite verification after the one fix pass: 814 PASS, no skips, 2280.69s on cb184e330a47026f9b0e50b13119d95d879fee8b. No second reviewer was dispatched; the initial No verdict below is historical, not an unresolved finding.

# Phase 7 whole-branch final review

Base: `11e0e85faa2cc8863bbcbf21fe7b39101b8368cb`  
Head reviewed: `01904bba6db6af30fb7708592afceaf2ee93b987`

One fresh review, no subagents. Reviewed the supplied whole-branch diff, changed runtime/tests/docs, relevant existing native/PIT/assessment adapters, amended Phase-7 plan, gap-routing/dual-pipeline designs, Phase-5/6 specifications and execution-ledger rulings. Source, index, HEAD and branch were not changed. This report is the only written review artifact. The controller's 806-test full suite, 88-test Phase-7 matrix, Ruff, strict mypy, build and wheel smoke are existing verification evidence, not reruns by this reviewer. One small in-memory reproduction ran with Python -B, without training, artifact writes or real-source/OOS reads.

### Strengths

- Canonical contracts remain unchanged. Processing/transform bindings validate task/role identity, pairing and mandatory support (`runtime/bundles.py:51`, `runtime/bundles.py:102`). Native identity reuse follows the amendment and Phase-5 artifacts.
- Requirements retain task/anomaly bindings and deterministic deduplication (`runtime/requirements.py:83`). Each selected task projects its own pipeline/order (`runtime/service.py:245`); shared pure features do not merge model/calibration state.
- Whole-horizon routing requires all primary or all eligible fallback tasks, retains material classes and rejects structural corruption before fallback (`runtime/features.py:106`, `runtime/features.py:194`, `runtime/routing.py:15`). One primary task degrading while two pass is handled by the same all-task logic.
- Primary-only topology avoids missing fallback access; tolerated future timestamps clamp the cutoff; horizon errors do not discard other results or retry another role (`runtime/features.py:213`, `runtime/health.py:37`, `runtime/service.py:176`). Selected-role anomaly gating precedes models.
- Admission binds candidate/evaluation/receipt/gate/feature-config metadata before estimator loading (`runtime/loading.py:71`). Documentation distinguishes synthetic software evidence from blocked real acceptance.
- Audit persists final written status and preserves predictions without re-inference on sink failure (`runtime/audit.py:33`). Finite outputs and detailed lineage support inspection/replay.

### Issues

#### Critical (Must Fix)

None found.

#### Important (Should Fix)

**I1 - Lazy estimator loading does not verify the previously admitted native artifact identity.**

- **Location:** `predictEngine/src/predict_engine/runtime/loading.py:143` through cache insertion at line 151; stale lineage is emitted at `predictEngine/src/predict_engine/runtime/service.py:261`.
- **Problem:** Admission verifies task-reference checksums, but first use later calls `adapters.load_native(directory)` directly. Only `model.contract == binding.contract` is compared to the admitted binding. The adapter verifies model bytes against the current native.json and takes best_iteration from that current file (`models/adapters.py:245`, `models/adapters.py:255`, `models/adapters.py:272`); it does not know the admitted native.json/model digest.
- **Trigger:** Admit a descriptor, then replace native.json/model files before that task/role's first use. A replacement with the same contract and updated local model checksum passes. Even changing only native.json's best_iteration preserves the model-file checksum and contract while changing executed trees. Fallback can remain unloaded for a long time, so this is not merely a small admission-time race.
- **User effect:** Inference can succeed using unvalidated native state while retaining the old bundle/evaluation/model lineage. It no longer faithfully replays the admitted candidate and violates artifact fail-closed behavior.
- **Small reproduction:** Instantiate LocalHorizonBundle with FixtureBundle capabilities and an admitted task reference, then run the real predict_task/load_native/predict/calibration path. Mock only filesystem bytes/digest and the native booster constructor. Use the same contract/model bytes but best_iteration=1 versus 2 in fresh lazy-load instances. A deterministic booster returning logits [0,0,num_iteration] yielded probabilities `(0.2119415576, 0.2119415576, 0.5761168848)` and `(0.1065069789, 0.1065069789, 0.7869860422)`. Both succeeded under identical admitted capabilities/model version. This establishes the absent identity check, not trained-model quality.
- **Fix:** Bind lazy loading to the stored admitted task-reference checksums, including native.json and model bytes, before caching/executing. Cover metadata controlling inference, not just contract equality or the binary hash. Preserve metadata-only describe and selected-role loading. Add focused regressions for post-admission metadata change and same-contract estimator replacement; expect artifact failure without another-role retry.

#### Minor (Nice to Have)

None raised.

### Recommendations

Resolve I1 with a focused identity fix and regressions. Preserve the current role/feature separation and explicit partial-validation semantics. Existing full-suite success does not exercise post-admission artifact replacement.

### Declined to judge

- Real predictive quality, profitability, OOS acceptance and deployment promotion: real handoff is BLOCKED; synthetic receipts certify software only.
- Reading real raw batches, datasets or prediction tables to reconstruct Phase-6 evidence: prohibited review scope; metadata admission is reviewable without those reads.
- Retraining, fitting calibration/uncertainty, unlocking or re-evaluating OOS: prior-phase responsibilities and explicitly unauthorized.
- Authenticating a malicious descriptor plus a fully coherent replacement evaluation publication: descriptors are trusted local inputs, not a signed distribution system. Preserving the already admitted identity is in scope and is I1.
- Hostile concurrent filesystem writers racing a verified read at syscall granularity: no adversarial concurrent-write threat model is specified. Ordinary replacement before lazy loading is I1.
- Malicious mutation of private caches or arbitrary trusted in-process adapter objects: Python callers can replace their own state/code; this is not an isolation boundary. Canonical input and artifact validation were reviewed.
- New feature-provider algorithms, market_v2 semantics and non-native fitted transforms: the amendment targets existing builders/native identity artifacts; extensions need their own versioned implementations/contracts.
- Redesigning inherited canonical family-coverage-only predictor support: the unchanged contract requires predictor suffixes to have feature rules; this is prior contract scope, not a new Phase-7 capability.
- Formal prediction intervals or numeric corrections from uncertainty metadata: Phase 5 defines descriptive metadata, not a required output transform; checksum lineage was reviewed.
- Transactional/durable audit, multi-process append guarantees, crash recovery, rotation and retention: authorized audit is best-effort JSONL without WAL/retry/background persistence.
- Production throughput, concurrent scheduling, deployment resource budgets and network integration: passive local runtime scope includes no scheduler/production workload. Per-request determinism and horizon isolation were reviewed.
- Fresh standalone dependency installation/cross-machine portability: reported wheel smoke explicitly bridges locked dependencies; no fresh offline-install claim was accepted.
- Repeating the inherited full suite or heavyweight training solely for review: controller supplied stable-snapshot evidence and prohibited redundant reruns; the identity hypothesis used a small reproduction.
- Removing dormant fallback files from an immutable existing Phase-5 publication: changes the publication/receipt binding and is unauthorized artifact repair. Restricted runtime capabilities without fallback and their degradation behavior were reviewed.

### Assessment

**Ready to merge? No.**

**Reasoning:** Routing, role separation, cutoff, horizon isolation and audit substantially implement the amended plan. I1 must be fixed because lazy loading can execute different native state under the identity and validation status of the admitted candidate.
