# Multiframe model V3 implementation plan

Spec: `predictEngine/docs/specs/2026-12-06-multiframe-model-v3.md`.
User explicitly prioritizes richer features, stronger serveable models and actual
experiments over incidental hardening. Earlier V2 review issues are in
`predictEngine/docs/research/action-model-v2-deferred.md` and will stay deferred.
This request authorizes the implementation; do not repeat approval/design gates.

### Task 1: Implement and execute the multiframe experiment

- Create `predictEngine/src/predict_engine/research_multiframe_v3/` with focused
  modules for checked input/feature construction, labels/splits, tree/TCN models,
  inference loading, experiment orchestration and reporting. Reuse existing V2
  accounting and handoff/manifest checks. No old-core refactor.
- Create `predictEngine/config/multiframe_model_v3.json` and narrow tests under
  `predictEngine/tests/research_multiframe_v3/` for causal multiframe features,
  temporal targets/splits, actual tiny model fits/reload and accounting integration.
- Read the binding spec for exact windows, horizons, time limits and candidate
  intent. Freeze actual architecture/hyperparameters and lineage before scoring.
- Verify GPU/CPU inference, train all nine expanding folds for all three model
  families (TCN may fit joint horizons), save checkpoints and bounded progress.
- Run all financial variants, monthly resets and stress using common costs;
  independently reconcile representative active fills/funding and inspect plot.
- Produce Vietnamese deliverables in original chat outputs/multiframe-model-v3,
  including feature inventory, native model serving examples and deferred issues.
- Run only focused verification needed for correctness, serving and meaningful
  comparison; no broad review or unrelated fixes. Log deferred findings.
- Commit task source/tests/config/docs, update this plan with actual commands and
  artifacts, write completion report with real results and limits. No merge/push.

## Executed result

Completed9folds,63native CPU-checked bundles and27financial trials. All27 lost;
XGBoost60 conservative was least negative at-30.15USDT on1000initial. Focused
tests passed6/6 in42.93s. User's subsequent request to isolate predictor versus
action effects was executed with cached weights/OOF forecasts and unchanged
accounting. Detailed actual results are recorded in
`docs/reports/2026-12-06-multiframe-and-action-diagnosis.md` and the separate local
Vietnamese reports. Incidental hardening/review loops remain deferred per user.
