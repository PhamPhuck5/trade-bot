# Phase 6 frozen evaluation operator handoff

Phase 6 implements checked preflight, development-only frozen references, immutable OOS
consumption, paired frozen native inference, shared Phase 5.5 accounting, raw-observation stress,
daily uncertainty, support-aware gates, immutable reporting and exact replay.
See [acceptance](../acceptance/2026-10-08-phase-06-locked-oos-validation.md) for actual evidence.
The current real inputs stop at preflight; no real OOS has been read or consumed.

## Operator interface

Installed `predict-engine-validate` and `python -m predict_engine.validation.cli` expose
`preflight`, `run`, `replay`. They require explicit local dataset, Phase 4, Phase 5, policy,
config, registry and output roots. Optional inputs include checked raw snapshot, funding artifact,
manifest-derived horizons, an exact replay artifact and an opaque-ID-to-local-path roots JSON.
Argument misuse exits 2; blocked/contract failures exit nonzero with stable JSON status/code.

```powershell
predict-engine-validate --stage preflight `
  --dataset D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b `
  --phase04 D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea `
  --phase05 D:/AIproject/predict-engine/candidates/230e7ba05b273b73106f0220 `
  --policy D:/AIproject/predict-engine/simulations/69691f09e61d8857373b59927aa0fea8b0650add8740e57c581fceea1d7b4ce4 `
  --config config/phase06_2026_v1.json `
  --registry D:/AIproject/predict-engine/validation/registry `
  --output-root D:/AIproject/predict-engine/validation/preflight
```

`config/phase06_2026_v1.json` freezes explicit gate values and grids. Its empty source-specific
period/bucket/raw-family/scenario declarations are intentionally incomplete; it is not a canonical
run-ready request. An eligible run needs a complete frozen EvaluationRequest plus local roots,
eligible native bundles/policies, all required metadata, raw observations and declared search counts.
No CLI option promotes the current rejected sources or waives their prerequisites.

First execution orders preflight → unconsumed-scope check → exact selected comparator fit on purged
development → manifest freeze → immutable receipt → OOS/native replay → metrics/stress/gates →
publication. Exact replay rehydrates only the already fitted references and original receipt,
checks unchanged manifest and logical outputs, and cannot count as new independent evidence.
Comparator binaries/processing are immutable siblings of publications under the request-derived
`.comparators-<request-checksum>` directory; copied publications need those checked roots supplied.

## Evidence semantics

All horizons, universe, contracts, calibrated/native outputs, policy, slices, scenarios and gates
come from frozen inputs. Primary model/artifact/schema failures cannot activate fallback. Missing
paired output, support, strict outcome tails or required funding stays explicit. Fallback gates
check every supported condition and every mandatory operating class for direction, return and risk.
Natural and simulated capital paths and horizons remain separate, with fixed original weights.

Daily returns come from shared accounting before Sharpe/Sortino or seeded moving-block bootstrap.
Deflated Sharpe requires valid support and declared search statistics; multiple trials without
cross-trial Sharpe variance are explicitly unavailable, not estimated from daily return variance.
The formula follows [Bailey and López de Prado](https://www.davidhbailey.com/dhbpapers/deflated-sharpe.pdf).
Frozen development residual intervals are descriptive uncertainty, not formal risk calibration.
Their bounds and weighted OOS coverage are reported when supplied. Combined research execution
cost is known; separate fee/spread/slippage components remain unavailable without source evidence.

Raw stress removes/withholds real available observations and rebuilds FeaturePipeline. It preserves
strict labels and entry/exit prices, reports shared raw-kind collateral effects, and does not
synthesize markets or source-service failures. Raw hiding can remove an anchor and produce explicit
NO_PREDICTION before model assessment. Each declared scenario has its own replay and status.

## Publication and reports

The immutable evaluation directory contains exactly the 17 files specified by the original design:
manifest, original consumption receipt, seven versioned Parquet tables, decisions, omissions,
four Markdown cards/notes, HTML and checksums. Contained nonsymlink reads verify byte and logical
checksums, manifest/receipt identity and schema metadata. Publication never overwrites a result.
Preflight rejection creates a separate receipt/report without fake empty evaluation tables.

HTML SVG visuals and tables are derived from persisted rows, carry evaluation identity and research
assumptions, and retain unavailable/failed/inconclusive values. Event studies do not form a capital
curve. Cards distinguish development, first locked OOS, exact replay, post-selection analysis and
the absence of observed live-fill evidence. At most an eligible result can be
OOS_VALIDATED_CANDIDATE; PRIMARY_ONLY_VALIDATED remains partial. No status deploys production.

## Verification and decisions

The acceptance document separates controlled native engine verification from blocked real inputs.
Final suite/review evidence and executor rulings are appended at closure. The branch is retained
for review; integration into another branch requires a separate instruction.
