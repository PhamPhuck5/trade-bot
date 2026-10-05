# Two role-specific processing/model pipelines — p36-r2

Date: 2026-10-04. Architectural design, not implemented serving/training behavior.
Authority: user's clarified primary/fallback requirement; [proposal definitions](candidate-contract-proposals.md).
All candidate memberships/thresholds are `PROPOSED / PRE_COVERAGE`.

## 1. Intent and alternatives

V1 must provide useful, auditable predictions on both healthy contracted inputs and a
declared, bounded range of delayed/gapped inputs. Fallback is a dedicated processing/model
system, not a primary model with a different name, a naive constant, or exception recovery.

| Approach | Assessment / trade-off |
|---|---|
| Two role-specific pipelines sharing immutable inputs/PIT/feature implementations | Selected: independent inputs, populations, transforms, fitting/calibration and lifecycle, without duplicate source acquisition or storage. Current catalog suffices for a designable V1 path. |
| One processed vector, swap only the estimator | Not selected: does not design handling suitable for degraded inputs and ties both roles to the same preprocessing/schema assumptions. |
| Separate source ingestion, stores and repair systems per role | Deferred: duplicates storage/operational responsibility; would make predictEngine own Historian work without evidence of need. |

Sharing a pure feature function or normalized source is allowed. Independence means each
role's complete processing specification and fitted state are explicit/replayable, not
that every line of implementation must be duplicated or use a different model library.

## 2. Boundaries and processing flow

```text
Historian export/live payload -> canonical MarketDataBatch -> shared PointInTimeView
                                      |
                        structural / availability guards
                                      |
                  +-------------------+-------------------+
                  |                                       |
         PRIMARY processing spec                 FALLBACK processing spec
         existing feature derivation             existing feature derivation
         CORE14 or reviewed CORE21                 ROBUST8 + factual m/a/c
         own eligibility/projection               own eligibility/projection
         own fitted transform/model               own fitted transform/model
         own calibration/uncertainty               own calibration/uncertainty
                  +-------------------+-------------------+
                                      |
                  role router -> three-task fusion -> PredictionEnvelope
```

Diagram denotes dependencies, not a requirement to invoke both estimators. Runtime first
assesses primary; if healthy it executes only primary. Expected contracted degradation
opens fallback assessment; only validated conditions with all required fallback task
contracts passing execute fallback. Otherwise return an explicit unavailable/failure result.
Data/anomaly guards run before the selected model; valid output is not an order permission.

Phase 3.5 persists a role-neutral catalog and strict labels, not either role vector.
Phase 4–5 project role views from it; Phase 7 replays the same feature/projection/transform
specifications over supplied PIT inputs. No duplicated dataset or raw aggTrade retention.

## 3. Concrete starting V1 proposals

Primary CORE14 preserves multiscale returns/volatility, latest range/activity, volume/VWAP
and taker imbalance. CORE21 is an independently declared primary alternative adding seven
statistics inputs, not a mandatory default or fallback dependency.

Fallback ROBUST8 ordered values:

```text
vol_5m
vol_15m
vol_60m
range_1m
log_quote_volume_1m
volume_ratio_5m
imbalance_1m
imbalance_5m
```

Fallback predictor order: all eight f values, then eight m masks, eight a ages, eight c
coverage values: 32 raw predictors. Required assessor companions retain actual health.
Never inherit primary ordered columns, scaler/imputer state, calibration or uncertainty.

Why these inputs (R03/R12 evidence, design inference): existing volatility uses only
adjacent observed minute pairs; it does not bridge missing minutes. Volume/flow can emit
finite partial-window values with coverage. Range/activity survive bounded delay when the
last observed bar remains usable. Exact-window returns are excluded because current
implementation emits missing unless endpoints and coverage are complete; VWAP distance
is excluded to reduce dependence on usable quote/base-derived VWAP. These exclusions
do not assert that excluded inputs have no predictive value. The 60m risk/return tasks may
lose useful signed context: measure this in Phase 4–6, do not assume success from semantics.

Essential fallback inputs: range_1m and log_quote_volume_1m observed, c>=0.60, known age
<=300s; the other six allow missing, c>=0, known ages<=300s. Anchor<=300s. Primary defaults
remain anchor/selected ages<=120s and selected c>=0.95. Numbers and essentials are reviewable
assumptions, not externally proven optimal limits; no maximum arbitrary gap-count rule.

Stale known values beyond fallback limit are unsupported, not silently remasked or filled.
An allowed missing f/a may undergo train-only numerical imputation in a linear model;
that is not a reconstructed market observation. Tree models keep NaN (X03/X04); original
m/a/c, omissions and lineage remain unchanged. No synthetic price/target or future input.

## 4. Independent lifecycle and published artifacts

Each task/horizon/role carries a versioned processing manifest with:

- feature implementation ID/version/config and source time policy;
- exact input requirements, projection/order, null rules and health/freshness conditions;
- preprocessing algorithm/config, train-fitted state or explicit native-NaN identity,
  retained/dropped output columns and checksums;
- own population/scenario-policy references and global fold IDs;
- own estimator, calibration-or-identity and uncertainty artifacts/checksums;
- matching anomaly input/preprocessing references and compatibility checks;
- training dataset/config/code/environment lineage and contract checksum.

Identity binds task/horizon/role and processing configuration; changing a role pipeline
creates a new contract/candidate generation. Runtime may cache identical pure feature
derivations by full implementation/version/config key, but fitted role state cannot be shared
by accident. One fallback per task/horizon covers validated conditions; no model per gap pattern.

Training is separate: healthy observed population for primary; natural or explicitly
versioned degraded-input scenarios for fallback, both with the same untouched strict labels
and temporal/base grouping. Augmentation stays outside canonical 3.5 output; no requirement
to simulate gaps to close this research phase. Natural and simulated evidence remain separate.

## 5. Required capability versus supported-condition discovery

Before model metrics, Phase 4 records the intended V1 operating envelope and mandatory
material-degradation classes: for CORE14, partial core windows and bounded freshness delay;
for an enabled CORE21 alternative also loss of its trade-activity inputs and their declared
combinations. Classes can share the existing partial_core_window condition ID, but support
and metrics must distinguish partial-window and delay evidence. No exhaustive tiny-gap taxonomy.
Freeze actual thresholds, support gates and required classes in the protocol before training.

Phase 5 may discover a supported subset by its existing one-pass development protocol.
An empty set produces an explicit insufficient-support result; no empty-set success/retrain.
A subset excluding an intended mandatory class is partial research progress, not full V1
completion. Changing the intended scope requires an explicit reviewed generation before
the corresponding evaluation, never dropping OOS losers from the same candidate.

Phase 6 full acceptance requires primary and fallback evidence for every frozen required
class/condition in that horizon. PRIMARY_ONLY_VALIDATED remains an honest partial status,
not complete gap-resilient V1. It cannot authorize full deployment or silently advertise
fallback support. Restricted primary-only diagnostics remain useful while fallback is pending.

## 6. Implementation work and feasibility

No new observation/formula is required for the starting V1 pair. This is not a statement
that runtime code already exists: Phase 4/5/7 must implement the design below.

| Work | Owner | Relative difficulty | Problems / required evidence |
|---|---|---|---|
| Separate CORE14/21 and ROBUST8 projection/config | Phase 4/7 | Low-medium | Exact input/output order, union planning, no unused-family routing, feature revision parity |
| Separate linear transform and native-NaN tree handling | Phase 4/5/7 | Medium | Train-only fitting, all-missing columns, fitted-state/calibrator swaps, source masks retained |
| Partial/stale eligibility and role switch | Phase 4/7 | Medium | Structural validity vs expected degradation, bounded anchor, all three task contracts must pass |
| Fallback training/support/calibration | Phase 4/5 | Medium-high; empirical uncertainty high | Enough natural examples, separate scenario artifact if needed, class/fold support, health-era shortcuts |
| Role-transition/cost-aware validation | Phase 5.5/6 | Medium-high | Consistent capital path, no forward-filled scores, funding independent of predictors, no OOS tuning |
| Serving/cache/audit lineage | Phase 7 | Medium | Same PIT/config/projection/transforms, no network fetching, avoid per-role full-data duplication |

These are execution tasks under V1, not new market_v2 features and not implemented here.
Feature additions and missing sources are itemized in the linked PredictEngine/Historian
V2 packets; difficulty is a design estimate, not a measured duration or model result.

## 7. Safety boundary and future validation examples

- Healthy contracted inputs with unrelated OI/context missing -> primary.
- Return window has a material hole; fallback essentials remain valid -> fallback if validated.
- Input delayed beyond primary budget but within fallback budget -> fallback if validated.
- CORE21 trade statistics absent but ROBUST8 valid -> fallback if that condition is validated.
- Anchor missing/too old, malformed masks/negative or nonfinite ages, invalid coverage,
  incompatible artifacts or model crash -> explicit NO_PREDICTION/failure, not guessed values.
- Recovered primary inputs -> primary on the next eligible decision; no score carry-forward.

Risk/OMS Phase 10 defines behavior for valid degraded predictions and unavailable predictions,
including existing-position handling and new-entry permission. The bot receives a definite
status/reason/policy input, but the engine cannot promise a prediction or a trade for every outage.
