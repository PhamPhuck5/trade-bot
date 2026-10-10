# Phase-3.6 follow-up — PredictEngine feature candidates for market_v2

Date: 2026-10-04. Status: design backlog, **not approved implementation**.
Parent: BL-009; [research dossier](../docs/research/phase-03-6-model-input-contracts/README.md).
Names/formulas here are proposed, not available market_v1 dataset columns.
No item blocks the CORE14/CORE21 primary + ROBUST8 fallback V1 path (p36-r2).
Two role processing/model pipelines are required V1 execution work, not deferred V2 features.

## 1. Prioritized candidates, relative difficulty and problems

| ID / priority | Candidate / expected use | Existing source or upstream dependency | Difficulty / problems |
|---|---|---|---|
| PE-V2-01 / first | `trailing_realized_risk_{5,15,60}m_v2`; genuine RiskPersistence comparator and risk-state input | Existing closed 1m candle VWAP inputs; no Historian modification required | Medium: h+1 bars, exact endpoints/availability, quote/base zero semantics, lookback padding, units/proxy version, train/live parity |
| PE-V2-02 / first | Relative volume/flow regime: trailing quote-volume z-score or ratio, EMA flow/persistence, downside realized risk | Existing candles and optional final PT1M statistics | Medium: causal trailing window, fit-free vs train-fitted normalization, missing-window policy, growth/regime drift, latency; avoid redundant feature explosion |
| PE-V2-03 / conditional | OI change with actual prior/latest times, effective interval, source resolution and normalized level | Existing OI when available; H-V2-01 for historical-source feasibility, not fabricated native samples | Medium engine / high source uncertainty: elapsed-time mismatch, unit changes, prior age, sparse coverage, short history, optional-data population bias |
| PE-V2-04 / conditional | Exact-endpoint ETH/SOL returns; later rolling beta/correlation/lead-lag | Existing context candles; no source expansion for exact-return correction | Medium, high if broader lead-lag: calendar alignment, onboarding, exact prior/latest endpoints, causal estimates, universe and dimensionality budget |
| PE-V2-05 / conditional | Aggregate-event size dispersion/concentration: e.g. quantity/notional CV | H-V2-02 mergeable second-moment statistics; current min/max/mean are insufficient | Medium engine / medium-high Historian: moment aggregation, Decimal precision/overflow, batching vs underlying fills, outliers; quantiles need separate design, not inferred from CV |
| PE-V2-06 / later | Funding × OI interactions and cadence-aware funding state | Existing sources if PIT usable; H-V2-01/H-V2-03 for verified history/cadence | Medium-high: settlement vs estimate, variable cadence, sparse join, interactions multiply missingness; incremental benefit not established |
| PE-V2-07 / later | Mark/index basis and BBO spread/imbalance | H-V2-04 durable observation/export contract | High end-to-end: no retrospective BBO reconstruction, source quality/resolution, synchronized clocks, new storage, live latency and recovery |
| PE-V2-08 / later | PIT instrument scale/filter metadata features | H-V2-05 observed_at history; current snapshot is interpretation metadata only | Medium engine / high evidence uncertainty: no retroactive current filters, change events, instrument continuity; metadata can encode eras or identity shortcuts |
| PE-V2-09 / optional | Larger-duration PT1H/P1D trend/drawdown/moments and regime proxies | Existing Historian statistics only if actual availability/retention/export fields fit; candle-derived alternatives preferred where sufficient | Medium-high: completed bucket availability, larger lookback, memory, selection/version budget; never use final day statistics before day close |
| PE-V2-10 / conditional | Gap-aware window companions: observed bar/adjacent-return-pair counts, largest known missing run, effective endpoint interval; optional robust observed-endpoint return | Existing PIT candles/gaps; H-V2-06 only for genuine historical delivery/revision evidence, not to compute candle features | Medium: counts differ from coverage; knowledge-time causality, overlapping-gap union, endpoint interval vs nominal horizon; never bridge missing minutes as fake 1m returns or invent prices. Requires explicit formula/version and parity before any input contract. |

Difficulty is a relative engineering estimate, not elapsed-day promise or performance evidence.
L2/liquidation/news/DL remain BL-008/Phase-12 extensions; no automatic expansion from this packet.

## 2. Formula proposal for the first missing comparator

For horizon h, take **h+1 consecutive closed minute VWAP prices** ending at the last
completed minute at/before decision_time, all available under the current PIT policy.
For adjacent prices p0…ph, propose:

```text
trailing_realized_risk_h = sqrt(sum(log(p_i / p_(i-1)) ** 2, i=1..h))
```

This matches the label aggregation and default price proxy on a past window, not the
future outcome window. It differs from current vol_h population stdev and cannot silently
replace it under market_v1. If execution proxy changes to minute close, the comparator
must declare corresponding past proxy/version; no implicit cross-proxy mapping.

Required companions: missing mask, newest/prior endpoint availability and age, exact-window
coverage and source provenance. No complete h+1 prices => missing, no interpolation or
annualization. Pipeline padding must supply enough historical bars; not merely rename
vol_60m or change training input order. Phase-4 explicit risk-persistence mapping consumes
the new version only after its implementation/parity is verified.

## 3. Boundaries and conditions to open work

- Predictor derivation, transform, ModelInputContract and experiment protocol belong to
  PredictEngine. Historian supplies source observations/statistics, not selected features,
  model roles, horizon labels or fit normalization parameters.
- Existing calendar/funding challengers and current last-known context/OI columns already
  exist. Reopening them with explicit semantics is a Phase-4 proposal revision, not proof
  a new Historian endpoint is necessary. Exact semantics/extensions above need versioning.
- market_v2 must not mutate persisted market_v1 formula/schema. Version feature config,
  dataset schema/identity when needed, source contracts, input contract and preprocessing.
- Before implementation: approve scoped design, source feasibility, exact formula/null/PIT
  policy, cost/storage/latency budget and acceptance checks. Do not implement all nine at once.
- Later gates: source conformance and PIT/parity tests; development-only ablation with
  matched populations, fold support, cost-aware locked-OOS generation, runtime replay.
  Keep locked OOS sealed while choosing inputs; performance claims require actual receipts.

## 4. Upstream handoff

Upstream requests are separately owned in
[Historian datasetV2 packet](../../historian/backlog_document/2026-10-04-dataset-v2-model-input-data.md).
PE-V2-01/02/04 generally require **no** Historian change when current candles suffice.
PE-V2-05 needs additional reusable statistics; PE-V2-07/08 need durable source contracts.
No raw aggTrade retention requirement is introduced by this packet.

## 5. r2 dual-pipeline feasibility decision

No new feature/source is required to propose ROBUST8. Its existing vol/volume/flow values
already support partial observation windows, with factual health. Limits are empirical:
signed return state is reduced; few adjacent pairs can make volatility unstable; missing
latest quote volume prevents the current essential-input gate. Evaluate these limits in
V1 Phase 4–6; do not quietly add PE-V2-10 to fix a failing V1 candidate.
If a new packet is opened, record exact input list, difficulty and acceptance before
implementation. Genuine historical operational latency is not inferred from static exports.
