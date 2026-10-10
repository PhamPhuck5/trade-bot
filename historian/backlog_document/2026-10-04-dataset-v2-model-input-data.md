# Phase-3.6 follow-up — Historian datasetV2 upstream data packet

Date: 2026-10-04. Status: backlog feasibility/design, **not approved implementation**.
Consumer: [PredictEngine feature candidates](../../predictEngine/backlog/2026-10-04-market-v2-model-input-candidates.md).
Current V1 CORE14/CORE21 primary + ROBUST8 fallback uses existing source contracts; it must not wait
for this packet. DatasetV2 here denotes future versioned upstream data, not a silent
upgrade to training_full_v1 or permission to alter frozen V1 exports.

## 1. Requests, difficulty and unresolved problems

| ID | Request / consumer | Difficulty | Problems and design deliverable before implementation |
|---|---|---|---|
| H-V2-01 | Research historical OI source feasibility and exact native units/resolution; PE-V2-03/06 | High uncertainty | Determine official public metrics/archive availability, actual earliest date, fields, contract/base/notional units, resolution, revision/availability policy and real coverage. REST Open Interest Statistics documents only latest month and periods >=5m; config cannot invent 2020 native 1m OI. A 5m archive is not a 1m native record. Feasibility report may conclude unavailable. |
| H-V2-02 | Add mergeable aggregate-event quantity/notional second moments; PE-V2-05 | Medium-high | Schema v2 proposal with count/sum/sum-of-squares or stable mergeable moments; zero-event null policy, Decimal precision, rollup merge, bounded archive rebuild cost and coverage provenance. Current min/max/mean/count cannot reconstruct variance/CV. Quantiles/concentration beyond moments require separate sufficient-statistic design. |
| H-V2-03 | Funding cadence/history and PIT source policy evidence; PE-V2-06 and evaluation accounting | Medium | Establish actual settled payments, interval changes, observed/received vs event time, fields in existing records/export and historical coverage. First audit existing funding data; only add durable interval history if current contract cannot represent it. No guessed payment schedule, future estimated rate or fake zero payment. |
| H-V2-04 | Durable mark/index observations and optional BBO with bounded cadence; PE-V2-07 | High | Source/native timestamp/received-time, resolution, replay/recovery, retention/export schema, storage/latency budgets. Latest RAM cache is not historical coverage. Cannot reconstruct past BBO from candles. Reuse existing mark/index/BBO and microstructure backlog, do not activate L2 automatically. |
| H-V2-05 | Versioned instrument metadata observations with observed_at; PE-V2-08 | Medium-high | Capture/filter changes and knowledge time, instrument continuity, schema/export lineage. Current snapshot does not prove historical tick/step/min-notional/contract/funding-interval settings. No backdating current metadata. Historical data may remain unavailable. |
| H-V2-06 | Availability/delivery/revision evidence for future as-was degradation studies; PE-V2-10 and live-lag validation | Medium-high / historical feasibility uncertain | Audit existing event/received/gap-known clocks first. If insufficient, design bounded observation-publication/revision history and export semantics, without interpreting computed_at as historical availability. Static archive reconstruction cannot prove historical network latency. Existing timestamps may suffice for some studies; missing historic evidence remains unavailable, never invented. Storage/retention and schema policy require approval. |

Priority: source feasibility first for H-V2-01/03; H-V2-02 only if consumer approves a
specific dispersion feature; H-V2-04/05 after V1 baseline and measured use case. None is
a mandatory Phase-11 repair or prerequisite to finish the Phase-3.6 design dossier.
H-V2-06 is optional evidence work, not required to build either current-catalog V1 pipeline.
Separate controlled input-delay scenarios remain legitimate labeled research counterfactuals,
not proof that the same delivery delays occurred historically.

## 2. Not requested from Historian

- Exact trailing realized-risk, rolling normalization, context returns/beta and model
  feature selection are PredictEngine work when existing candles/source fields suffice.
- Do not store labels, choose task/horizon/primary/fallback, fit training transforms or
  encode model-input eligibility in Historian metadata.
- No need to export durable raw aggTrades for V1 or the reusable statistics in this packet.
- No extra 5m/15m candle artifacts: existing 1m export can be aggregated by consumer;
  query-derived interval contract remains separate from stored/export-native resolution.
- No “fill every tiny gap” requirement. Report source feasibility and material coverage/
  availability limitations relevant to the approved consumer contract.

## 3. DatasetV2 source/export acceptance design

Before a future implementation packet is accepted, define:

1. Source/license/capability, exact fields/units/native cadence, identity and time semantics.
2. Event time versus knowledge/received time and archive revision policy. No historical
   availability invented from download date or renamed cutoff. If only retrospective
   reconstruction is possible, expose a distinct explicit policy/version for consumer review.
3. Schema/profile version and no-fallback rule. Do not change meaning of V1 native OI,
   aggregate-event statistics, finality or manifest under the same version.
4. Actual coverage/onboarding/unavailable states and lineage; zero rows allowed explicitly,
   not represented as synthetic market values. Development evidence must be safely separable
   by downstream consumer without revealing its locked OOS.
5. Bounded rebuild/retention/scratch budget and resumable cleanup. For trade archives,
   ingest/process in chunks and retain reusable final statistics, not raw archives after
   successful checkpoint. Any deletion requires verified targets and recoverability; this
   packet does not itself authorize deletion or run backfill.
6. Source conformance, time-boundary/static snapshot, Decimal/moment merge, replay/recovery
   and export compatibility acceptance checks before publishing datasetV2.

Existing operator scope is 30,000,000,000 bytes and V1 dataset hard cap 25 GiB (effective
cap can be smaller). This is context, **not a promise new history fits** and not permission
to increase it. No mandatory 8 GiB reserve. Future packet must measure/reconfirm budget;
insufficient disk is reported to operator, not handled by silently dropping history.

## 4. Evidence for the historical-OI limitation

[Binance official USD-M market-data REST reference](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data),
Open Interest Statistics section, reviewed 2026-10-04. Documented history/cadence limitation
applies to that REST endpoint only; separate public archives remain an unverified research
question. Do not conclude they exist, contain native 1m samples, or have PIT timestamps
until a source-specific feasibility audit demonstrates it.
