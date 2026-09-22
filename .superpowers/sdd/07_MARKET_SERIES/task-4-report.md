# Phase 7 Task 4 implementation report

## Scope

Implemented only settled USD-M funding and native multi-resolution open-interest ingestion:

- Binance funding history, provider server-time, current OI, and native 5-minute OI history contracts.
- `BinancePollingSource` for 300-second funding discovery and 60-second current OI observations.
- Dedicated funding/OI repositories and conflict-aware batch writers.
- Dedicated `FundingPipeline` and `OpenInterestPipeline` with atomic raw/checkpoint/dirty commits.
- Durable `source_query_frontier_v1` freshness separate from event identity.
- Explicit `provider_history_unavailable` coverage for OI positions outside the bounded history window while a hot current sample can still complete catch-up.

Runtime/Compose registration, statistics reducers, and Task 5-8 candidate files were intentionally not changed.

## Locked semantics covered

- Funding contains settled `/fapi/v1/fundingRate` rows only and always stores source `funding_rate_rest`.
- Funding replay enriches null optional values; conflicting non-null identity values raise `funding_identity_conflict`.
- Current OI uses `/fapi/v1/openInterest`, response `time`, resolution 60, source priority 10.
- Historical OI accepts only native `period=5m`, resolution 300, source priority 20.
- OI winner order is priority, then received time; equal economic values still promote higher authority so a later low-priority correction cannot overwrite them, and an exact authority/time disagreement raises `open_interest_identity_conflict`.
- Every polling observation is persisted promptly rather than waiting for a large batch.
- Funding dirty ranges align to the affected minute; OI dirty ranges align to the entire UTC 5-minute slot.
- Writer conflicts roll back raw/checkpoint state, then record a phase-05 ingestion gap.
- Per-stream serialization prevents live/catch-up query-frontier regression inside the single-instance runtime.
- Source iteration happens outside database transactions and cancellation propagates through source sleep/iteration.

## TDD evidence

RED cases observed before implementation/fix:

- Missing polling/repository/pipeline modules failed test collection.
- Non-native OI history resolution reached HTTP instead of being rejected.
- Old OI history reached HTTP instead of returning `provider_history_unavailable`.
- Provider server-time method was absent.
- Exact funding-window boundary was skipped and caused the polling test to stall.
- Current OI at resolution 300 was rejected before repository priority could be tested.
- Live checkpoints lacked durable query-frontier state.
- Old OI checkpoint queried unavailable history instead of clipping and reporting terminal coverage.

Final verification:

- Task 4 focused REST/normalization/precedence/integration: `84 passed in 4.57s`.
- Complete unit suite: `333 passed in 6.64s`.
- Ingestion-foundation regression: `42 passed in 15.31s`.
- Candle-pipeline regression: `12 passed in 7.83s`.
- `ruff check .`: pass.
- Ruff format check for all Task 4 paths: pass.
- `mypy src`: `Success: no issues found in 74 source files`.

## Deferred integration

- Task 8 must register the two dedicated pipelines and `BinancePollingSource` exactly once; the preserved generic market-series candidate remains unaccepted.
- Data-health rendering of terminal OI history coverage and readiness composition remains Task 8. Task 4 exposes the stable progress reason and durable query frontier needed by that integration.
