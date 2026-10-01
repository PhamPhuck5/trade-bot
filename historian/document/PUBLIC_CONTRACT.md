# REST and MCP Public Contract

## Authentication and readiness

All `/v1/**` and `/mcp` requests require `Authorization: Bearer <api-key>`. Missing, malformed or incorrect credentials return HTTP 401 before route/tool logic. Comparison is constant-time and neither the token nor cursor-signing material is logged.

After authentication, both transports use the same readiness gate. Until every required configured stream has persisted valid data and caught up to its live frontier, requests return HTTP 503 with code `historian_not_ready` and `Retry-After: 5`. Health routes remain public. `/v1/data/freshness` is not a readiness bypass; startup diagnostics belong to `/health/data`.

## Canonical request rules

- Public instrument key is `(exchange,market_type,symbol)`. `market_type` is `spot|usd_m_perpetual`; `symbol` is the canonical uppercase symbol stored in `instruments.symbol`.
- Series ranges are required UTC RFC-3339 timestamps and half-open `[start,end)`. Reject naive timestamps, `start >= end`, timestamps outside PostgreSQL range and a cursor whose range/filters differ from the repeated request. Bounds may be unaligned and are never rounded; membership uses trade `event_time`, candle `open_time`, funding `funding_time`, OI `sample_time` or statistics `start_time` exactly.
- Series sort order is chronological ascending. Default `limit=500`, valid range `1..5000`; repositories fetch `limit+1` and never use SQL `OFFSET`.
- OI requires one explicit positive `resolution_seconds`; it must belong to configured `query_open_interest_resolutions_seconds` (default `{60,300}`). A request reads only that native resolution and never substitutes or interpolates another lane.
- Candles accept a positive `interval_seconds` that belongs to configured `query_candle_intervals_seconds` (default `{60,300,900}`); `include_open=false` by default. Interval 60 reads authoritative stored 1m candles. Intervals 300/900 aggregate complete consecutive 1m children at query time and report `source=derived_1m`; no duplicate 5m/15m series is persisted.
- Market statistics require one enabled `duration_code` and `feature_schema_version`; defaults expose `PT1M|PT1H|P1D|P1W|P1M|P1Y` and schema `1`. No other duration/schema is substituted.
- Configured query allowlists are non-empty subsets of capabilities actually materialized by the pipeline. Unsupported capability validation occurs before repository access.
- `GET` list values repeat the key, for example `symbol=BTCUSDT&symbol=ETHUSDT`; no comma parsing.
- Decimal values serialize as strings and timestamps as UTC strings ending in `Z`. JSON integers remain integers.

## Pagination and consistency

The first page obtains database time and sets the exclusive event-time cutoff to `min(request.end,database_time)`. Later pages reuse the signed cutoff. Instrument listing uses the same database-time cutoff against `created_at`. `as_of` may advance between requests; `snapshot_cutoff` stays fixed.

Cursor v1 canonical payload is UTF-8 JSON with sorted keys and no insignificant whitespace:

```json
{"c":"2026-09-11T00:00:00.000000Z","e":"2026-09-10T00:00:00.000000Z","l":["2026-09-10T23:59:00.000000Z","123"],"q":"<64-lowercase-hex>","r":"2026-09-10T00:00:00.000000Z","v":1}
```

- `q` is SHA-256 of canonical JSON containing operation name, resolved instrument ID where applicable, full original range, exact requested interval/resolution/duration/schema, normalized filters and ascending sort definition. `limit` and cursor are excluded, allowing a caller to lower page size.
- `e` is the effective start fixed by the first page for ordinary time-series queries; `r` is that page's trade/statistics retention boundary or null. Both are null only for instrument and overlapping-gap pagination, whose semantics do not use a series retention decision.
- `l` is the last returned sort tuple. Timestamps are fixed six-digit UTC strings; 64-bit IDs are decimal strings inside the opaque cursor.
- Sort tuples are trades `(event_time,native_aggregate_id)`, OI `(sample_time)`, candles `(open_time)`, funding `(funding_time)`, statistics `(start_time)`, gaps `(gap_start,id)` and instruments `(exchange,market_type,symbol)`.
- Token format is `<base64url(payload-without-padding)>.<base64url(hmac-without-padding)>`. HMAC-SHA256 input is `b"historian-cursor-v1\0" + payload`; key is the API key bytes. Compare signatures with `hmac.compare_digest`.
- Reject token bytes longer than 2048 before decoding; reject unknown version/key, invalid base64/JSON/types/time/tuple, non-canonical payload, signature failure, fingerprint mismatch and last time at/after cutoff. Time-series last times must also be inside their original request range. Gap cursors do not apply the request-start lower bound because an overlapping gap may begin before `start`; the signed fingerprint still binds the overlap range. All failures become the same `invalid_cursor` error; API-key rotation invalidates old cursors.
- For trade/statistics page continuation, re-read the monotonic retention boundary. If it advanced past signed `e`, return `cursor_expired_by_retention`; never recompute/clamp to a different effective range inside the same pagination session.

The cutoff prevents event times newer than the first page from entering later pages. It is not an MVCC snapshot: repair can insert or replace an older identity between requests. Every page therefore says `snapshot_consistency="bounded_event_time"`; reproducible training data requires Phase-09 repeatable-read export.

## Shared success and error shape

Every REST list/query and successful MCP data tool returns the same typed object:

```json
{
  "data": [],
  "meta": {
    "as_of": "2026-09-11T00:00:01.000000Z",
    "snapshot_cutoff": "2026-09-11T00:00:00.000000Z",
    "snapshot_consistency": "bounded_event_time",
    "instrument": null,
    "next_cursor": null,
    "partial": false,
    "coverage": {"state":"complete","reason_codes":[]},
    "gaps": [],
    "gaps_truncated": false,
    "source_semantics": {},
    "raw_retained_from": null,
    "statistics_retained_from": null
  }
}
```

`meta.instrument` is `{exchange,market_type,symbol}` for a single-instrument series/freshness/gap query and null for instrument-list/latest multi-symbol calls. This avoids repeating identity on every time-series row without exposing `instrument_id`.

`partial` describes data completeness over the original requested range, never “there is another page.” It becomes true for intentional retention clipping, unresolved/failed overlapping source gaps, explicit provider-history unavailability or unfinished archive/bootstrap coverage. Series `meta.gaps` contains synthetic gaps plus durable statuses `detected|queued|repairing|failed`, sorted by `(start,end,feed_type,id)`, capped at 100 after merging and marks `gaps_truncated=true` when more exist. Resolved gaps remain available from the dedicated gap endpoint but do not degrade series coverage. Metadata never includes `stream_key`, `last_error`, provider URLs or exception text.

REST error envelope:

```json
{"error":{"code":"range_limit","message":"Public safe message","retryable":false,"details":{}}}
```

Stable mappings:

| Domain code | REST | Retryable | Meaning |
|---|---:|---:|---|
| `authentication_failed` | 401 | false | Missing/malformed/wrong Bearer key |
| `historian_not_ready` | 503 | true | Required runtime/data gate has not passed |
| `invalid_request` | 422 | false | Invalid type, enum, UTC or range |
| `invalid_cursor` | 422 | false | Any cursor validation failure |
| `cursor_expired_by_retention` | 410 | false | Retention advanced past the page-one effective start; restart without cursor |
| `range_limit` | 422 | false | Limit or bounded-result rule violated |
| `unsupported_interval` | 422 | false | Candle interval is outside configured query capabilities |
| `unsupported_resolution` | 422 | false | OI resolution is outside configured query capabilities |
| `unsupported_duration` | 422 | false | Statistics duration is outside configured query capabilities |
| `unsupported_schema_version` | 422 | false | Statistics schema is outside configured query capabilities |
| `instrument_not_found` | 404 | false | Canonical instrument key absent |
| `latest_price_not_found` | 404 | false | Current aggTrade stream has no retained observation for a requested instrument |
| `range_not_retained` | 410 | false | Entire requested range intentionally EOL |
| `latest_price_unavailable` | 503 | true | A requested instrument's aggTrade stream is not current |
| `database_unavailable` | 503 | true | Query cannot reach DB |
| `response_too_large` | 422 | false | Canonical JSON exceeds 8 MiB; lower limit |
| `range_not_finalized` | 409 | true | Export range contains an open candle or non-final statistics row |
| `export_not_found` | 404 | false | Export UUID is unknown |
| `export_not_completed` | 409 | true | Manifest/artifacts are requested before successful publication |
| `artifact_not_found` | 404 | false | Artifact UUID does not belong to the requested export |
| `export_deleted` | 410 | false | Export or artifact was explicitly deleted |
| `export_storage_unavailable` | 503 | true | Export filesystem cannot safely accept or serve the artifact |
| `raw_retention_state_missing` | 500 | false | A current required aggTrade stream violates its retention-state invariant |
| `internal_error` | 500 | false | Sanitized unexpected failure |

MCP argument-schema failures are SDK validation errors. Domain failures use the same stable code/message/retryable/details serialized into a safe MCP tool error (`isError=true`); success uses structured output inferred from the shared Pydantic response model. No raw exception crosses either transport.

## Retention and coverage

- Trade service reads `raw_trade_retention_state.retained_from`. For a stream whose hot catch-up reports complete, missing state is an internal invariant failure. A disabled/non-applicable feed returns unavailable `feed_not_configured`; an optional configured feed still catching up returns partial `feed_not_current` with a null boundary. None is guessed from `MIN(event_time)` or configuration.
- Statistics service reads `statistics_retention_state.eol_through` for exact `(instrument,duration,schema)`. No row means no intentional statistics EOL.
- If `end <= retained_from`, raise `range_not_retained`. If `start < retained_from < end`, clamp the effective start, return the suffix, set `partial=true`, populate the matching retained-from field and add synthetic gap reason `raw_trade_eol` or `statistics_eol` over `[start,retained_from)`.
- Page one signs its requested/effective retention decision. Later pages reuse it or fail with `cursor_expired_by_retention`; pagination never silently adopts a newer boundary.
- Retention state is not a completeness claim. Gaps/archive/statistics coverage still determine `partial` inside the retained range.
- A query never downloads archives, rebuilds EOL statistics, mutates checkpoints or waits for bootstrap.

## REST endpoints

| Endpoint | Required query | Optional query |
|---|---|---|
| `GET /v1/instruments` | — | `exchange`, `market_type`, repeated `symbol`, `status`, `limit`, `cursor` |
| `GET /v1/prices/latest` | `exchange`, `market_type`, repeated `symbol` (1..100) | — |
| `GET /v1/trades` | instrument key, `start`, `end` | `limit`, `cursor` |
| `GET /v1/candles` | instrument key, `start`, `end` | `interval_seconds=60|300|900`, `include_open=false`, `limit`, `cursor` |
| `GET /v1/funding` | instrument key, `start`, `end` | `limit`, `cursor` |
| `GET /v1/open-interest` | instrument key, `resolution_seconds`, `start`, `end` | `limit`, `cursor` |
| `GET /v1/market-statistics` | instrument key, `duration_code`, `start`, `end` | `feature_schema_version=1`, `limit`, `cursor` |
| `GET /v1/data/freshness` | instrument key | — |
| `GET /v1/data/gaps` | instrument key, `start`, `end` | repeated `feed_type`, repeated `status`, `limit`, `cursor` |

`GET /v1/instruments` sorts/keysets by public natural tuple `(exchange,market_type,symbol)`, excludes instruments created after its first-page cutoff and returns normalized metadata fields; raw exchange metadata JSON is not public. Empty filters return an empty page, not 404. All single-instrument series endpoints resolve once and return `instrument_not_found` when absent.

Latest price performs one bounded DB query per requested set and reads only the newest retained aggTrade. It never queries or substitutes candle close. Every successful item has non-null `price`, `price_time`, literal `source=agg_trade` and `age_seconds`. The batch is all-or-nothing: any unknown instrument, non-current aggTrade stream or current stream without a retained observation fails the whole call with its exact stable error. It does not synchronize other feeds or imply tradability.

Public records expose source timestamps and source/provenance needed to interpret the series, but omit `ingested_time` and internal IDs except native exchange IDs and public `gap_id`. `market-statistics` returns complete `features` and `coverage` JSON for the requested schema; it never projects arbitrary user-selected JSON keys.

A valid exact query may return `data=[]` with complete coverage when no event/observation occurred in the range; this is not an unsupported capability or server failure. Missing data caused by gaps, provider limits or retention remains distinguishable through partial/unavailable/error semantics.

`source_semantics` is a deterministic descriptor from the shared application facade, not transport-authored prose. It states the exact kind, membership timestamp, requested interval/resolution/duration/schema, sort, interpolation and fallback policy. OI publishes stable source-name precedence rather than internal numeric `source_priority`; latest states `kind=agg_trade,fallback=false`; instrument listing states natural-key ordering.

## MCP tools registered through Phase 11

```text
server_info
server_status
get_latest_prices
get_candles
get_trades
get_funding_history
get_open_interest
get_market_statistics
get_instruments
check_data_freshness
find_data_gaps
request_training_export
request_training_export_profile
get_training_export
```

MCP query inputs match the REST table exactly, using Pydantic models and `Annotated` constraints. Query tools are read-only/idempotent/closed-world. `compare_assets` and `get_market_snapshot` are not registered. Export tools close over the shared export service and never open files or SQL connections directly.

Tools close over `MCPApplicationContext.queries`; they do not open SQL connections, inspect globals or bypass auth/readiness middleware. Tool descriptions state source/retention semantics and never offer trading advice.

## Phase-09 training export contract

Historian exports only `candles`, `funding`, `open_interest` and `market_statistics`. Raw aggTrade is not accepted by the export request; consumers use Binance public archive directly for raw historical trades.

`POST /v1/datasets/exports` accepts one canonical version-1 request:

```json
{
  "version": 1,
  "start": "2024-01-01T00:00:00.000000Z",
  "end": "2025-01-01T00:00:00.000000Z",
  "selections": [
    {
      "data_type": "candles",
      "instrument": {"exchange":"binance","market_type":"spot","symbol":"BTCUSDT"},
      "interval_seconds": 60
    },
    {
      "data_type": "market_statistics",
      "instrument": {"exchange":"binance","market_type":"spot","symbol":"BTCUSDT"},
      "duration_code": "P1D",
      "feature_schema_version": 1
    }
  ],
  "splits": [
    {"name":"train","start":"2024-01-01T00:00:00.000000Z","end":"2024-10-01T00:00:00.000000Z"},
    {"name":"validation","start":"2024-10-01T00:00:00.000000Z","end":"2024-12-01T00:00:00.000000Z"},
    {"name":"test","start":"2024-12-01T00:00:00.000000Z","end":"2025-01-01T00:00:00.000000Z"}
  ]
}
```

Selections are a non-empty discriminated union and exact duplicates are invalid. Funding/OI are valid only for an applicable USD-M instrument. OI resolution, statistics duration and schema must belong to their configured export allowlists. Candle export uses its distinct `export_candle_intervals_seconds` allowlist (default `{60}`), not the query allowlist that also permits derived 300/900. Splits are optional; when present they are the ordered prefix of `train,validation,test`, adjacent and cover the full request range.

The endpoint returns HTTP 202 with export UUID, `pending` status and creation timestamp. Equal requests create independent jobs; Phase 09 has no idempotency key or automatic deduplication.

```text
POST /v1/datasets/exports
GET  /v1/datasets/exports/{export_id}
GET  /v1/datasets/exports/{export_id}/manifest
GET  /v1/datasets/exports/{export_id}/artifacts/{artifact_id}
```

Status returns only sanitized durable state: export UUID, `pending|running|completed|failed|deleted`, attempt count, timestamps, a bounded progress summary, stable failure code, manifest summary when completed and authenticated artifact URLs. It never returns staging paths, SQL, exception text or internal instrument IDs. Manifest and artifact routes return `export_not_completed` until DB status is `completed`; deleted exports return `export_deleted`.

One job reads every selection under one read-only `REPEATABLE READ` snapshot. Candle output is closed-only, funding is settled-only, OI uses exactly the requested native resolution and statistics is final-only. POST performs a preliminary finality check, and the worker repeats it inside the snapshot. An open candle or existing non-final statistics row within the requested range returns `range_not_finalized` before creation or becomes the accepted job's stable failure code if a race occurs; known gaps and missing observations do not fail the job and are recorded in the manifest without synthetic values.

`request_training_export` accepts the same request model as POST and returns the same accepted-job object. `get_training_export(export_id)` returns the same status model as REST, including manifest summary and artifact URLs after completion. MCP never embeds manifest contents larger than the bounded summary and never returns Parquet bytes.

## Phase-11 training profile and lifecycle contract

`POST /v1/datasets/exports/profiles/training-full-v1` and MCP `request_training_export_profile` accept optional UTC `start`, `end` and `evaluation_time`. Omitted values use the configured start and one injected-clock static-cutoff evaluation. Both transports call the same service and return the same accepted-job shape.

The profile expands deterministically to five selections for each configured USD-M perpetual instrument: stored candle 60s, market statistics `PT1M` schema 1, funding, native OI 60s and native OI 300s. The default BTCUSDT/ETHUSDT/SOLUSDT profile therefore persists exactly 15 selections. It never exports raw trades, derived candle 300/900, or derived statistics durations. Export candle capability remains `{60}` even though query capability is `{60,300,900}`.

Profile jobs use request/manifest version 2. The lifecycle block freezes profile name/version, evaluation time, common static end, all per-selection static cutoffs and policy durations in integer seconds. Candle and statistics cutoffs constrain the common end from latest closed/final rows. Sparse funding/OI cutoffs are policy-time cutoffs and do not pull the common end back to their last observation. An explicit `end` above the common static end returns `range_not_finalized`; durable version-1 requests/manifests remain readable.

## Data freshness and gaps

`check_data_freshness`/`GET /v1/data/freshness` returns one item per configured feed for the resolved instrument: `feed_type`, `required_for_ready`, public phase, `source_watermark`, `committed_watermark`, `lag_seconds`, `stale`, `catchup_complete`, and sanitized `reason_codes`. It exposes neither provider ID nor `stream_key`.

`find_data_gaps`/`GET /v1/data/gaps` returns overlapping durable gaps where `gap_start < end AND gap_end > start`, ordered/keyset-paged by `(gap_start,id)`. Records contain `gap_id`, `feed_type`, `gap_start`, `gap_end`, optional native sequence bounds, `status`, and stable `reason`; they omit retry timing/error internals. To avoid duplicating `data`, this operation sets `meta.gaps=[]`; its cursor alone indicates another result page. Synthetic retention/provider/bootstrap gaps are metadata of their corresponding series query, not durable `ingestion_gaps` rows; their `gap_id` is null and statistics EOL uses public `feed_type="market_statistics"`.

## Health endpoints

- All three routes are unauthenticated, versioned and return `Cache-Control: no-store`. They expose aggregate stable codes/counts only: never provider/stream identity, symbols, UUIDs, paths, URLs, SQL/DSN, raw configuration or exception messages.
- `/health/live` returns HTTP 200 and exactly `{"version":1,"status":"alive"}` once the event loop/process can answer.
- `/health/ready` returns HTTP 200 for `status=ready`, otherwise 503. Its exact fields are `version`, `status`, stable `startup_phase`, `checked_at`, `required_streams:{current,total}` and sorted `blockers:[{code,count}]`. It covers DB/schema/MCP/supervisor plus every required stream subscribed, valid-data persisted, hot catch-up complete and fresh.
- `/health/data` always returns HTTP 200 when HTTP is available. Its exact fields are `version`, `status`, `checked_at`, aggregate `streams`, aggregate `workers`, sorted `issues:[{code,count}]`, aggregate `storage` and public-safe `lifecycle`. Lifecycle reports the active runtime profile, named export profile, raw collector state, `static_cutoff_status=pending|current|unavailable`, evaluation/common cutoff, anonymous per-selection cutoff/state entries and archive grace seconds. `pending` means no refresh has completed; `unavailable` clears any prior cutoff snapshot and adds the aggregate `static_cutoff_unavailable` issue instead of advertising stale availability. Internal selection keys are deliberately omitted so the unauthenticated route does not disclose configured symbols. Operational `status` is `healthy|degraded|failed`; `raw_trade_collector=intentionally_disabled` under `training_v1` is policy state, not a worker failure.
- Before first readiness, data health is `degraded/startup_in_progress`, not failed. Full archive bootstrap, optional feed failures, historical gaps, safe retention/EOL blocks and disk pressure are degraded conditions and do not independently revoke readiness.
- A required stream that was current and then fails or becomes stale past its grace period, a required DB/schema/MCP/supervisor failure, or a critical worker fatal makes data health failed and readiness 503. An ordinary failed export request/job affects only that job.
- Exact schemas, blocker allowlist, severity matrix and privacy tests are locked in [`10_OPERATIONS_SOAK_HANDOFF.md`](./10_OPERATIONS_SOAK_HANDOFF.md).

## Primary references

- [MCP Python SDK tool schemas and structured output](https://github.com/modelcontextprotocol/python-sdk/blob/main/docs/servers/tools.md)
- [MCP Python SDK error behavior](https://github.com/modelcontextprotocol/python-sdk/blob/main/docs/servers/handling-errors.md)
