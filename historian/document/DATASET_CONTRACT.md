# Training Dataset Contract

## Scope

Phase 09 explicit requests and the Phase 11 named profile export only DB-backed training data:

- `market_statistics`
- `candles`
- `funding`
- `open_interest`

Raw aggTrade is outside the Historian export contract. A consumer that needs raw historical aggTrade downloads the official Binance public archive directly. Phase-06 archive ingestion may still read aggTrade archives to build `market_statistics`; it does not create a raw-trade training artifact.

One export job contains any non-empty subset of the four supported data types, across one or more exact public instrument keys `(exchange,market_type,symbol)`. Every selection in the job uses the same UTC half-open `[start,end)` and the same PostgreSQL snapshot.

## Request contract

The explicit canonical request document has `version=1`, a UTC-aware strict range, a non-empty deduplicated `selections` array and zero to three logical chronological splits. Phase 11 profile expansion emits `version=2` with the same exact selections plus a required lifecycle block; version 1 remains durable and readable.

Selection shapes are closed-world:

- Candle export: instrument plus exact configured `interval_seconds`; export supports only stored `60`. Query-only 300/900 candles are derived from 1m and are never exported.
- Funding: USD-M perpetual instrument; there is no interval parameter or inferred schedule.
- Open interest: USD-M perpetual instrument plus exact configured native `resolution_seconds`; MVP supports `60|300` and never substitutes one for another.
- Market statistics: instrument plus exact configured `duration_code` and `feature_schema_version`; MVP supports `PT1M|PT1H|P1D|P1W|P1M|P1Y`, schema `1`, subject to configured query/export allowlists.

If splits are supplied, their names are the ordered prefix of `train,validation,test`, their half-open ranges are adjacent, and together they exactly cover the export range. Splits are manifest metadata only; they never duplicate or relocate Parquet rows.

The service validates instruments, capabilities, obvious current finality and statistics retention before inserting a job. It repeats statistics-retention and finality validation inside the worker snapshot because a pending job does not reserve retained data or block statistics EOL, and source rows may change between acceptance and claim.

## Snapshot and row eligibility

All selections are read within one read-only PostgreSQL `REPEATABLE READ` transaction. `snapshot_started_at` is the transaction timestamp. `source_cutoff` is the request's exclusive `end`, and `end` must not be later than `snapshot_started_at`.

Training output never contains provisional data:

- Candles require `is_closed=true`; an open candle whose `open_time` belongs to the request range rejects the job with `range_not_finalized`.
- Funding rows are endpoint-confirmed settlements; estimates are impossible by table contract.
- Open-interest rows are real observations at the exact requested native resolution; no interpolation or resolution fallback occurs.
- Market-statistics rows require `is_final=true`; an existing non-final row in the requested series/range rejects the job with `range_not_finalized`.

Missing observations and known ingestion gaps are normal for training and do not fail the export. The manifest records every known unresolved/failed overlapping durable gap, zero-row selection and the stored statistics coverage JSON. Absence is never filled, interpolated or converted to a synthetic data row.

Statistics requests overlapping `statistics_retained_from` fail with `range_not_retained`; the export never clips the range, rebuilds EOL rows or publishes a shorter dataset.

## Layout and Parquet schemas

Every partition path contains the complete public instrument identity so Spot/USD-M or future exchanges cannot collide:

```text
exports/{id}/manifest.json
exports/{id}/market_statistics/exchange=.../market_type=.../symbol=.../duration=.../year=.../month=.../part-*.parquet
exports/{id}/candles/exchange=.../market_type=.../symbol=.../interval=60/year=.../month=.../part-*.parquet
exports/{id}/funding/exchange=.../market_type=.../symbol=.../year=.../month=.../part-*.parquet
exports/{id}/open_interest/exchange=.../market_type=.../symbol=.../resolution=.../year=.../month=.../part-*.parquet
```

Partition year/month derives from the row membership timestamp in UTC: candle `open_time`, funding `funding_time`, OI `sample_time`, statistics `start_time`. Rows are chronological and deterministic within each artifact. Empty partitions do not create zero-row Parquet files.

Parquet timestamps use UTC microseconds. Price/quantity/notional use `decimal128(38,18)`; funding/rate uses `decimal128(30,18)`; counts and native IDs use `int64`. Public instrument identity is repeated in each Parquet row so a file remains self-describing outside its partition directory. `market_statistics.features` and `coverage` are canonical UTF-8 JSON strings, preserving the flexible JSON schema without unstable Arrow nested types. Decimal values are strings in JSON/API/manifest, but remain Arrow decimals in Parquet.

Each data type has an independent schema name/version. There is no `trades` or `trade_rollups` dataset.

## Manifest

`manifest.json` and `dataset_exports.manifest` contain the same canonical JSON object. Explicit Phase-09 jobs use version 1; Phase-11 profile jobs use version 2 and copy the request lifecycle block byte-canonically. The manifest records:

- Export ID, request, snapshot timestamp and exclusive source cutoff.
- PostgreSQL, TimescaleDB, Historian and Parquet schema versions.
- Instrument metadata snapshot required to interpret each selection, including precision/filter/contract fields.
- Exact units, membership timestamp, source, resolution/duration/schema and no-fallback semantics.
- Logical chronological train/validation/test splits.
- Per-selection row count, min/max membership time, zero-row state, known gaps and coverage summary.
- Artifact UUID, relative path, partition values, byte size, row count, min/max membership time and lowercase SHA-256.
- For version 2: `training_full_v1` profile/version, frozen evaluation/common static cutoff, all 15 per-selection cutoffs under the default three instruments, and static/archive policy durations in integer seconds.

The manifest is not a `dataset_artifacts` row and does not contain a self-checksum. Artifact UUIDs are generated before the manifest is written. `source_cutoff` is one job-wide exclusive bound because all output is DB-backed and shares one snapshot.

## Job and publication lifecycle

Keep both `dataset_exports` and `dataset_artifacts`. The lifecycle is:

```text
pending -> running -> completed
                    -> failed
completed|failed -> deleted
```

Claims use `FOR UPDATE SKIP LOCKED`; filesystem and Parquet work occur outside claim/status transactions. Only one export job runs at a time in the unified MVP process. Heartbeats and sanitized progress use short connections separate from the long read-only snapshot connection.

Write under an export-local staging directory on the same filesystem as the final directory. Close, fsync, read back Parquet metadata, verify schema/count/range and hash every artifact. Write and fsync canonical `manifest.json`, then atomically rename the whole staging directory to the final export directory. A single DB transaction inserts every artifact row, stores the identical manifest and marks the export `completed`. Only DB status `completed` is the publication point.

A crash before final-directory rename invalidates the old MVCC snapshot: recovery deletes the abandoned staging directory and regenerates the whole job under a new snapshot. A crash after a fully verified final-directory rename but before DB completion may recover by revalidating its manifest/artifacts and publishing their metadata. The worker never mixes artifacts produced from different DB snapshots.

Completed artifacts do not auto-delete. Explicit admin cleanup first marks the export/artifacts deleted so API access stops, then removes the generated directory; leftover deleted directories are retryable cleanup work. Failed and abandoned staging directories older than 24 hours are cleaned only after resolving and proving their path is beneath the configured export root. Audit rows remain.

## Access contract

REST provides explicit create, named-profile create at `/v1/datasets/exports/profiles/training-full-v1`, status, manifest and artifact download endpoints. MCP provides `request_training_export`, `request_training_export_profile` and `get_training_export`; it returns job state, manifest summary and authenticated artifact URLs, never Parquet bytes.

The default `training_full_v1` profile covers BTCUSDT target plus ETHUSDT/SOLUSDT context on USD-M perpetual from `2020-01-01T00:00:00Z`. For each instrument it selects candle 60s, statistics `PT1M` schema 1, funding, OI 60s and OI 300s: exactly 15 selections under one repeatable-read job and one static snapshot. Raw aggTrade and derived 5m/15m candles are excluded.

Clients supply export/artifact UUIDs only, never a filesystem path. Artifact lookup binds both IDs, requires completed/non-deleted rows, resolves the stored relative path beneath the configured root, rejects symlinks/non-regular files and streams with recorded length/checksum metadata. Failure never exposes a partial file.

Completed output is retained until explicit operator cleanup. Historian never calls predictEngine and predictEngine receipt does not implicitly delete an export. After Phase 3.5 records and verifies receipt/checksum, an operator may call the explicit delete flow; database audit metadata remains.
