CREATE TABLE collector_checkpoints (
    stream_key TEXT PRIMARY KEY,
    instrument_id BIGINT REFERENCES instruments(id) ON DELETE RESTRICT,
    feed_type TEXT NOT NULL,
    last_event_time TIMESTAMPTZ,
    last_native_sequence BIGINT,
    checkpoint JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(checkpoint)='object'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE ingestion_gaps (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_key TEXT NOT NULL,
    instrument_id BIGINT REFERENCES instruments(id) ON DELETE RESTRICT,
    feed_type TEXT NOT NULL,
    gap_start TIMESTAMPTZ NOT NULL,
    gap_end TIMESTAMPTZ NOT NULL,
    first_sequence BIGINT,
    last_sequence BIGINT,
    status TEXT NOT NULL CHECK (status IN ('detected','queued','repairing','resolved','failed')),
    reason TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    resolved_at TIMESTAMPTZ,
    CHECK (gap_start < gap_end),
    UNIQUE (stream_key,gap_start,gap_end)
);
CREATE INDEX ix_ingestion_gaps_due ON ingestion_gaps (status,next_attempt_at);
CREATE INDEX ix_ingestion_gaps_range
ON ingestion_gaps (instrument_id,feed_type,gap_start,gap_end);

CREATE TABLE archive_imports (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    instrument_id BIGINT NOT NULL REFERENCES instruments(id) ON DELETE RESTRICT,
    data_type TEXT NOT NULL,
    resolution TEXT NOT NULL DEFAULT '',
    period_kind TEXT NOT NULL CHECK (period_kind IN ('daily','monthly')),
    period_start TIMESTAMPTZ NOT NULL,
    period_end TIMESTAMPTZ NOT NULL,
    source_url TEXT NOT NULL,
    content_length BIGINT CHECK (content_length IS NULL OR content_length >= 0),
    expected_sha256 CHAR(64),
    actual_sha256 CHAR(64),
    status TEXT NOT NULL CHECK (
        status IN ('pending','downloading','verified','processing','completed','failed','stale')
    ),
    row_count BIGINT CHECK (row_count IS NULL OR row_count >= 0),
    min_event_time TIMESTAMPTZ,
    max_event_time TIMESTAMPTZ,
    first_native_sequence BIGINT,
    last_native_sequence BIGINT,
    processed_through TIMESTAMPTZ,
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    completed_at TIMESTAMPTZ,
    CHECK (period_start < period_end),
    CHECK (expected_sha256 IS NULL OR expected_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (actual_sha256 IS NULL OR actual_sha256 ~ '^[0-9a-f]{64}$'),
    UNIQUE (instrument_id,data_type,resolution,period_start,period_end)
);
CREATE INDEX ix_archive_imports_due ON archive_imports (status,next_attempt_at);
CREATE INDEX ix_archive_imports_coverage
ON archive_imports (instrument_id,data_type,period_start,period_end,status);

CREATE TABLE statistics_retention_state (
    instrument_id BIGINT NOT NULL REFERENCES instruments(id) ON DELETE RESTRICT,
    duration_code TEXT NOT NULL CHECK (duration_code IN ('PT1M','PT1H','P1D','P1W','P1M','P1Y')),
    feature_schema_version INTEGER NOT NULL CHECK (feature_schema_version > 0),
    eol_through TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (instrument_id,duration_code,feature_schema_version)
);

CREATE TABLE dataset_exports (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    status TEXT NOT NULL CHECK (status IN ('pending','running','completed','failed','deleted')),
    request JSONB NOT NULL CHECK (jsonb_typeof(request)='object'),
    progress JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(progress)='object'),
    manifest JSONB CHECK (manifest IS NULL OR jsonb_typeof(manifest)='object'),
    snapshot_started_at TIMESTAMPTZ,
    source_cutoff TIMESTAMPTZ,
    claimed_at TIMESTAMPTZ,
    heartbeat_at TIMESTAMPTZ,
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    completed_at TIMESTAMPTZ,
    deleted_at TIMESTAMPTZ
);
CREATE INDEX ix_dataset_exports_claim
ON dataset_exports (status,next_attempt_at,created_at);

CREATE TABLE dataset_artifacts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    export_id UUID NOT NULL REFERENCES dataset_exports(id) ON DELETE RESTRICT,
    data_type TEXT NOT NULL,
    relative_path TEXT NOT NULL CHECK (
        relative_path <> '' AND relative_path !~ '(^|/)\.\.(/|$)'
    ),
    partition_values JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(partition_values)='object'),
    byte_size BIGINT NOT NULL CHECK (byte_size >= 0),
    row_count BIGINT NOT NULL CHECK (row_count >= 0),
    min_event_time TIMESTAMPTZ,
    max_event_time TIMESTAMPTZ,
    sha256 CHAR(64) NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    deleted_at TIMESTAMPTZ,
    UNIQUE (export_id,relative_path),
    CHECK (min_event_time IS NULL OR max_event_time IS NULL OR min_event_time <= max_event_time)
);
CREATE INDEX ix_dataset_artifacts_export
ON dataset_artifacts (export_id,id) WHERE deleted_at IS NULL;
