ALTER TABLE ingestion_gaps
DROP CONSTRAINT ingestion_gaps_stream_range_reason_key;

ALTER TABLE ingestion_gaps
ADD CONSTRAINT ingestion_gaps_stream_range_reason_sequence_key
UNIQUE NULLS NOT DISTINCT (
    stream_key,
    gap_start,
    gap_end,
    reason,
    first_sequence,
    last_sequence
);
