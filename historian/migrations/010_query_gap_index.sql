CREATE INDEX ix_ingestion_gaps_query
ON ingestion_gaps (instrument_id,gap_start,id)
INCLUDE (gap_end,feed_type,status);
