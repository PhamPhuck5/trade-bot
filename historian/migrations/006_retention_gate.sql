CREATE FUNCTION historian_trade_retention_blockers(
    p_start TIMESTAMPTZ,
    p_end TIMESTAMPTZ
)
RETURNS TABLE (instrument_id BIGINT, blocker_code TEXT, details JSONB)
LANGUAGE plpgsql
STABLE
AS $$
BEGIN
    IF p_start >= p_end THEN
        RAISE EXCEPTION 'retention range must satisfy start < end';
    END IF;

    RETURN QUERY
    WITH raw_instruments AS (
        SELECT DISTINCT trades.instrument_id
        FROM market_trades AS trades
        WHERE trades.event_time >= p_start AND trades.event_time < p_end
    )
    SELECT raw.instrument_id,
           'unresolved_gap'::TEXT,
           jsonb_build_object('count', count(gap.id))
    FROM raw_instruments AS raw
    JOIN ingestion_gaps AS gap
      ON gap.instrument_id = raw.instrument_id
     AND gap.gap_start < p_end
     AND gap.gap_end > p_start
     AND gap.status <> 'resolved'
    GROUP BY raw.instrument_id

    UNION ALL

    SELECT raw.instrument_id,
           'archive_not_complete'::TEXT,
           jsonb_build_object('start', p_start, 'end', p_end)
    FROM raw_instruments AS raw
    WHERE NOT EXISTS (
        SELECT 1
        FROM archive_imports AS archive
        WHERE archive.instrument_id = raw.instrument_id
          AND archive.data_type = 'aggTrades'
          AND archive.status = 'completed'
          AND archive.period_start < p_end
          AND archive.period_end > p_start
        GROUP BY archive.instrument_id
        HAVING range_agg(
            tstzrange(archive.period_start, archive.period_end, '[)')
        ) @> tstzrange(p_start, p_end, '[)')
    )

    UNION ALL

    SELECT raw.instrument_id,
           'statistics_not_final'::TEXT,
           jsonb_build_object('missing_minutes', count(minutes.bucket_start))
    FROM raw_instruments AS raw
    CROSS JOIN LATERAL generate_series(
        date_trunc('minute', p_start),
        p_end - INTERVAL '1 minute',
        INTERVAL '1 minute'
    ) AS minutes(bucket_start)
    LEFT JOIN market_statistics AS statistics
      ON statistics.instrument_id = raw.instrument_id
     AND statistics.duration_code = 'PT1M'
     AND statistics.start_time = minutes.bucket_start
     AND statistics.end_time = minutes.bucket_start + INTERVAL '1 minute'
     AND statistics.is_final
     AND statistics.coverage->'trades'->>'complete' = 'true'
     AND statistics.coverage->'trades'->>'state' IN ('verified','final')
    WHERE statistics.instrument_id IS NULL
    GROUP BY raw.instrument_id;
END;
$$;

CREATE PROCEDURE historian_drop_trade_range(
    p_start TIMESTAMPTZ,
    p_end TIMESTAMPTZ
)
LANGUAGE plpgsql
AS $$
DECLARE
    blockers JSONB;
BEGIN
    IF p_start >= p_end THEN
        RAISE EXCEPTION 'retention range must satisfy start < end';
    END IF;
    IF (p_start AT TIME ZONE 'UTC')::TIME <> TIME '00:00:00'
       OR (p_end AT TIME ZONE 'UTC')::TIME <> TIME '00:00:00'
       OR p_end - p_start <> INTERVAL '1 day' THEN
        RAISE EXCEPTION 'retention boundaries must describe one UTC day';
    END IF;

    PERFORM pg_advisory_xact_lock(hashtextextended('historian:trade-retention',0));
    SELECT jsonb_agg(to_jsonb(blocker_row)) INTO blockers
    FROM historian_trade_retention_blockers(p_start, p_end) AS blocker_row;
    IF blockers IS NOT NULL THEN
        RAISE EXCEPTION 'trade retention blocked: %', blockers;
    END IF;

    PERFORM drop_chunks(
        'market_trades',
        older_than => p_end,
        newer_than => p_start
    );
END;
$$;
