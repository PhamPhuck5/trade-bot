CREATE TABLE raw_trade_retention_state (
    instrument_id BIGINT PRIMARY KEY REFERENCES instruments(id) ON DELETE RESTRICT,
    retained_from TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE OR REPLACE PROCEDURE historian_drop_trade_range(
    p_start TIMESTAMPTZ,
    p_end TIMESTAMPTZ
)
LANGUAGE plpgsql
AS $$
DECLARE
    blockers JSONB;
    retained_instrument_ids BIGINT[];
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
    SELECT coalesce(array_agg(DISTINCT trades.instrument_id), ARRAY[]::BIGINT[])
    INTO retained_instrument_ids
    FROM market_trades AS trades
    WHERE trades.event_time >= p_start
      AND trades.event_time < p_end;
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
    UPDATE raw_trade_retention_state
    SET retained_from = p_end,
        updated_at = clock_timestamp()
    WHERE instrument_id = ANY(retained_instrument_ids)
      AND retained_from < p_end;
END;
$$;
