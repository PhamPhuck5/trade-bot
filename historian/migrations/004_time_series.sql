CREATE TABLE market_trades (
    instrument_id BIGINT NOT NULL REFERENCES instruments(id) ON DELETE RESTRICT,
    event_time TIMESTAMPTZ NOT NULL,
    native_aggregate_id BIGINT NOT NULL,
    first_native_trade_id BIGINT,
    last_native_trade_id BIGINT,
    price NUMERIC(38,18) NOT NULL CHECK (price > 0),
    quantity NUMERIC(38,18) NOT NULL CHECK (quantity > 0),
    quote_quantity NUMERIC(38,18) NOT NULL CHECK (quote_quantity >= 0),
    buyer_is_maker BOOLEAN NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('websocket','rest_repair')),
    received_time TIMESTAMPTZ NOT NULL,
    ingested_time TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (instrument_id,event_time,native_aggregate_id),
    CHECK (
        first_native_trade_id IS NULL
        OR last_native_trade_id IS NULL
        OR first_native_trade_id <= last_native_trade_id
    )
);

CREATE TABLE market_candles (
    instrument_id BIGINT NOT NULL REFERENCES instruments(id) ON DELETE RESTRICT,
    interval_seconds INTEGER NOT NULL CHECK (interval_seconds > 0),
    open_time TIMESTAMPTZ NOT NULL,
    close_time TIMESTAMPTZ NOT NULL,
    open NUMERIC(38,18) NOT NULL CHECK (open > 0),
    high NUMERIC(38,18) NOT NULL CHECK (high > 0),
    low NUMERIC(38,18) NOT NULL CHECK (low > 0),
    close NUMERIC(38,18) NOT NULL CHECK (close > 0),
    base_volume NUMERIC(38,18) NOT NULL CHECK (base_volume >= 0),
    quote_volume NUMERIC(38,18) CHECK (quote_volume IS NULL OR quote_volume >= 0),
    trade_count BIGINT CHECK (trade_count IS NULL OR trade_count >= 0),
    taker_buy_base_volume NUMERIC(38,18) CHECK (
        taker_buy_base_volume IS NULL OR taker_buy_base_volume >= 0
    ),
    taker_buy_quote_volume NUMERIC(38,18) CHECK (
        taker_buy_quote_volume IS NULL OR taker_buy_quote_volume >= 0
    ),
    is_closed BOOLEAN NOT NULL,
    source TEXT NOT NULL CHECK (
        source IN ('derived_trade','exchange_ws','exchange_rest','exchange_archive')
    ),
    source_priority SMALLINT NOT NULL CHECK (source_priority IN (5,10,20)),
    received_time TIMESTAMPTZ NOT NULL,
    ingested_time TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (instrument_id,interval_seconds,open_time),
    CHECK (open_time < close_time),
    CHECK (high >= GREATEST(open,close,low)),
    CHECK (low <= LEAST(open,close,high))
);

CREATE TABLE funding_rates (
    instrument_id BIGINT NOT NULL REFERENCES instruments(id) ON DELETE RESTRICT,
    funding_time TIMESTAMPTZ NOT NULL,
    funding_rate NUMERIC(30,18) NOT NULL,
    mark_price NUMERIC(38,18) CHECK (mark_price IS NULL OR mark_price > 0),
    index_price NUMERIC(38,18) CHECK (index_price IS NULL OR index_price > 0),
    funding_interval_minutes INTEGER CHECK (
        funding_interval_minutes IS NULL OR funding_interval_minutes > 0
    ),
    source TEXT NOT NULL,
    received_time TIMESTAMPTZ NOT NULL,
    ingested_time TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (instrument_id,funding_time)
);

CREATE TABLE open_interest (
    instrument_id BIGINT NOT NULL REFERENCES instruments(id) ON DELETE RESTRICT,
    resolution_seconds INTEGER NOT NULL CHECK (resolution_seconds > 0),
    sample_time TIMESTAMPTZ NOT NULL,
    open_interest NUMERIC(38,18) NOT NULL CHECK (open_interest >= 0),
    open_interest_value NUMERIC(38,18) CHECK (
        open_interest_value IS NULL OR open_interest_value >= 0
    ),
    source TEXT NOT NULL CHECK (source IN ('current_poll','historical_rest')),
    source_priority SMALLINT NOT NULL CHECK (source_priority IN (10,20)),
    received_time TIMESTAMPTZ NOT NULL,
    ingested_time TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (instrument_id,resolution_seconds,sample_time)
);

CREATE TABLE market_statistics (
    instrument_id BIGINT NOT NULL REFERENCES instruments(id) ON DELETE RESTRICT,
    duration_code TEXT NOT NULL CHECK (
        duration_code IN ('PT1M','PT1H','P1D','P1W','P1M','P1Y')
    ),
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ NOT NULL,
    feature_schema_version INTEGER NOT NULL CHECK (feature_schema_version > 0),
    source_cutoff TIMESTAMPTZ NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    is_final BOOLEAN NOT NULL DEFAULT false,
    features JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(features)='object'),
    coverage JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(coverage)='object'),
    PRIMARY KEY (instrument_id,duration_code,start_time,feature_schema_version),
    CHECK (start_time < end_time),
    CHECK (source_cutoff <= computed_at)
);
