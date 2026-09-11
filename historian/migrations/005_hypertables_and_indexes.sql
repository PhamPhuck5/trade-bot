SELECT create_hypertable('market_trades', by_range('event_time', INTERVAL '1 day'), if_not_exists => true);
SELECT create_hypertable('market_candles', by_range('open_time', INTERVAL '7 days'), if_not_exists => true);
SELECT create_hypertable('funding_rates', by_range('funding_time', INTERVAL '90 days'), if_not_exists => true);
SELECT create_hypertable('open_interest', by_range('sample_time', INTERVAL '7 days'), if_not_exists => true);
SELECT create_hypertable('market_statistics', by_range('start_time', INTERVAL '7 days'), if_not_exists => true);

CREATE INDEX ix_trades_series
ON market_trades (instrument_id,event_time DESC,native_aggregate_id DESC);
CREATE INDEX ix_candles_series
ON market_candles (instrument_id,interval_seconds,open_time DESC)
INCLUDE (is_closed,source_priority);
CREATE INDEX ix_funding_series ON funding_rates (instrument_id,funding_time DESC);
CREATE INDEX ix_oi_series
ON open_interest (instrument_id,resolution_seconds,sample_time DESC)
INCLUDE (source_priority);
CREATE INDEX ix_statistics_series
ON market_statistics (instrument_id,duration_code,start_time DESC,feature_schema_version);
CREATE INDEX ix_statistics_recompute
ON market_statistics (duration_code,is_final,start_time);
CREATE INDEX ix_statistics_eol
ON market_statistics (duration_code,end_time,start_time) WHERE is_final;
