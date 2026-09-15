from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest

from historian.domain.statistics import DurationCode
from historian.runtime.models import StreamPhase, StreamProgress, StreamRequirement
from historian.runtime.providers import load_provider_configuration
from historian.runtime.readiness import ReadinessRegistry
from historian.runtime.trade_runtime import Phase6TradeRuntime

from .test_startup_lifecycle import settings
from .test_trade_pipeline import archive_db  # noqa: F401


@pytest.mark.database
async def test_durable_health_redacts_payloads_and_reports_eol_lag(archive_db) -> None:  # noqa: F811
    pool, instrument = archive_db
    registry = ReadinessRegistry(recovery_stable_seconds=0)
    instant = datetime.now(UTC)
    await registry.register_stream(StreamRequirement("hot", "binance", True, 30, 0))
    await registry.update_stream(
        "hot",
        StreamProgress(StreamPhase.CURRENT, True, True, True, instant, instant, instant, None),
    )
    configuration = load_provider_configuration(
        Path(__file__).parents[2] / "providers.example.json"
    )
    configuration = replace(configuration, providers=())
    resolved = settings("postgresql://unused").model_copy(
        update={
            "statistics_retention_days": {
                duration: 1 if duration is DurationCode.PT1M else None for duration in DurationCode
            }
        }
    )
    runtime = Phase6TradeRuntime(pool, configuration, resolved, registry)
    async with pool.acquire() as connection:
        await connection.execute(
            "INSERT INTO market_statistics(instrument_id,duration_code,start_time,end_time,"
            "feature_schema_version,source_cutoff,features,coverage) "
            "VALUES($1,'PT1M','2020-01-01','2020-01-01 00:01:00',1,'2020-01-01','{}','{}')",
            instrument,
        )
        await connection.execute(
            "INSERT INTO ingestion_gaps(stream_key,instrument_id,feed_type,gap_start,gap_end,"
            "status,reason,last_error) VALUES('cold',$1,'agg_trade','2020-01-01','2020-01-02',"
            "'failed','archive_missing','https://upstream/?token=secret')",
            instrument,
        )
    await runtime.refresh_health()
    assert registry.snapshot().ready
    assert registry.data_health().status == "degraded"
    details = registry.data_details()
    assert "statistics_eol_lag" in str(details)
    assert "secret" not in str(details)
    assert details["gaps"] == [{"reason_code": "archive_missing", "count": 1}]
