from datetime import UTC, datetime, timedelta
from math import isnan, log1p
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from predict_engine.data import CoverageState, MarketType
from predict_engine.data.sources import (
    ArchiveFileSource,
    ArchiveSpec,
    HistorianServiceSource,
)
from predict_engine.features.contracts import FeatureSourceQuality
from predict_engine.features.pipeline import FeaturePipeline
from predict_engine.features.point_in_time import PointInTimeView


def test_equivalent_archive_and_historian_statistics_create_same_feature_vector(
    tmp_path: Path,
) -> None:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    archive_path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    rows: list[str] = []
    service_rows: list[dict[str, object]] = []
    for index in range(61):
        event_time = start + timedelta(minutes=index, seconds=1)
        micros = int(event_time.timestamp() * 1_000_000)
        price = str(100 + index)
        maker = index % 2 == 0
        rows.append(
            f"{index},{price},1,{index},{index},{micros},"
            f"{str(maker).lower()},true"
        )
        buy = "0" if maker else "1"
        sell = "1" if maker else "0"
        service_rows.append(
            {
                "duration_code": "PT1M",
                "start_time": event_time.replace(second=0).isoformat(),
                "end_time": (
                    event_time.replace(second=0) + timedelta(minutes=1)
                ).isoformat(),
                "feature_schema_version": 1,
                "source_cutoff": event_time.isoformat(),
                "computed_at": (event_time + timedelta(seconds=1)).isoformat(),
                "is_final": True,
                "features": {
                    "trades": {
                        "open": price,
                        "high": price,
                        "low": price,
                        "close": price,
                        "vwap": price,
                        "base_volume": "1",
                        "quote_volume": price,
                        "taker_buy_base_volume": buy,
                        "taker_sell_base_volume": sell,
                        "aggregate_event_count": 1,
                        "underlying_trade_count": 1,
                        "first_sequence": index,
                        "last_sequence": index,
                        "min_quantity": "1",
                        "max_quantity": "1",
                        "mean_quantity": "1",
                        "min_notional": price,
                        "max_notional": price,
                        "mean_notional": price,
                    }
                },
                "coverage": {
                    "trades": {
                        "state": "verified",
                        "terminal": True,
                        "complete": True,
                        "source": "binance_archive",
                        "known_gap_ids": [],
                    }
                },
            }
        )
    with ZipFile(archive_path, "w", ZIP_DEFLATED) as archive:
        archive.writestr(
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "\n".join(rows) + "\n",
        )

    archive_batches = ArchiveFileSource().iter_batches(
        ArchiveSpec(
            path=archive_path,
            exchange="binance",
            market_type=MarketType.SPOT,
            symbol="BTCUSDT",
            period_start=start,
            period_end=start + timedelta(days=1),
            coverage=CoverageState.COMPLETE,
        )
    )
    historian_batches = HistorianServiceSource().iter_batches(
        {
            "data_type": "market_statistics",
            "instrument": {
                "exchange": "binance",
                "market_type": "spot",
                "symbol": "BTCUSDT",
            },
            "rows": service_rows,
            "coverage": "complete",
            "gaps": [],
            "source_cutoff": (
                start + timedelta(minutes=60, seconds=1)
            ).isoformat(),
            "next_cursor": None,
        }
    )
    archive_view = PointInTimeView()
    historian_view = PointInTimeView()
    for batch in archive_batches:
        archive_view.ingest(batch)
        instrument = batch.instrument
    for batch in historian_batches:
        historian_view.ingest(batch)

    as_of = start + timedelta(minutes=61)
    archive_row = FeaturePipeline().build(archive_view, instrument, as_of)
    historian_row = FeaturePipeline().build(historian_view, instrument, as_of)

    assert archive_row.columns == historian_row.columns
    assert archive_row.missing == historian_row.missing
    assert archive_row.feature_coverage == historian_row.feature_coverage
    assert archive_row.values["log_agg_event_count_1m"] == pytest.approx(log1p(1))
    assert (
        archive_row.feature_source_quality["log_agg_event_count_1m"]
        is FeatureSourceQuality.OBSERVED
    )
    assert (
        historian_row.feature_source_quality["log_agg_event_count_1m"]
        is FeatureSourceQuality.VERIFIED
    )
    for name in archive_row.columns:
        left = archive_row.values[name]
        right = historian_row.values[name]
        if isnan(left):
            assert isnan(right)
        else:
            assert left == pytest.approx(right)
