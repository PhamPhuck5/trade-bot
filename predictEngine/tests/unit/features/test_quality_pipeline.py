from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan, log1p

import pytest

from predict_engine.data import (
    AggTradeRecord,
    CoverageState,
    DataGap,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureQualityTier,
    FeatureSetConfig,
    GapProfile,
)
from predict_engine.features.pipeline import FeaturePipeline
from predict_engine.features.point_in_time import PointInTimeView
from predict_engine.features.quality import (
    CORE_FAMILIES,
    classify_gap_profile,
    classify_quality,
)

BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def trade_batch(
    start: datetime,
    count: int,
    *,
    coverage: CoverageState = CoverageState.COMPLETE,
    gaps: tuple[DataGap, ...] = (),
    input_source: InputSource = InputSource.HISTORIAN_SERVICE,
) -> MarketDataBatch:
    rows = []
    for index in range(count):
        event_time = start + timedelta(minutes=index, seconds=1)
        price = Decimal(100 + index)
        rows.append(
            AggTradeRecord(
                event_time=event_time,
                native_aggregate_id=index,
                first_native_trade_id=index,
                last_native_trade_id=index,
                price=price,
                quantity=Decimal("1"),
                quote_quantity=price,
                buyer_is_maker=index % 2 == 0,
                native_source="websocket",
                received_time=event_time,
            )
        )
    return MarketDataBatch(
        input_source=input_source,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=tuple(rows),
        coverage=coverage,
        gaps=gaps,
    )


@pytest.mark.parametrize(
    ("anchor_age", "core_coverage", "has_gap", "gap_profile", "expected"),
    [
        (60.0, 1.0, False, GapProfile.NONE, FeatureQualityTier.FULL),
        (
            60.0,
            1.0,
            True,
            GapProfile.PARTIAL_CORE_WINDOW,
            FeatureQualityTier.DEGRADED,
        ),
        (
            60.0,
            1.0,
            False,
            GapProfile.MISSING_FUNDING,
            FeatureQualityTier.DEGRADED,
        ),
        (
            180.0,
            0.70,
            False,
            GapProfile.PARTIAL_CORE_WINDOW,
            FeatureQualityTier.DEGRADED,
        ),
        (
            180.0,
            0.20,
            False,
            GapProfile.PARTIAL_CORE_WINDOW,
            FeatureQualityTier.MINIMAL,
        ),
        (301.0, 1.0, False, GapProfile.NONE, FeatureQualityTier.UNAVAILABLE),
        (None, 1.0, False, GapProfile.NONE, FeatureQualityTier.UNAVAILABLE),
    ],
)
def test_quality_policy(anchor_age, core_coverage, has_gap, gap_profile, expected):
    tier, reasons = classify_quality(
        anchor_age_seconds=anchor_age,
        core_family_coverage={family: core_coverage for family in CORE_FAMILIES},
        has_core_gap=has_gap,
        gap_profile=gap_profile,
        config=FeatureSetConfig(),
    )
    assert tier is expected
    assert reasons


def test_old_but_usable_anchor_has_partial_core_gap_profile() -> None:
    profile = classify_gap_profile(
        family_coverage={family: 1.0 for family in CORE_FAMILIES},
        has_core_gap=False,
        anchor_age_seconds=180.0,
        config=FeatureSetConfig(),
    )
    assert profile is GapProfile.PARTIAL_CORE_WINDOW


def test_pipeline_marks_missing_optional_families_as_degraded_gap_profile() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = start + timedelta(minutes=61)
    view = PointInTimeView()
    view.ingest(trade_batch(start, 61))

    row = FeaturePipeline().build(view, BTC, as_of)

    assert row.quality_tier is FeatureQualityTier.DEGRADED
    assert row.gap_profile is GapProfile.MULTI_FAMILY_GAP
    assert row.values["log_agg_event_count_1m"] == pytest.approx(log1p(1))
    assert row.missing["log_agg_event_count_1m"] is False
    assert isnan(row.values["funding_rate"])
    assert row.missing["funding_rate"] is True
    assert isnan(row.values["open_interest"])
    assert row.missing["ctx_ETHUSDT_return_5m"] is True


def test_gap_profile_is_deterministic_for_same_point_in_time_input() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = start + timedelta(minutes=61)
    view = PointInTimeView()
    view.ingest(trade_batch(start, 61))
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=DataKind.FUNDING,
            instrument=BTC,
            records=(),
            coverage=CoverageState.MISSING,
            gaps=(
                DataGap(
                    start=start,
                    end=as_of,
                    reason="funding_outage",
                ),
            ),
        )
    )

    first = FeaturePipeline().build(view, BTC, as_of)
    second = FeaturePipeline().build(view, BTC, as_of)

    assert first.gap_profile is second.gap_profile
    assert first.quality_tier is FeatureQualityTier.DEGRADED
    assert first.gap_profile is GapProfile.MULTI_FAMILY_GAP


def test_pipeline_returns_minimal_row_when_core_gap_exists_but_anchor_is_fresh() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = start + timedelta(minutes=2)
    gap = DataGap(start=start, end=start + timedelta(minutes=1), reason="known_gap")
    view = PointInTimeView()
    view.ingest(
        trade_batch(
            start,
            2,
            coverage=CoverageState.PARTIAL,
            gaps=(gap,),
        )
    )

    row = FeaturePipeline().build(view, BTC, as_of)

    assert row.quality_tier is FeatureQualityTier.MINIMAL
    assert row.anchor_time == as_of
    assert isnan(row.values["return_60m"])
    assert row.missing["return_60m"] is True


def test_missing_core_baseline_reduces_family_coverage_and_quality() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = start + timedelta(minutes=61)
    view = PointInTimeView()
    view.ingest(trade_batch(start + timedelta(minutes=1), 60))

    row = FeaturePipeline().build(view, BTC, as_of)

    assert row.missing["return_60m"] is True
    assert row.family_coverage[FeatureFamily.RETURN] == 0.0
    assert row.quality_tier is FeatureQualityTier.MINIMAL


def test_gap_from_unused_input_source_does_not_mark_core_features_gapped() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = start + timedelta(minutes=61)
    view = PointInTimeView()
    view.ingest(
        trade_batch(
            start,
            61,
            input_source=InputSource.ARCHIVE_FILE,
        )
    )
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=DataKind.AGG_TRADE,
            instrument=BTC,
            records=(),
            coverage=CoverageState.MISSING,
            gaps=(
                DataGap(
                    start=as_of - timedelta(minutes=1),
                    end=as_of,
                    reason="historian_ws_gap",
                ),
            ),
            source_cutoff=as_of,
        )
    )

    row = FeaturePipeline().build(view, BTC, as_of)

    assert "core_gap_present" not in row.quality_reasons
    assert row.feature_coverage["range_1m"] == 1.0


def test_explicit_gap_for_absent_minute_remains_core_gap_evidence() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = start + timedelta(minutes=61)
    gap = DataGap(
        start=start + timedelta(minutes=20),
        end=start + timedelta(minutes=21),
        reason="missing_trade_minute",
    )
    complete = trade_batch(start, 61)
    records = tuple(
        record
        for record in complete.records
        if record.event_time != start + timedelta(minutes=20, seconds=1)
    )
    view = PointInTimeView()
    view.ingest(
        complete.model_copy(
            update={
                "records": records,
                "coverage": CoverageState.PARTIAL,
                "gaps": (gap,),
            }
        )
    )
    config = FeatureSetConfig(
        return_windows_minutes=(1,),
        volatility_windows_minutes=(60,),
        imbalance_windows_minutes=(1,),
        oi_change_windows_minutes=(5,),
        context_return_windows_minutes=(5,),
    )

    row = FeaturePipeline(config).build(view, BTC, as_of)

    assert row.feature_coverage["vol_60m"] == pytest.approx(59 / 60)
    assert "core_gap_present" in row.quality_reasons
