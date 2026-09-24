from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan, log1p

import pytest

from predict_engine.features.contracts import FeatureSourceQuality
from predict_engine.features.minute_bars import MinuteBar
from predict_engine.features.trade_activity import build_trade_activity_fragment


def bar(start: datetime, *, underlying: int | None = 6) -> MinuteBar:
    return MinuteBar(
        start=start,
        end=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("102"),
        low=Decimal("99"),
        close=Decimal("101"),
        vwap=Decimal("100.5"),
        base_volume=Decimal("4"),
        quote_volume=Decimal("402"),
        taker_buy_base_volume=Decimal("3"),
        taker_sell_base_volume=Decimal("1"),
        aggregate_event_count=4,
        underlying_trade_count=underlying,
        first_sequence=100,
        last_sequence=103,
        min_quantity=Decimal("0.25"),
        max_quantity=Decimal("2.25"),
        mean_quantity=Decimal("1"),
        min_notional=Decimal("25"),
        max_notional=Decimal("225"),
        mean_notional=Decimal("100.5"),
        coverage_ratio=1.0,
        source_quality=FeatureSourceQuality.VERIFIED,
        source="market_statistics",
    )


def test_builds_market_v1_trade_activity_from_historian_statistics() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)

    fragment = build_trade_activity_fragment((bar(start),), start + timedelta(minutes=1))

    assert fragment.values["log_agg_event_count_1m"] == pytest.approx(log1p(4))
    assert fragment.values["log_underlying_trade_count_1m"] == pytest.approx(log1p(6))
    assert fragment.values["underlying_per_agg_event_1m"] == pytest.approx(1.5)
    assert fragment.values["quantity_range_ratio_1m"] == pytest.approx(2.0)
    assert fragment.values["notional_range_ratio_1m"] == pytest.approx(200 / 100.5)
    assert set(fragment.values).isdisjoint({"first_sequence", "last_sequence"})
    assert all(
        quality is FeatureSourceQuality.VERIFIED
        for quality in fragment.source_quality.values()
    )


def test_unknown_underlying_count_is_missing_not_zero() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)

    fragment = build_trade_activity_fragment(
        (bar(start, underlying=None),), start + timedelta(minutes=1)
    )

    for name in ("log_underlying_trade_count_1m", "underlying_per_agg_event_1m"):
        assert isnan(fragment.values[name])
        assert fragment.missing[name] is True
        assert fragment.coverage[name] == 0.0
        assert fragment.source_quality[name] is FeatureSourceQuality.MISSING


def test_candle_fallback_does_not_fabricate_trade_statistics() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    candle = bar(start).model_copy(
        update={
            "aggregate_event_count": None,
            "underlying_trade_count": None,
            "min_quantity": None,
            "max_quantity": None,
            "mean_quantity": None,
            "min_notional": None,
            "max_notional": None,
            "mean_notional": None,
            "source_quality": FeatureSourceQuality.OBSERVED,
            "source": "candle",
        }
    )

    fragment = build_trade_activity_fragment((candle,), start + timedelta(minutes=1))

    assert all(fragment.missing.values())
    assert all(value == 0.0 for value in fragment.coverage.values())
