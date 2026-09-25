from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan, log, log1p

import pytest

from predict_engine.features.contracts import FeatureFamily, FeatureSetConfig
from predict_engine.features.core import build_core_fragments
from predict_engine.features.minute_bars import MinuteBar


def bar(
    start: datetime,
    close: str,
    *,
    high: str = "103",
    low: str = "100",
    quote_volume: str = "306",
    vwap: str = "101.5",
    buy: str | None = "2",
    sell: str | None = "1",
) -> MinuteBar:
    return MinuteBar(
        start=start,
        end=start + timedelta(minutes=1),
        open=Decimal(close),
        high=Decimal(high),
        low=Decimal(low),
        close=Decimal(close),
        vwap=Decimal(vwap),
        base_volume=Decimal("3"),
        quote_volume=Decimal(quote_volume),
        taker_buy_base_volume=None if buy is None else Decimal(buy),
        taker_sell_base_volume=None if sell is None else Decimal(sell),
        coverage_ratio=1.0,
        source="agg_trade",
    )


def by_family(bars: tuple[MinuteBar, ...], as_of: datetime):
    return {
        fragment.family: fragment
        for fragment in build_core_fragments(bars, as_of, FeatureSetConfig())
    }


def test_core_formulas_use_only_closed_minute_bars() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    bars = (
        bar(start, "100"),
        bar(start + timedelta(minutes=1), "101"),
        bar(start + timedelta(minutes=2), "102"),
    )

    fragments = by_family(bars, start + timedelta(minutes=3))

    assert fragments[FeatureFamily.RETURN].values["return_1m"] == pytest.approx(
        log(102 / 101)
    )
    assert fragments[FeatureFamily.RANGE].values["range_1m"] == pytest.approx(
        (103 - 100) / 102
    )
    assert fragments[FeatureFamily.LIQUIDITY].values[
        "log_quote_volume_1m"
    ] == pytest.approx(log1p(306))
    assert fragments[FeatureFamily.LIQUIDITY].values[
        "vwap_distance_1m"
    ] == pytest.approx((102 - 101.5) / 101.5)
    assert fragments[FeatureFamily.FLOW].values["imbalance_1m"] == pytest.approx(
        (2 - 1) / 3
    )


def test_gap_masks_windowed_return_but_observed_zero_flow_stays_zero() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    bars = (
        bar(start, "100"),
        bar(
            start + timedelta(minutes=5),
            "105",
            buy="0",
            sell="0",
        ),
    )

    fragments = by_family(bars, start + timedelta(minutes=6))
    returns = fragments[FeatureFamily.RETURN]
    flow = fragments[FeatureFamily.FLOW]

    assert isnan(returns.values["return_5m"])
    assert returns.missing["return_5m"] is True
    assert returns.coverage["return_5m"] < 1.0
    assert flow.values["imbalance_1m"] == 0.0
    assert flow.missing["imbalance_1m"] is False


def test_return_does_not_extend_horizon_to_an_older_anchor() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    bars = (bar(start, "99"),) + tuple(
        bar(start + timedelta(minutes=index), str(100 + index))
        for index in range(2, 7)
    )

    returns = by_family(bars, start + timedelta(minutes=7))[FeatureFamily.RETURN]

    assert returns.missing["return_5m"] is True
    assert isnan(returns.values["return_5m"])


@pytest.mark.parametrize("offset_seconds", [1, 30])
def test_windows_use_last_closed_minute_when_as_of_is_not_aligned(
    offset_seconds: int,
) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    bars = tuple(
        bar(start + timedelta(minutes=index), str(100 + index))
        for index in range(3)
    )

    fragments = by_family(
        bars,
        start + timedelta(minutes=3, seconds=offset_seconds),
    )

    assert fragments[FeatureFamily.RETURN].values["return_1m"] == pytest.approx(
        log(102 / 101)
    )
    assert fragments[FeatureFamily.FLOW].missing["imbalance_1m"] is False
    assert fragments[FeatureFamily.FLOW].coverage["imbalance_1m"] == 1.0
