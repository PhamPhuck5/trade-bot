from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from predict_engine.data import InstrumentKey, MarketType
from predict_engine.features.minute_bars import MinuteBar
from predict_engine.labels.contracts import ExecutionProxy, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries, OutcomeUnavailable

BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def bar(start: datetime, price: int, coverage: float = 1.0) -> MinuteBar:
    value = Decimal(price)
    return MinuteBar(
        start=start,
        end=start + timedelta(minutes=1),
        open=value,
        high=value,
        low=value,
        close=value,
        vwap=value,
        base_volume=Decimal("1"),
        quote_volume=value,
        taker_buy_base_volume=Decimal("0.5"),
        taker_sell_base_volume=Decimal("0.5"),
        coverage_ratio=coverage,
        source="agg_trade",
    )


def test_window_uses_bars_starting_at_decision_and_horizon() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    series = OutcomeSeries(
        BTC,
        tuple(bar(decision + timedelta(minutes=i), 100 + i) for i in range(3)),
    )

    window = series.window(decision, 2, LabelConfig(horizons_minutes=(2,)))

    assert window.prices == (Decimal("100"), Decimal("101"), Decimal("102"))
    assert window.entry_price == Decimal("100")
    assert window.exit_price == Decimal("102")
    assert window.label_end_time == decision + timedelta(minutes=3)


@pytest.mark.parametrize(
    ("rows", "expected_code"),
    [
        ((0, 2), "outcome_bar_missing"),
        ((0, 1), "outcome_tail_incomplete"),
    ],
)
def test_missing_middle_or_tail_bar_is_rejected(rows, expected_code) -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    series = OutcomeSeries(
        BTC,
        tuple(bar(decision + timedelta(minutes=i), 100 + i) for i in rows),
    )

    with pytest.raises(OutcomeUnavailable, match=expected_code):
        series.window(decision, 2, LabelConfig(horizons_minutes=(2,)))


def test_partial_coverage_and_missing_vwap_are_not_silently_filled() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    partial = bar(decision + timedelta(minutes=1), 101, coverage=0.5)
    no_vwap = bar(decision + timedelta(minutes=1), 101).model_copy(
        update={"vwap": None}
    )

    cases = (
        (partial, "outcome_coverage_insufficient"),
        (no_vwap, "execution_price_missing"),
    )
    for middle, code in cases:
        series = OutcomeSeries(
            BTC,
            (bar(decision, 100), middle, bar(decision + timedelta(minutes=2), 102)),
        )
        with pytest.raises(OutcomeUnavailable, match=code):
            series.window(decision, 2, LabelConfig(horizons_minutes=(2,)))


def test_close_proxy_is_explicit_not_vwap_fallback() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    rows = tuple(
        bar(decision + timedelta(minutes=i), 100 + i).model_copy(
            update={"vwap": None}
        )
        for i in range(3)
    )
    config = LabelConfig(
        horizons_minutes=(2,),
        execution_proxy=ExecutionProxy.NEXT_MINUTE_CLOSE_V1,
    )

    assert OutcomeSeries(BTC, rows).window(decision, 2, config).exit_price == Decimal(
        "102"
    )
