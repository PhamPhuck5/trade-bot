from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan

import pytest

from predict_engine.data import (
    CoverageState,
    DataKind,
    FundingRecord,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
    OpenInterestRecord,
)
from predict_engine.features.context import (
    build_calendar_fragment,
    build_funding_fragment,
    build_market_context_fragment,
    build_open_interest_fragment,
)
from predict_engine.features.minute_bars import MinuteBarBuilder
from predict_engine.features.point_in_time import PointInTimeView

BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def ingest(view, kind, records):
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=kind,
            instrument=BTC,
            records=tuple(records),
            coverage=CoverageState.SPARSE,
        )
    )


def test_latest_funding_and_oi_keep_age_and_relative_change() -> None:
    as_of = datetime(2026, 1, 2, tzinfo=UTC)
    view = PointInTimeView()
    funding_time = as_of - timedelta(hours=8)
    ingest(
        view,
        DataKind.FUNDING,
        (
            FundingRecord(
                funding_time=funding_time,
                funding_rate=Decimal("0.0001"),
                mark_price=None,
                index_price=None,
                funding_interval_minutes=480,
                native_source="funding_rate_rest",
                received_time=funding_time,
            ),
        ),
    )
    ingest(
        view,
        DataKind.OPEN_INTEREST,
        (
            OpenInterestRecord(
                resolution_seconds=300,
                sample_time=as_of - timedelta(minutes=5),
                open_interest=Decimal("100"),
                open_interest_value=None,
                native_source="historical_rest",
                received_time=as_of - timedelta(minutes=5),
            ),
            OpenInterestRecord(
                resolution_seconds=300,
                sample_time=as_of,
                open_interest=Decimal("110"),
                open_interest_value=None,
                native_source="current_poll",
                received_time=as_of,
            ),
        ),
    )

    funding = build_funding_fragment(view, BTC, as_of)
    oi = build_open_interest_fragment(view, BTC, as_of, (5, 15, 60))

    assert funding.values["funding_rate"] == pytest.approx(0.0001)
    assert funding.values["funding_age_seconds"] == pytest.approx(28_800)
    assert oi.values["oi_change_5m"] == pytest.approx(0.10)


def test_missing_sparse_inputs_are_nan_not_zero() -> None:
    as_of = datetime(2026, 1, 2, tzinfo=UTC)
    view = PointInTimeView()

    funding = build_funding_fragment(view, BTC, as_of)
    oi = build_open_interest_fragment(view, BTC, as_of, (5,))

    assert isnan(funding.values["funding_rate"])
    assert funding.missing["funding_rate"] is True
    assert funding.ages_seconds["funding_rate"] is None
    assert funding.coverage["funding_rate"] == 0.0
    assert isnan(oi.values["open_interest"])


def test_missing_eth_context_returns_nan_without_exception() -> None:
    as_of = datetime(2026, 1, 2, tzinfo=UTC)
    fragment = build_market_context_fragment(
        PointInTimeView(),
        MinuteBarBuilder(),
        BTC,
        as_of,
        ("ETHUSDT",),
        (5,),
    )
    assert isnan(fragment.values["ctx_ETHUSDT_return_5m"])
    assert fragment.missing["ctx_ETHUSDT_return_5m"] is True


def test_calendar_features_use_utc_cyclic_encoding() -> None:
    fragment = build_calendar_fragment(datetime(2026, 1, 5, tzinfo=UTC))
    assert fragment.values["tod_sin"] == pytest.approx(0.0)
    assert fragment.values["tod_cos"] == pytest.approx(1.0)
