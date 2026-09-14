from datetime import UTC, datetime
from decimal import Decimal

from historian.domain.market import AggTrade
from historian.domain.statistics import TradeFeatures
from historian.statistics.trades import TradeAccumulator, fold_trade_children, reduce_trades


def _trade(
    *,
    event_time: datetime,
    aggregate_id: int,
    first_trade_id: int | None,
    last_trade_id: int | None,
    price: str,
    quantity: str,
    buyer_is_maker: bool,
) -> AggTrade:
    price_decimal = Decimal(price)
    quantity_decimal = Decimal(quantity)
    return AggTrade(
        instrument_id=1,
        event_time=event_time,
        native_aggregate_id=aggregate_id,
        first_native_trade_id=first_trade_id,
        last_native_trade_id=last_trade_id,
        price=price_decimal,
        quantity=quantity_decimal,
        quote_quantity=price_decimal * quantity_decimal,
        buyer_is_maker=buyer_is_maker,
        source="binance_archive",
        received_time=event_time,
    )


def test_trade_features_use_exact_weighted_values_and_event_order() -> None:
    instant = datetime(2025, 1, 1, tzinfo=UTC)
    later_id_first = _trade(
        event_time=instant,
        aggregate_id=12,
        first_trade_id=102,
        last_trade_id=103,
        price="110",
        quantity="2",
        buyer_is_maker=True,
    )
    earlier_id_second = _trade(
        event_time=instant,
        aggregate_id=11,
        first_trade_id=100,
        last_trade_id=101,
        price="100",
        quantity="1",
        buyer_is_maker=False,
    )

    features = reduce_trades([later_id_first, earlier_id_second])

    assert features == TradeFeatures(
        open=Decimal("100"),
        high=Decimal("110"),
        low=Decimal("100"),
        close=Decimal("110"),
        vwap=Decimal("320") / Decimal("3"),
        base_volume=Decimal("3"),
        quote_volume=Decimal("320"),
        taker_buy_base_volume=Decimal("1"),
        taker_sell_base_volume=Decimal("2"),
        aggregate_event_count=2,
        underlying_trade_count=4,
        first_sequence=11,
        last_sequence=12,
        min_quantity=Decimal("1"),
        max_quantity=Decimal("2"),
        mean_quantity=Decimal("1.5"),
        min_notional=Decimal("100"),
        max_notional=Decimal("220"),
        mean_notional=Decimal("160"),
    )


def test_reducer_invalidates_underlying_count_for_bad_native_ranges() -> None:
    instant = datetime(2025, 1, 1, tzinfo=UTC)
    valid = _trade(
        event_time=instant,
        aggregate_id=1,
        first_trade_id=10,
        last_trade_id=12,
        price="1",
        quantity="1",
        buyer_is_maker=False,
    )
    cases = [
        _trade(
            event_time=instant,
            aggregate_id=2,
            first_trade_id=None,
            last_trade_id=None,
            price="1",
            quantity="1",
            buyer_is_maker=False,
        ),
        _trade(
            event_time=instant,
            aggregate_id=2,
            first_trade_id=12,
            last_trade_id=13,
            price="1",
            quantity="1",
            buyer_is_maker=False,
        ),
        _trade(
            event_time=instant,
            aggregate_id=2,
            first_trade_id=15,
            last_trade_id=14,
            price="1",
            quantity="1",
            buyer_is_maker=False,
        ),
        _trade(
            event_time=instant.replace(second=1),
            aggregate_id=2,
            first_trade_id=5,
            last_trade_id=6,
            price="1",
            quantity="1",
            buyer_is_maker=False,
        ),
    ]

    assert [reduce_trades([valid, item]).underlying_trade_count for item in cases] == [
        None,
        None,
        None,
        None,
    ]


def test_accumulator_merge_is_associative_across_arbitrary_partitions() -> None:
    instant = datetime(2025, 1, 1, tzinfo=UTC)
    trades = [
        _trade(
            event_time=instant.replace(second=second),
            aggregate_id=10 + second,
            first_trade_id=100 + second * 2,
            last_trade_id=101 + second * 2,
            price=str(100 + second),
            quantity=str(second + 1),
            buyer_is_maker=second % 2 == 0,
        )
        for second in range(4)
    ]
    left = TradeAccumulator()
    right = TradeAccumulator()
    for trade in trades[::2]:
        left.add(trade)
    for trade in trades[1::2]:
        right.add(trade)

    left.merge(right)

    assert left.finish() == reduce_trades(trades)


def test_fold_uses_child_sums_instead_of_averaging_vwap_or_means() -> None:
    instant = datetime(2025, 1, 1, tzinfo=UTC)
    batches = [
        [
            _trade(
                event_time=instant,
                aggregate_id=1,
                first_trade_id=1,
                last_trade_id=1,
                price="10",
                quantity="1",
                buyer_is_maker=False,
            )
        ],
        [
            _trade(
                event_time=instant.replace(minute=1),
                aggregate_id=2,
                first_trade_id=2,
                last_trade_id=4,
                price="20",
                quantity="3",
                buyer_is_maker=True,
            )
        ],
    ]

    folded = fold_trade_children([reduce_trades(batch) for batch in batches])

    assert folded == reduce_trades([trade for batch in batches for trade in batch])
    assert folded.vwap == Decimal("17.5")
    assert folded.mean_quantity == Decimal("2")


def test_empty_reduction_returns_terminal_bucket_zero_shape() -> None:
    assert reduce_trades([]) == TradeFeatures(
        open=None,
        high=None,
        low=None,
        close=None,
        vwap=None,
        base_volume=Decimal(0),
        quote_volume=Decimal(0),
        taker_buy_base_volume=Decimal(0),
        taker_sell_base_volume=Decimal(0),
        aggregate_event_count=0,
        underlying_trade_count=0,
        first_sequence=None,
        last_sequence=None,
        min_quantity=None,
        max_quantity=None,
        mean_quantity=None,
        min_notional=None,
        max_notional=None,
        mean_notional=None,
    )
