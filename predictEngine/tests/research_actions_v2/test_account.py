from datetime import UTC, datetime, timedelta

import pytest

from predict_engine.research_actions_v2 import FundingPayment, PolicyConfig
from predict_engine.research_actions_v2.account import Account

NOW = datetime(2026, 1, 1, tzinfo=UTC)
CONFIG = PolicyConfig("test", 20, 0.02, 0.10)


def test_add_and_partial_reduce_use_weighted_entry():
    account = Account(1000)
    account.mark(100)
    account.fill_to_exposure(0.2, NOW, CONFIG)
    first_qty, first_entry = account.position_qty, account.average_entry
    account.mark(110)
    added, _ = account.fill_to_exposure(0.4, NOW + timedelta(minutes=1), CONFIG)
    weighted = (first_qty * first_entry + added.delta_qty * 110.011) / account.position_qty
    assert added.delta_qty > 0
    assert account.average_entry == pytest.approx(weighted)
    assert account.exposure == pytest.approx(0.4)

    wallet = account.wallet
    account.mark(120)
    reduced, trade = account.fill_to_exposure(0.1, NOW + timedelta(minutes=2), CONFIG)
    assert reduced.delta_qty < 0
    assert reduced.fill_price == pytest.approx(119.988)
    assert trade is None
    assert account.average_entry == pytest.approx(weighted)
    assert account.wallet == pytest.approx(
        wallet + abs(reduced.delta_qty) * (119.988 - weighted) - reduced.fee
    )
    assert account.exposure == pytest.approx(0.1)


def test_reversal_allocates_actual_fee_to_closed_and_new_positions():
    account = Account(1000)
    account.mark(100)
    opening, _ = account.fill_to_exposure(0.4, NOW, CONFIG)
    long_qty = account.position_qty
    long_funding = account.settle(FundingPayment(NOW, 0.001, 105))
    account.mark(102)
    reversal, closed_long = account.fill_to_exposure(-0.3, NOW + timedelta(minutes=1), CONFIG)
    assert closed_long is not None
    assert account.position_qty < 0
    assert account.average_entry == pytest.approx(101.9898)
    assert reversal.fee == pytest.approx(abs(reversal.delta_qty) * 101.9898 * 0.0005)
    assert reversal.slippage_cost == pytest.approx(abs(reversal.delta_qty) * (102 - 101.9898))
    assert closed_long.fees == pytest.approx(opening.fee + long_qty * 101.9898 * 0.0005)
    assert closed_long.funding_pnl == pytest.approx(-long_qty * 105 * 0.001)
    assert closed_long.funding_pnl == long_funding

    short_funding = account.settle(FundingPayment(NOW + timedelta(minutes=1), 0.002, 103))
    account.mark(99)
    closing, closed_short = account.fill_to_exposure(0, NOW + timedelta(minutes=2), CONFIG)
    assert closed_short is not None
    assert short_funding > 0
    assert closing.delta_qty > 0
    assert closing.fill_price == pytest.approx(99.0099)
    assert closed_short.funding_pnl == short_funding
    assert closed_long.fees + closed_short.fees == pytest.approx(
        opening.fee + reversal.fee + closing.fee
    )
    assert closed_long.net_pnl + closed_short.net_pnl == pytest.approx(account.wallet - 1000)


@pytest.mark.parametrize("target", [-1.0, 1.0])
def test_full_size_is_funded_after_entry_costs(target):
    account = Account(1000)
    account.mark(100)
    fill, _ = account.fill_to_exposure(target, NOW, CONFIG)
    assert fill.fee > 0 and fill.slippage_cost > 0
    assert abs(account.position_qty * 100) <= account.equity + 1e-12
    assert account.exposure == pytest.approx(target)
    assert account.equity == pytest.approx(1000 - fill.fee - fill.slippage_cost)


def test_flat_wallet_reconciles_independent_signed_cashflows():
    account = Account(1000)
    fills = []
    funding_cash = 0.0
    for minute, (price, target) in enumerate(
        [(100, 0.2), (106, 0.65), (97, 0.35), (102, -0.55), (91, -0.2), (93, 0)]
    ):
        time = NOW + timedelta(minutes=minute)
        account.mark(price)
        fill, _ = account.fill_to_exposure(target, time, CONFIG)
        fills.append(fill)
        payment = FundingPayment(time, 0.001, price + 0.5)
        funding_cash -= sum(fill.delta_qty for fill in fills) * payment.rate * payment.mark_price
        account.settle(payment)

    balance_from_fills = 1000 + sum(-x.delta_qty * x.fill_price - x.fee for x in fills)
    assert account.position_qty == 0
    assert account.average_entry == 0
    assert account.wallet == account.equity
    assert account.wallet == pytest.approx(balance_from_fills + funding_cash)
