"""Entry utility for an independently managed, finite-life barrier episode."""
from math import sqrt
from dataclasses import asdict
from datetime import UTC, datetime

import numpy as np

from predict_engine.research_actions_v2.account import Account
from predict_engine.research_actions_v2.contracts import FundingPayment
from predict_engine.research_multiframe_v3.common import utc


def entry_exposure(expected_net, risk, drawdown, config, horizon=60):
    """Net payoff already contains entry/exit costs; do not charge them twice."""
    if expected_net <= 0 or drawdown >= config.drawdown_stop:
        return 0.
    sigma = max(risk, .0001)
    cap = min(config.max_gross, config.daily_vol_target * sqrt(horizon / 1440) / sigma)
    cap *= max(0., 1 - drawdown / config.drawdown_stop)
    optimum = expected_net / (config.risk_aversion * sigma ** 2)
    return min(cap, optimum)


def replay(clock, prices, predictions, funding, config, start, end, *,
           horizon=60, tp=1.5, sl=1., initial_cash=1000.):
    """State-aware entry, observed-minute barriers, next-minute fills, no renew.

    Predictions exist only at scheduled OOF decision times. Once entered, an
    episode follows its recorded barrier/timeout plan, independent of later
    predictions. Gross/DD safety can override that plan; terminal is marked.
    """
    if np.any(np.diff(clock) != 1):
        raise ValueError('barrier replay requires observed dense minute clock')
    use = np.flatnonzero((clock >= start) & (clock <= end))
    if not len(use) or clock[use[0]] != start or clock[use[-1]] != end:
        raise ValueError('missing boundary prices')
    if not np.isfinite(prices[use]).all():
        raise ValueError('missing execution prices')
    account = Account(initial_cash)
    forecasts = {int(t): i for i, t in enumerate(predictions['time']) if start <= t < end}
    settlements = {}
    for t, rate, mark in funding:
        if start <= t < end:
            settlements.setdefault(int(t), []).append((float(t), rate, mark))
    fills, trades, decisions, curves = [], [], [], []
    pending = None
    episode = None
    stopped = False
    max_gross_seen = 0.

    def fill(m, order):
        nonlocal episode
        executed, closed = account.fill_to_exposure(order['target'], utc(m), config)
        if executed is None:
            return
        row = asdict(executed)
        row.update(minute=int(m), decision_minute=order['decision'], reason=order['reason'],
                   target=order['target'], equity_after=account.equity)
        fills.append(row)
        if closed is not None:
            trade = asdict(closed)
            trade.update(entry_minute=episode['entry'], exit_minute=int(m),
                         exit_reason=order['reason'])
            trades.append(trade)
            episode = None
        if order['reason'] == 'entry':
            episode = dict(entry=int(m), expiry=order['decision'] + horizon + 1,
                           sigma=order['sigma'], risk=order['risk'])

    for idx in use:
        m, px = int(clock[idx]), float(prices[idx])
        account.mark(px)
        if pending is not None and m > pending['decision']:
            if not (m == end and pending['reason'] == 'entry'):
                fill(m, pending)
            pending = None
        if m == end:
            if account.position_qty:
                fill(m, {'target': 0., 'decision': m, 'reason': 'terminal'})
        else:
            for event, rate, mark in settlements.get(m, []):
                if event == m:
                    account.settle(FundingPayment(utc(m), rate, mark))
            if account.equity <= 0 or account.drawdown >= config.drawdown_stop:
                stopped = True
            if account.position_qty:
                reason = None
                if stopped:
                    reason = 'drawdown_stop'
                else:
                    side = np.sign(account.position_qty)
                    move = side * (px / account.average_entry - 1)
                    if move >= tp * episode['sigma']:
                        reason = 'take_profit'
                    elif move <= -sl * episode['sigma']:
                        reason = 'stop_loss'
                    elif m >= episode['expiry'] - 1:
                        reason = 'timeout'
                if reason:
                    pending = {'target': 0., 'decision': m, 'reason': reason}
                elif account.exposure is not None and abs(account.exposure) > config.max_gross + 1e-12:
                    pending = {'target': np.sign(account.position_qty) * config.max_gross,
                               'decision': m, 'reason': 'gross_limit'}
            elif not stopped and m in forecasts:
                j = forecasts[m]
                p = np.array([predictions['long'][j], predictions['short'][j]])
                sigma, risk = float(predictions['sigma'][j]), float(predictions['risk'][j])
                if np.isfinite(p).all() and np.isfinite(sigma) and np.isfinite(risk):
                    chosen = int(np.argmax(p))
                    side = 1. if chosen == 0 else -1.
                    size = entry_exposure(float(p[chosen]), risk, account.drawdown, config, horizon)
                    decisions.append({'minute': m, 'long_net': float(p[0]), 'short_net': float(p[1]),
                                      'risk': risk, 'sigma': sigma, 'target': side * size})
                    if size > 0:
                        pending = {'target': side * size, 'decision': m, 'reason': 'entry',
                                   'sigma': sigma, 'risk': risk}
        exposure = account.exposure
        if exposure is not None:
            max_gross_seen = max(max_gross_seen, abs(exposure))
        curves.append((m, account.equity, exposure or 0.))
        # Sub-minute settlement follows the minute forecast, never backdated.
        for event, rate, mark in settlements.get(m, []):
            if event > m:
                account.settle(FundingPayment(datetime.fromtimestamp(event * 60, UTC), rate, mark))
                if account.equity <= 0 or account.drawdown >= config.drawdown_stop:
                    stopped = True
                    if account.position_qty:
                        pending = {'target': 0., 'decision': event, 'reason': 'drawdown_stop'}
                curves.append((event, account.equity, account.exposure or 0.))
    signed_equity = initial_cash + account.fill_cashflow + account.funding_pnl
    error = account.equity - signed_equity
    if account.position_qty or abs(error) > 1e-7:
        raise ArithmeticError('barrier account did not close/reconcile')
    net = account.equity - initial_cash
    wins = sum(t['net_pnl'] > 0 for t in trades)
    summary = {'initial': initial_cash, 'ending_equity': account.equity, 'net_pnl': net,
               'fees': account.fees, 'slippage_cost': account.slippage_cost,
               'funding_pnl': account.funding_pnl,
               'gross_pnl': net + account.fees + account.slippage_cost - account.funding_pnl,
               'max_drawdown_pct': account.max_drawdown * 100,
               'turnover_notional': account.turnover_notional, 'fill_count': len(fills),
               'trade_count': len(trades), 'win_rate_pct': 100 * wins / len(trades) if trades else 0.,
               'reconciliation_error': error, 'complete': True,
               'risk_stop_count': int(stopped), 'exposure_max_abs': max_gross_seen,
               'duration_mean_minutes': float(np.mean([t['exit_minute'] - t['entry_minute'] for t in trades])) if trades else 0.,
               'duration_max_minutes': max((t['exit_minute'] - t['entry_minute'] for t in trades), default=0)}
    return {'summary': summary, 'fills': fills, 'trades': trades,
            'decisions': decisions, 'curve': np.asarray(curves)}
