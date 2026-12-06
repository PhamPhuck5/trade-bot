"""One-at-a-time action changes on the same frozen endpoint forecasts."""
import argparse
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np

from predict_engine.research_actions_v2.contracts import Decision, Forecast, FundingPayment, MarketBar, PolicyConfig
from predict_engine.research_actions_v2.policy import choose_target, position_action
from predict_engine.research_actions_v2.simulation import simulate
from predict_engine.research_multiframe_v3.common import HORIZONS, sha, utc, write
from .experiment import WORKSPACE, funding_history, note
from .multi_range import load_inputs, timestamp


def expiry_policy():
    """Keep the original opening deadline during HOLD, ADD or REDUCE."""
    deadline = None

    def choose(forecast, state, config):
        nonlocal deadline
        if not state.position_qty:
            deadline = None
        if (deadline is not None and forecast.decision_time >= deadline
                and state.position_qty and state.equity > 0):
            deadline = None
            action = position_action(state.position_qty, 0.)
            return Decision(0., action, 'original_horizon_expiry', 0.)
        decision = choose_target(forecast, state, config)
        if decision.action.startswith('OPEN') or decision.action == 'REVERSE':
            deadline = forecast.decision_time + timedelta(minutes=forecast.horizon_minutes)
        return decision

    return choose


def buffered_resize(forecast, state, config):
    """Increase utility penalty only on discretionary same-side rebalances."""
    decision = choose_target(forecast, state, config)
    if decision.reason == 'optimal_target' and decision.action.startswith(('ADD_', 'REDUCE_')):
        return choose_target(forecast, state, replace(config, cost_buffer=config.cost_buffer * 1.5))
    return decision


def run(workspace, output):
    cfg, folds, times, pred, _, _, _, _, clock, prices, end, fold_idx, hashes = load_inputs(workspace)
    start = timestamp(folds[2]['validation_start'])
    bars = [MarketBar(utc(t), utc(t), float(px)) for t, px in zip(clock, prices)
            if start <= t <= end and np.isfinite(px)]
    funds, _ = funding_history(cfg)
    settlements = [FundingPayment(datetime.fromtimestamp(t * 60, tz=utc(0).tzinfo), rate, mark)
                   for t, rate, mark in funds if start <= t < end]
    pc = PolicyConfig(**cfg['profiles'][1], fee_rate=cfg['fee'], slippage=cfg['slippage'])
    output.mkdir(parents=True, exist_ok=False)
    write(output / 'manifest.json', {'inputs': hashes, 'code_sha256': sha(Path(__file__)),
          'horizons': HORIZONS, 'folds': '3–9', 'forecast': 'frozen calibrated V3 OOF mean and risk',
          'expiry': 'fixed opening horizon; enforced at first usable decision at/after deadline',
          'resize': '1.5x utility turnover buffer for discretionary ADD/REDUCE only; actual cost unchanged',
          'oos': 'SEALED_NOT_EVALUATED', 'market_downloads': 0})
    note(f'Bước 20 — replay action gốc, expiry cố định và vùng giữ size rộng hơn trên cùng forecasts. Output `{output}`.')
    tests = {}
    for j, h in enumerate(HORIZONS):
        use = (fold_idx >= 2) & (times + h + 1 <= end)
        forecasts = [Forecast(utc(t), utc(t), float(mu), float(risk), h)
                     for t, (mu, risk) in zip(times[use], pred[use, j, :2])]
        outcomes = {}
        for name in ('original', 'fixed_expiry', 'buffered_resize'):
            row = {}
            for cost, config in [('base', pc), ('stress', replace(pc, slippage=cfg['stress']))]:
                chooser = {'original': choose_target, 'fixed_expiry': expiry_policy(),
                           'buffered_resize': buffered_resize}[name]
                result = simulate(forecasts, bars, settlements, config, initial_cash=cfg['initial_cash'],
                                  start=utc(start), end=utc(end), trace=False, decision_policy=chooser)
                summary = result['summary']
                if not summary['complete'] or abs(summary['reconciliation_error']) >= 1e-7:
                    raise ValueError(f'action account failed reconciliation: h{h}/{name}/{cost}')
                row[cost] = summary
            outcomes[name] = row
            note(f'Action h{h} {name}: base={row["base"]["net_pnl"]:.2f}, '
                 f'stress={row["stress"]["net_pnl"]:.2f} USDT, fills={row["base"]["fill_count"]}.')
        tests[f'h{h}'] = outcomes
        write(output / 'results.json', tests)
    note(f'Bước 21 — hoàn tất 18 replay action tại `{output}`.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, default=WORKSPACE)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    run(args.workspace, args.output)
