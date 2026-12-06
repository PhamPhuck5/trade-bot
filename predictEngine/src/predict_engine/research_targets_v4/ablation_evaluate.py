"""Same finite strategy/costs for feature ablations, with opportunity diagnostics."""
import argparse
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import numpy as np

from predict_engine.research_actions_v2.contracts import PolicyConfig
from predict_engine.research_actions_v2.experiment import _local_months
from predict_engine.research_multiframe_v3.common import CONFIG, read, write, sha, minute
from .experiment import WORKSPACE, funding_history, note
from .ablation import VARIANTS
from .evaluate import assembled, marked_periods
from .barrier import replay


def opportunity_metrics(predictions, actual, mature):
    good = mature & np.isfinite(actual).all(axis=1) & np.isfinite(predictions).all(axis=1)
    p, y = predictions[good], actual[good]
    side = np.argmax(p, axis=1)
    best = p[np.arange(len(p)), side]
    kept = best > 0
    payoff = y[np.arange(len(y)), side][kept]
    return {'matured_rows': len(p), 'signal_count': int(kept.sum()),
            'coverage': float(kept.mean()),
            'mean_net_label': float(payoff.mean()) if len(payoff) else None,
            'win_fraction': float(np.mean(payoff > 0)) if len(payoff) else None,
            'mean_predicted_net': float(best[kept].mean()) if len(payoff) else None,
            'definition': 'overlapping unit-notional opportunities, no portfolio/DD gating; not account PnL'}


def run(workspace, output):
    cfg = read(CONFIG)
    base = workspace / 'outputs/predict-engine-v4-local/run-02'
    frozen = read(base / 'manifest.json')
    for path, digest in frozen['inputs'].items():
        if sha(Path(path)) != digest:
            raise ValueError('immutable V3 data changed')
    ablation = read(output / 'manifest.json')
    for path, digest in ablation['inputs'].items():
        if sha(Path(path)) != digest:
            raise ValueError('target/control artifact changed')
    original = read(base / 'results.json')
    start, end = (datetime.fromisoformat(original[k]) for k in ('start', 'end'))
    lo, hi = minute(start), minute(end)
    price = np.load(workspace / 'work/multiframe-model-v3/prices.npz')
    use = (price['time'] >= lo) & (price['time'] <= hi)
    clock, prices = price['time'][use], price['price'][use]
    funds, _ = funding_history(cfg)
    months = _local_months(start, end)
    folds = [(f['fold_id'], datetime.fromisoformat(f['validation_start']),
              min(end, datetime.fromisoformat(f['validation_end'])))
             for f in read(Path(cfg['phase4']) / 'fold-manifest.json')['folds']]
    producer = {'evaluate': sha(Path(__file__)), 'barrier': sha(Path(__file__).with_name('barrier.py')),
                'ablation_manifest': sha(output / 'manifest.json')}
    write(output / 'evaluation-producer.json', producer)
    accounts = output / 'accounts'
    accounts.mkdir(exist_ok=True)
    all_metrics, opportunity = [], []
    for variant in ('full',) + VARIANTS:
        root = base if variant == 'full' else output / 'variants' / variant
        left, right = assembled(root, 'barrier_long'), assembled(root, 'barrier_short')
        assert np.array_equal(left['time'], right['time'])
        assert np.array_equal(left['risk'], right['risk'])
        for name in ('barrier_long', 'barrier_short'):
            records = [read(p) for p in sorted((root / 'models').glob(name + '-fold*/metrics.json'))]
            for mapping in ('raw', 'calibrated'):
                n = sum(r['metrics'][mapping]['n'] for r in records)
                sse = sum(r['metrics'][mapping]['mse'] * r['metrics'][mapping]['n'] for r in records)
                zero = sum(r['metrics'][mapping]['mse_zero'] * r['metrics'][mapping]['n'] for r in records)
                prior = sum(r['metrics'][mapping]['mse'] / (1 - r['metrics'][mapping]['skill_prior'])
                            * r['metrics'][mapping]['n'] for r in records)
                all_metrics.append({'variant': variant, 'head': name, 'mapping': mapping, 'n': n,
                                    'skill_zero': 1 - sse / zero, 'skill_prior': 1 - sse / prior,
                                    'ic': sum(r['metrics'][mapping]['ic'] * r['metrics'][mapping]['n'] for r in records) / n,
                                    'positive_prior_folds': sum(r['metrics'][mapping]['skill_prior'] > 0 for r in records)})
        for mapping in ('raw', 'calibrated'):
            prediction = np.column_stack([left[mapping], right[mapping]])
            actual = np.column_stack([left['actual'], right['actual']])
            opportunity.append({'variant': variant, 'mapping': mapping,
                                **opportunity_metrics(prediction, actual, left['mature'] & right['mature'])})
            for profile in cfg['profiles'][:2]:
                key = f'{variant}-{mapping}-{profile["name"]}'
                receipt = accounts / (key + '.json')
                if receipt.exists():
                    if read(receipt)['producer'] != producer:
                        raise ValueError('stale account producer; use new output')
                    continue
                pc = PolicyConfig(**profile, fee_rate=cfg['fee'], slippage=cfg['slippage'])

                def capital(config, a, b):
                    extra = 2 * (config.slippage - cfg['slippage'])
                    pred = {'time': left['time'], 'long': left[mapping] - extra,
                            'short': right[mapping] - extra, 'risk': left['risk'], 'sigma': left['sigma']}
                    return replay(clock, prices, pred, funds, config, minute(a), minute(b))

                row = {'id': key, 'variant': variant, 'mapping': mapping,
                       'profile': profile['name'], 'producer': producer}
                for cost, config in [('baseline', pc), ('stress', replace(pc, slippage=cfg['stress']))]:
                    rep = capital(config, start, end)
                    row[cost] = rep['summary']
                    assert row[cost]['complete'] and abs(row[cost]['reconciliation_error']) < 1e-7
                    if cost == 'baseline':
                        row['folds_continuous'] = marked_periods(rep['curve'], folds)
                        row['months_continuous'] = marked_periods(rep['curve'], months)
                        np.savez_compressed(accounts / (key + '-curve.npz'), curve=rep['curve'])
                        write(accounts / (key + '-traces.json'), {k: rep[k] for k in ('fills', 'trades', 'decisions')})
                    if variant == 'full':
                        old = next(t for t in original['trials'] if t['id'] == f'barrier_payoff-{mapping}-finite_barrier-{profile["name"]}')
                        error = abs(rep['summary']['net_pnl'] - old[cost]['net_pnl'])
                        assert error < 1e-7
                        row[cost + '_control_error'] = error
                row['months_reset'] = []
                for month, a, b in months:
                    rep = capital(pc, a, b)
                    row['months_reset'].append({'period': month, **rep['summary']})
                write(receipt, row)
                note(f'Ablation account `{key}`: net={row["baseline"]["net_pnl"]:.4f}, '
                     f'stress={row["stress"]["net_pnl"]:.4f}, trades={row["baseline"]["trade_count"]}, '
                     f'DD={row["baseline"]["max_drawdown_pct"]:.3f}%.')
    cases = [read(accounts / f'{v}-{m}-{p["name"]}.json') for v in ('full',) + VARIANTS
             for m in ('raw', 'calibrated') for p in cfg['profiles'][:2]]
    write(output / 'prediction-summary.json', {'head_metrics': all_metrics, 'opportunities': opportunity})
    write(output / 'results.json', {'start': start, 'end': end, 'initial_cash': 1000., 'trials': cases,
                                   'costs': {'fee': cfg['fee'], 'slippage': cfg['slippage'], 'stress': cfg['stress']},
                                   'oos': 'SEALED_NOT_EVALUATED', 'producer': producer})
    note(f'Hoàn tất ablation: {len(cases)} cases × 6 replays; results `{output / "results.json"}`.')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--workspace', type=Path, default=WORKSPACE)
    p.add_argument('--output', type=Path, default=WORKSPACE / 'outputs/predict-engine-v4-ablation/run-01')
    args = p.parse_args()
    run(args.workspace, args.output)
