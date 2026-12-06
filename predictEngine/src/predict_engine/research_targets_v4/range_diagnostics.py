"""Matched-count ranking diagnostic and causal market-regime slices."""
import argparse
from dataclasses import replace
from pathlib import Path

import numpy as np

from predict_engine.research_actions_v2.contracts import PolicyConfig
from predict_engine.research_multiframe_v3.common import HORIZONS, read, sha, write
from .barrier import replay
from .experiment import WORKSPACE, funding_history, note
from .multi_range import CONTEXT, COVERAGE, MODELS, load_inputs, timestamp


def market_regimes(fold, context):
    ret = context[:, CONTEXT.index('BTC.return_240m')]
    vol = context[:, CONTEXT.index('BTC.realized_vol_240m')]
    trend = np.isfinite(ret) & np.isfinite(vol) & (np.abs(ret) >= np.maximum(vol, .0001))
    regimes = np.full(len(fold), 'unknown', dtype='<U20')
    for k in np.unique(fold[fold >= 2]):
        historical = vol[(fold < k) & np.isfinite(vol)]
        if not len(historical):
            continue
        threshold = np.median(historical)
        for trend_flag, trend_name in [(True, 'trend'), (False, 'range')]:
            for high, vol_name in [(True, 'high_vol'), (False, 'low_vol')]:
                rows = ((fold == k) & np.isfinite(ret) & np.isfinite(vol)
                        & (trend == trend_flag) & ((vol >= threshold) == high))
                regimes[rows] = f'{trend_name}_{vol_name}'
    return regimes


def ranking_diagnostic(data, regimes):
    fold, y = data['fold'], data['payoff']
    common = data['mature'] & np.logical_and.reduce([np.isfinite(data[n]).all(axis=1) for n in MODELS])
    rows = np.arange(len(fold))
    tie = np.random.default_rng(42).permutation(len(fold))
    results = {}
    for model in MODELS:
        scores = data[model]
        side = scores.argmax(axis=1)
        value = scores[rows, side]
        results[model] = []
        for quota in COVERAGE:
            chosen, baseline, per_fold = [], [], []
            for k in np.unique(fold[fold >= 2]):
                pool = rows[(fold == k) & common]
                n = int(quota * len(pool))
                if not n:
                    continue
                order = np.lexsort((tie[pool], -value[pool]))
                selected = pool[order[:n]]
                expected_match = y[pool].mean(axis=0)[side[selected]]
                realized = y[selected, side[selected]]
                chosen.extend(selected.tolist())
                baseline.extend(expected_match.tolist())
                per_fold.append({'fold': int(k + 1), 'count': n, 'mean_net': float(realized.mean()),
                                 'matched_lift': float((realized - expected_match).mean())})
            selected = np.asarray(chosen, dtype=int)
            actual = y[selected, side[selected]]
            lift = actual - np.asarray(baseline)
            groups = {}
            for name in np.unique(regimes[selected]):
                pick = regimes[selected] == name
                groups[name] = {'count': int(pick.sum()), 'mean_net': float(actual[pick].mean()),
                                'matched_lift': float(lift[pick].mean())}
            results[model].append({'quota': quota, 'count': len(selected), 'mean_net': float(actual.mean()),
                                   'matched_lift': float(lift.mean()), 'regimes': groups, 'folds': per_fold})
    counts = [tuple(arm['count'] for arm in v) for v in results.values()]
    if len(set(counts)) != 1:
        raise ValueError('ranking comparison must match exactly on counts')
    return results


def replay_gates(h, data, cfg, folds, clock, prices, funding, end):
    times, fold = data['time'], data['fold']
    lo = timestamp(folds[2]['validation_start'])
    use = (fold >= 2) & (times + h + 1 <= end)
    pc = PolicyConfig(**cfg['profiles'][1], fee_rate=cfg['fee'], slippage=cfg['slippage'])
    cases = {}
    for model in ('endpoint', 'multi_range'):
        scores = data[model]
        maximum = scores.max(axis=1)
        available = np.isfinite(maximum)
        cases[model] = []
        for quota in COVERAGE:
            selected = np.zeros(len(fold), dtype=bool)
            for k in np.unique(fold[use]):
                threshold = np.quantile(maximum[(fold < k) & available], 1 - quota)
                selected |= (fold == k) & use & (maximum > threshold)
            gated = np.where(selected[use, None], scores[use], 0.)
            row = {'quota': quota, 'eligible_before_positive_net_gate': int(selected.sum())}
            for cost, config in [('base', pc), ('stress', replace(pc, slippage=cfg['stress']))]:
                extra = 2 * (config.slippage - cfg['slippage'])
                pred = {'time': times[use], 'long': gated[:, 0] - extra, 'short': gated[:, 1] - extra,
                        'risk': data['risk'][use], 'sigma': data['sigma'][use]}
                row[cost] = replay(clock, prices, pred, funding, config, lo, end, horizon=h)['summary']
            cases[model].append(row)
    return cases


def run(workspace, folder, score_gates=False):
    cfg, folds, times, _, _, _, _, context, clock, prices, end, fold, _ = load_inputs(workspace)
    regimes = market_regimes(fold, context)
    results, inputs = {}, {}
    for h in HORIZONS:
        path = folder / f'h{h}.npz'
        inputs[str(path)] = sha(path)
        with np.load(path) as data:
            np.testing.assert_array_equal(times, data['time'])
            np.testing.assert_array_equal(fold, data['fold'])
            results[f'h{h}'] = ranking_diagnostic(data, regimes)
    path = folder / 'matched-ranking.json'
    write(path, {'definition': 'Retrospective score-only top counts per fold; ranking diagnostic, not replay',
                 'regimes': 'trend by 240m absolute return >= realized volatility; high/low vol from past median',
                 'random_control': 'same fold and selected side mix', 'inputs': inputs,
                 'manifest_sha256': sha(folder / 'manifest.json'), 'code_sha256': sha(Path(__file__)),
                 'horizons': results, 'oos': read(folder / 'manifest.json')['oos']})
    note(f'Bước 22 — xác nhận đối chứng cùng số cơ hội theo từng fold; có bảng market regime tại `{path}`.')
    if score_gates:
        funding, _ = funding_history(cfg)
        gates = {}
        for h in HORIZONS:
            with np.load(folder / f'h{h}.npz') as data:
                gates[f'h{h}'] = replay_gates(h, data, cfg, folds, clock, prices, funding, end)
            note(f'Ngưỡng score từ fold trước: hoàn tất 12 replay h{h} cho endpoint và lớp gộp.')
        path = folder / 'causal-score-gates.json'
        write(path, {'definition': 'Previous fold score quantiles plus positive net gate, same sizing and fill costs',
                     'inputs': inputs, 'code_sha256': sha(Path(__file__)), 'horizons': gates,
                     'oos': 'SEALED_NOT_EVALUATED'})
        note(f'Bước 23 — hoàn tất thử ngưỡng chọn lệnh từ quá khứ tại `{path}`.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, default=WORKSPACE)
    parser.add_argument('--folder', type=Path, required=True)
    parser.add_argument('--replay-gates', action='store_true')
    args = parser.parse_args()
    run(args.workspace, args.folder, args.replay_gates)
