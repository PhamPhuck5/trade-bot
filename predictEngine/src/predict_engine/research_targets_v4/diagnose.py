"""Inner-only learning diagnostics; no outer tuning or new market data."""
import argparse
from datetime import datetime
from pathlib import Path

import numpy as np
import xgboost as xgb

from predict_engine.research_multiframe_v3.common import CONFIG, read, write, sha, minute
from predict_engine.research_multiframe_v3.targets import split_rows
from .experiment import WORKSPACE, note


def summarize(output):
    records = [read(p) for p in sorted((output / 'models').glob('*/metrics.json'))]
    rows = []
    for name in ('endpoint', 'normalized', 'barrier_long', 'barrier_short'):
        units = [r for r in records if r['name'] == name]
        for mapping in ('raw', 'calibrated', 'shrunk_zero'):
            n = sum(r['metrics'][mapping]['n'] for r in units)
            sse = sum(r['metrics'][mapping]['mse'] * r['metrics'][mapping]['n'] for r in units)
            zero = sum(r['metrics'][mapping]['mse_zero'] * r['metrics'][mapping]['n'] for r in units)
            prior = sum(r['metrics'][mapping]['mse'] / (1 - r['metrics'][mapping]['skill_prior'])
                        * r['metrics'][mapping]['n'] for r in units)
            rows.append({'target': name, 'mapping': mapping, 'n': n,
                         'mse_skill_zero': 1 - sse / zero, 'mse_skill_prior': 1 - sse / prior,
                         'weighted_within_fold_ic': sum(r['metrics'][mapping]['ic']
                          * r['metrics'][mapping]['n'] for r in units) / n,
                         'positive_skill_prior_folds': sum(r['metrics'][mapping]['skill_prior'] > 0 for r in units),
                         'positive_skill_zero_folds': sum(r['metrics'][mapping]['skill_zero'] > 0 for r in units),
                         'zero_slope_folds': sum(r['inner']['calibration']['slope'] == 0 for r in units)})
    learning = []
    for r in records:
        tail = np.asarray(r['curves']['tail']['rmse'])
        tr = np.asarray(r['curves']['train']['rmse'])
        best = int(np.argmin(tail))
        learning.append({'target': r['name'], 'fold': r['fold'], 'selected_rounds': best + 1,
                         'observed_rounds': len(tail), 'train_first': float(tr[0]),
                         'train_last': float(tr[-1]), 'tail_first': float(tail[0]),
                         'tail_best': float(tail[best]), 'tail_last': float(tail[-1]),
                         'zero_baseline': r['inner']['tail_zero_rmse_standardized'],
                         'train_prior_baseline': r['inner']['tail_prior_rmse_standardized'],
                         'train_improves_after_selected': bool(tr[-1] < tr[best]),
                         'best_worse_than_zero': bool(tail[best] > r['inner']['tail_zero_rmse_standardized']),
                         'best_worse_than_prior': bool(tail[best] > r['inner']['tail_prior_rmse_standardized'])})
    write(output / 'prediction-summary.json', {'metrics': rows, 'learning': learning})


def extended_curves(workspace, output):
    cfg = read(CONFIG)
    cache = workspace / 'work/multiframe-model-v3'
    x = np.load(cache / 'static.npy', mmap_mode='r')
    t = np.load(cache / 'times.npy')
    y = np.load(cache / 'labels.npz')['y'][:, 0]
    folds = read(Path(cfg['phase4']) / 'fold-manifest.json')['folds']
    results = []
    # Predeclared probes: an early/late fold with very early endpoint stopping.
    for number in (2, 6):
        f = folds[number - 1]
        tm = lambda v: minute(datetime.fromisoformat(v))
        _, inner, tail = split_rows(t, tm(f['train_start']), tm(f['train_end']),
                                   [(tm(a), tm(b)) for a, b in f['prior_embargo_windows']])
        inner, tail = inner[np.isfinite(y[inner])], tail[np.isfinite(y[tail])]
        mean, sd = float(y[inner].mean()), max(float(y[inner].std()), 1e-7)
        params = dict(cfg['xgboost'], objective='reg:squarederror', eval_metric='rmse')
        train = xgb.QuantileDMatrix(x[inner], (y[inner] - mean) / sd,
                                   max_bin=params['max_bin'], nthread=4)
        valid = xgb.QuantileDMatrix(x[tail], (y[tail] - mean) / sd,
                                   max_bin=params['max_bin'], nthread=4, ref=train)
        curves = {}
        model = xgb.train(params, train, 200, evals=[(train, 'train'), (valid, 'tail')],
                          evals_result=curves, verbose_eval=False)
        del model
        vals = curves['tail']['rmse']
        record = {'fold': number, 'scope': 'inner-only diagnostic; never used to select outer models',
                  'rounds': 200, 'best_round_in_200': int(np.argmin(vals)) + 1,
                  'best_rmse': float(min(vals)), 'last_rmse': float(vals[-1]),
                  'zero_rmse': float(np.sqrt(np.mean((y[tail] / sd) ** 2))),
                  'prior_rmse': float(np.sqrt(np.mean(((y[tail] - mean) / sd) ** 2))),
                  'curves': curves}
        results.append(record)
        note(f'Inner diagnostic fold {number}: chạy đủ 200 rounds, best={record["best_round_in_200"]}, '
             f'RMSE best={record["best_rmse"]:.5f}, last={record["last_rmse"]:.5f}; không dùng outer để chọn.')
    write(output / 'extended-inner-curves.json', {'records': results, 'code_sha256': sha(Path(__file__))})


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--workspace', type=Path, default=WORKSPACE)
    p.add_argument('--output', type=Path, default=WORKSPACE / 'outputs/predict-engine-v4-local/run-02')
    a = p.parse_args()
    summarize(a.output)
    extended_curves(a.workspace, a.output)
