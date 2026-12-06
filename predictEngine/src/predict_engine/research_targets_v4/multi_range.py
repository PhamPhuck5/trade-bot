"""Walk-forward payoff tests across ranges using the frozen local V3 inputs."""
import argparse
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import numpy as np
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from predict_engine.research_actions_v2.contracts import PolicyConfig
from predict_engine.research_multiframe_v3.common import CONFIG, HORIZONS, minute, read, sha, write
from .barrier import replay
from .evaluate import marked_periods
from .experiment import WORKSPACE, funding_history, note
from .targets import barrier_targets, trailing_scale
from .training import predict, train_logged


COVERAGE = (.01, .05, .10)
ROLLING_DAYS = 60
CONTEXT = tuple(f'BTC.{stem}_{h}m' for h in (5, 15, 60, 240, 1440, 10080)
                for stem in ('return', 'realized_vol', 'vwap_distance', 'aggregate_flow'))
MODELS = ('endpoint', 'expanding', 'rolling', 'same_range', 'multi_range')


def timestamp(value):
    return minute(datetime.fromisoformat(value))


def training_rows(times, y, fold, horizon, rolling=False):
    cutoff = timestamp(fold['train_end'])
    start = timestamp(fold['train_start'])
    if rolling:
        start = max(start, cutoff - ROLLING_DAYS * 1440)
    boundary = cutoff - 14 * 1440
    maturity = times + horizon + 1
    keep = (times >= start) & (maturity < cutoff) & np.isfinite(y)
    for lo, hi in fold['prior_embargo_windows']:
        keep &= (times < timestamp(lo)) | (times >= timestamp(hi))
    train = np.flatnonzero(keep & (maturity < boundary))
    tail = np.flatnonzero(keep & (times >= boundary))
    if min(len(train), len(tail)) == 0:
        raise ValueError('missing chronological training or early-stopping rows')
    return train, tail


def load_inputs(workspace):
    cfg, cache = read(CONFIG), workspace / 'work/multiframe-model-v3'
    v3 = workspace / 'outputs/multiframe-model-v3'
    old = workspace / 'outputs/predict-engine-v4-local/run-02'
    frozen = read(old / 'manifest.json')['inputs']
    for name, digest in frozen.items():
        path = CONFIG if Path(name).name == CONFIG.name else Path(name)
        if sha(path) != digest:
            raise ValueError(f'frozen input changed: {path}')
    inventory = v3 / 'feature-inventory.json'
    freeze = v3 / 'fit-freeze.json'
    if sha(inventory) != read(freeze)['feature_inventory_sha256']:
        raise ValueError('feature inventory changed')
    folds = read(Path(cfg['phase4']) / 'fold-manifest.json')['folds']
    forecasts, input_hashes = [], dict(frozen)
    freeze_sha = sha(freeze)
    input_hashes.update({str(freeze): freeze_sha, str(inventory): sha(inventory)})
    times_by_fold = []
    for k, fold in enumerate(folds, 1):
        columns = []
        for h in HORIZONS:
            key = f'xgboost-fold{k:02d}-h{h}'
            path = cache / f'{key}.npz'
            receipt = read(cache / f'{key}.json')
            digest = sha(path)
            if (receipt['prediction_sha256'] != digest or receipt['freeze'] != freeze_sha
                    or receipt['fold_id'] != fold['fold_id']):
                raise ValueError(f'invalid frozen predictions: {key}')
            input_hashes[str(path)] = digest
            with np.load(path) as data:
                t, pair = data['time'], data['pred']
            if columns:
                np.testing.assert_array_equal(t, fold_times)
            fold_times = t
            columns.append(pair)
        if np.any(np.diff(fold_times) != 5) or not (
                timestamp(fold['validation_start']) <= fold_times[0]
                and fold_times[-1] < timestamp(fold['validation_end'])):
            raise ValueError('irregular development forecast calendar')
        forecasts.append(np.stack(columns, axis=1))
        times_by_fold.append(fold_times)
    times = np.concatenate(times_by_fold)
    if np.any(np.diff(times) <= 0):
        raise ValueError('overlapping historical forecast folds')
    feature_times = np.load(cache / 'times.npy')
    feature_data = np.load(cache / 'static.npy', mmap_mode='r')
    positions = np.searchsorted(feature_times, times)
    np.testing.assert_array_equal(feature_times[positions], times)
    names = read(inventory)['static']['features']
    context = feature_data[np.ix_(positions, [names.index(n) for n in CONTEXT])]
    forecasts = np.concatenate(forecasts)
    raw = []
    for j, h in enumerate(HORIZONS):
        path = workspace / f'work/prediction-action-diagnosis/xgboost-h{h}.npz'
        input_hashes[str(path)] = sha(path)
        with np.load(path) as data:
            np.testing.assert_array_equal(times, data['time'])
            np.testing.assert_array_equal(forecasts[:, j, 0], data['calibrated_mean'])
            np.testing.assert_array_equal(forecasts[:, j, 1], data['predicted_risk'])
            raw.append(data['raw_mean'])
    forecasts = np.concatenate([forecasts, np.stack(raw, axis=1)[..., None]], axis=2)
    end = min(timestamp(cfg['financial_end']), timestamp(folds[-1]['validation_end']))
    with np.load(cache / 'prices.npz') as data:
        allowed = data['time'] <= end
        clock, prices = data['time'][allowed], data['price'][allowed]
    fold_idx = np.repeat(np.arange(len(folds)), [len(t) for t in times_by_fold])
    return cfg, folds, times, forecasts, feature_times, feature_data, positions, context, clock, prices, end, fold_idx, input_hashes


def stack_predictions(x, payoff, past, valid):
    # Multi-output Ridge learns a payoff per side and can use conflicting signals.
    keep = past & np.isfinite(payoff).all(axis=1)
    pipe = make_pipeline(SimpleImputer(strategy='median', keep_empty_features=True),
                         StandardScaler(), Ridge(alpha=100.))
    pipe.fit(x[keep], payoff[keep])
    return pipe.predict(x[valid])


def fit_horizon(h, j, folds, times, pred, all_times, x, ix, context, clock, price,
                fold_idx, end, funding, cfg, output):
    sigma = trailing_scale(all_times, clock, price, horizon=h)
    labels = barrier_targets(all_times, clock, price, sigma, horizon=h, funding=funding,
                             fee=cfg['fee'], slip=cfg['slippage'])
    payoff = labels['payoff'][ix]
    net_cost = 2 * (cfg['fee'] + cfg['slippage'])
    mean, risk = pred[:, j, :2].T
    prediction = {name: np.full_like(payoff, np.nan) for name in MODELS}
    prediction['endpoint'] = np.column_stack([mean - net_cost, -mean - net_cost])
    context_idx = [i for i, name in enumerate(CONTEXT) if name.endswith(f'_{h}m')]
    present = np.column_stack([pred[:, j, :], context[:, context_idx]])
    ranges = np.column_stack([pred.reshape(len(times), -1), context])
    fit_rows = []
    for k, fold in enumerate(folds):
        valid = fold_idx == k
        past = (fold_idx < k) & (times + h + 1 < timestamp(fold['train_end']))
        if past.any():
            prediction['same_range'][valid] = stack_predictions(present, payoff, past, valid)
            prediction['multi_range'][valid] = stack_predictions(ranges, payoff, past, valid)
        for name in ('expanding', 'rolling'):
            arms = []
            for side, y in enumerate(labels['payoff'].T):
                train, tail = training_rows(all_times, y, fold, h, rolling=name == 'rolling')
                model, transform, _ = train_logged(x, y, train, tail, cfg['xgboost'])
                prediction[name][valid, side] = predict(model, x[ix[valid]], transform)
                arms.append({'train': len(train), 'tail': len(tail), 'rounds': transform['rounds']})
            fit_rows.append({'fold': k + 1, 'model': name, 'sides': arms})
        note(f'Multi-range h{h}: fold {k + 1}/{len(folds)} đã fit rolling/expanding và chấm các lớp có đủ lịch sử.')
    mature = (times + h + 1 <= end) & np.isfinite(payoff).all(axis=1)
    np.savez_compressed(output / f'h{h}.npz', time=times, fold=fold_idx, payoff=payoff, mature=mature,
                        risk=risk, sigma=sigma[ix], **prediction)
    return fit_rows


def compare_coverage(times, fold_idx, mature, payoff, scores):
    rows = np.arange(len(times))
    best = scores.argmax(axis=1)
    value = scores[rows, best]
    available = np.isfinite(scores).all(axis=1)
    summary = []
    for quota in COVERAGE:
        fold_rows, dates, differences = [], [], []
        for k in np.unique(fold_idx):
            past = (fold_idx < k) & available
            if k < 2 or not past.any():
                continue
            # Tie-breaking never uses outcomes; flat scores may select no rows.
            threshold = float(np.quantile(value[past], 1 - quota))
            pool = (fold_idx == k) & mature & available
            if not pool.any():
                continue
            picked = pool & (value > threshold)
            realized = payoff[rows[picked], best[picked]]
            # A side-matched random selector has the pool mean payoff on each side.
            baseline = payoff[pool].mean(axis=0)
            delta = realized - baseline[best[picked]]
            dates.extend((times[picked] // (3 * 1440)).tolist())
            differences.extend(delta.tolist())
            fold_rows.append({'fold': int(k + 1), 'pool': int(pool.sum()), 'selected': len(realized),
                              'threshold': threshold, 'mean_payoff': float(realized.mean()) if len(realized) else None,
                              'matched_lift': float(delta.mean()) if len(delta) else None})
        count = sum(r['selected'] for r in fold_rows)
        pool_count = sum(r['pool'] for r in fold_rows)
        blocks, inverse = np.unique(dates, return_inverse=True)
        interval = None
        if len(blocks) >= 8:
            sums, counts = np.bincount(inverse, weights=differences), np.bincount(inverse)
            draws = np.random.default_rng(42).integers(len(blocks), size=(1000, len(blocks)))
            interval = np.quantile(sums[draws].sum(axis=1) / counts[draws].sum(axis=1), [.025, .975]).tolist()
        summary.append({'target_coverage': quota, 'selected': count, 'coverage': count / pool_count,
                        'mean_payoff': sum(r['mean_payoff'] * r['selected'] for r in fold_rows if r['selected']) / count if count else None,
                        'matched_lift': float(np.mean(differences)) if count else None,
                        'lift_block_ci': interval, 'folds': fold_rows})
    return summary


def evaluate_horizon(h, out, folds, cfg, clock, price, funding, end):
    with np.load(out / f'h{h}.npz') as f:
        data = {k: f[k] for k in f.files}
    times, fold_idx, mature, payoff = (data[k] for k in ('time', 'fold', 'mature', 'payoff'))
    valid = (fold_idx >= 2) & (times + h + 1 <= end)
    lo = timestamp(folds[2]['validation_start'])
    periods = [(f['fold_id'], datetime.fromisoformat(f['validation_start']),
                min(datetime.fromisoformat(f['validation_end']), datetime.fromisoformat(cfg['financial_end'])))
               for f in folds[2:]]
    pc = PolicyConfig(**cfg['profiles'][1], fee_rate=cfg['fee'], slippage=cfg['slippage'])
    results = {}
    for name in MODELS:
        scores = data[name]
        coverage = compare_coverage(times, fold_idx, mature, payoff, scores)
        selected_scores = scores[valid]
        result = {'coverage': coverage}
        for cost, config in [('base', pc), ('stress', replace(pc, slippage=cfg['stress']))]:
            extra = 2 * (config.slippage - cfg['slippage'])
            pred = {'time': times[valid], 'long': selected_scores[:, 0] - extra,
                    'short': selected_scores[:, 1] - extra, 'risk': data['risk'][valid], 'sigma': data['sigma'][valid]}
            account = replay(clock, price, pred, funding, config, lo, end, horizon=h)
            result[cost] = dict(account['summary'], folds=marked_periods(account['curve'], periods))
        results[name] = result
        note(f'Multi-range h{h} {name}: base={result["base"]["net_pnl"]:.2f}, stress={result["stress"]["net_pnl"]:.2f} USDT.')
    return results


def run(workspace, output):
    cfg, folds, times, pred, all_times, x, ix, context, clock, price, end, fold_idx, hashes = load_inputs(workspace)
    funding, _ = funding_history(cfg)
    output.mkdir(parents=True, exist_ok=False)
    write(output / 'manifest.json', {'inputs': hashes, 'code_sha256': sha(Path(__file__)),
          'horizons': HORIZONS, 'range_features': CONTEXT, 'rolling_days': ROLLING_DAYS,
          'stack': 'prior out-of-fold V3 scores, Ridge alpha=100, separate 2-side target per horizon',
          'model_evaluation': 'folds 3–9 for common stack and score-threshold history',
          'target_coverage': COVERAGE, 'actor': 'same finite barrier actor; balanced',
          'oos': 'SEALED_NOT_EVALUATED', 'market_downloads': 0})
    note(f'Bước 18 — backtest nhiều range h60/h240/h1440, expanding/rolling và lớp gộp range. Output `{output}`.')
    for j, h in enumerate(HORIZONS):
        receipts = fit_horizon(h, j, folds, times, pred, all_times, x, ix, context, clock, price,
                               fold_idx, end, funding, cfg, output)
        write(output / f'h{h}-fit.json', receipts)
        write(output / f'h{h}-results.json', evaluate_horizon(h, output, folds, cfg, clock, price, funding, end))
    note(f'Bước 19 — hoàn tất so sánh predictor nhiều range tại `{output}`.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, default=WORKSPACE)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    run(args.workspace, args.output)
