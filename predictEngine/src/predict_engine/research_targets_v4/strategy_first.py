"""Offline rule baselines and a chronological meta-label filter for h60."""
import argparse
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view
from scipy.special import expit
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from predict_engine.research_actions_v2.contracts import PolicyConfig
from predict_engine.research_multiframe_v3.common import CONFIG, minute, read, sha, write
from predict_engine.research_multiframe_v3.targets import split_rows
from .barrier import replay
from .evaluate import assembled, marked_periods
from .experiment import WORKSPACE, funding_history, note
from .probability_payoff import expected_net, fit_calibration, probability_metrics


RULES = ('breakout', 'trend', 'vwap_reversion')
FEATURES = ('BTC.return_15m', 'BTC.return_60m', 'BTC.realized_vol_60m',
            'BTC.vwap_distance_60m', 'BTC.location_60m', 'BTC.taker_imbalance_15m',
            'BTC.aggregate_flow_15m', 'BTC.relative_volume_60m', 'ETH.return_60m', 'SOL.return_60m')
ENTRY_SCORE = .001


def signal_sides(times, clock, price, sigma, features):
    """Encode no signal as 0, LONG as 1, SHORT as -1 at decision time."""
    if np.any(np.diff(clock) != 1):
        raise ValueError('breakout requires a dense clock')
    idx = times - clock[0]
    signals = np.zeros((len(times), len(RULES)), dtype=np.int8)
    valid = (idx >= 60) & (idx < len(price)) & np.isfinite(sigma)
    ix = idx[valid]
    history = sliding_window_view(price, 60)
    high, low = np.max(history[ix - 60], axis=1), np.min(history[ix - 60], axis=1)
    signals[valid, 0] = (price[ix] > high).astype(np.int8) - (price[ix] < low).astype(np.int8)
    ret15, ret60, _, distance = features[:, :4].T
    trend = valid & (np.sign(ret15) == np.sign(ret60)) & (np.abs(ret60) >= sigma)
    reversion = valid & (np.abs(distance) >= sigma)
    signals[trend, 1] = np.sign(ret60[trend])
    signals[reversion, 2] = -np.sign(distance[reversion])
    return signals


def event_rows(rows, signals):
    row, rule = np.nonzero(signals[rows])
    row = rows[row]
    side = (signals[row, rule] < 0).astype(np.int8)
    return row, rule, side


def event_design(features, row, rule, side):
    return np.column_stack([features[row], np.eye(len(RULES))[rule], side])


def fit_filter(features, signals, payoff, end_time, fit, tail, test, cutoff):
    def completed_events(rows, boundary):
        row, rule, side = event_rows(rows, signals)
        payoff_at_exit = payoff[row, side]
        good = np.isfinite(payoff_at_exit)
        if np.any(end_time[row[good], side[good]] >= boundary):
            raise ValueError('strategy-first event labels cross the fit or calibration boundary')
        return row[good], rule[good], side[good], payoff_at_exit[good]

    row, rule, side, y = completed_events(fit, cutoff - 14 * 1440)
    pipeline = make_pipeline(SimpleImputer(strategy='median', keep_empty_features=True),
                             StandardScaler(), LogisticRegression(C=1., max_iter=300))
    pipeline.fit(event_design(features, row, rule, side), y > 0)
    # Magnitudes and prior are frozen per predeclared rule and side.
    win, loss, prior = (np.empty((len(RULES), 2)) for _ in range(3))
    for i in range(len(RULES)):
        for j in range(2):
            sample = y[(rule == i) & (side == j)]
            positive = sample > 0
            if not positive.any() or positive.all():
                raise ValueError(f'missing both payoff outcomes for {RULES[i]}/{j}')
            win[i, j], loss[i, j], prior[i, j] = sample[positive].mean(), -sample[~positive].mean(), positive.mean()
    cal_row, cal_rule, cal_side, cal_y = completed_events(tail, cutoff)
    margin = pipeline.decision_function(event_design(features, cal_row, cal_rule, cal_side))
    intercept, slope = fit_calibration(margin, cal_y > 0)
    row, rule, side = event_rows(test, signals)
    margin = pipeline.decision_function(event_design(features, row, rule, side))
    p = expit(intercept + slope * margin)
    return row, rule, side, p, prior[rule, side], expected_net(p, win[rule, side], loss[rule, side])


def run(workspace, output):
    base = workspace / 'outputs/predict-engine-v4-local/run-02'
    v3 = workspace / 'work/multiframe-model-v3'
    cfg = read(CONFIG)
    inputs = read(base / 'manifest.json')['inputs']
    for name, digest in inputs.items():
        path = CONFIG if Path(name).name == CONFIG.name else Path(name)
        if sha(path) != digest:
            raise ValueError(f'frozen input changed: {path}')
    targets = base / 'target-audit.npz'
    inventory = workspace / 'outputs/multiframe-model-v3/feature-inventory.json'
    names = read(inventory)['static']['features']
    features = np.load(v3 / 'static.npy', mmap_mode='r')[:, [names.index(f) for f in FEATURES]]
    with np.load(targets) as arrays:
        times, sigma, payoff, end_time = (arrays[k] for k in ('time', 'sigma', 'payoff', 'end'))
    np.testing.assert_array_equal(times, np.load(v3 / 'times.npy'))
    cost_source = read(base / 'results.json')
    start, end = [datetime.fromisoformat(cost_source[k]) for k in ('start', 'end')]
    lo, hi = minute(start), minute(end)
    with np.load(v3 / 'prices.npz') as data:
        use = data['time'] <= hi
        clock, price = data['time'][use], data['price'][use]
    signals = signal_sides(times, clock, price, sigma, features)
    folds = read(Path(cfg['phase4']) / 'fold-manifest.json')['folds']
    left, right = (assembled(base, f'barrier_{side}') for side in ('long', 'short'))
    for key in ('time', 'risk', 'sigma'):
        np.testing.assert_array_equal(left[key], right[key])
    valid = np.searchsorted(times, left['time'])
    np.testing.assert_array_equal(times[valid], left['time'])
    output.mkdir(parents=True, exist_ok=False)
    write(output / 'manifest.json', {'source': str(base), 'inputs': inputs, 'target_sha256': sha(targets),
          'inventory_sha256': sha(inventory), 'code_sha256': sha(Path(__file__)),
          'calibration_sha256': sha(Path(__file__).with_name('probability_payoff.py')),
          'rules': {'breakout': 'current minute VWAP outside prior 60 minute VWAP range',
                    'trend': '15m and 60m returns agree, |60m return| >= trailing sigma',
                    'vwap_reversion': 'against 60m VWAP distance whose magnitude >= trailing sigma'},
          'features': FEATURES, 'entry_score': ENTRY_SCORE, 'horizon': 60,
          'meta_threshold': 'expected net > 0 base, > incremental round-trip slippage stress',
          'profile': cfg['profiles'][1]['name'], 'oos': 'SEALED_NOT_EVALUATED', 'market_downloads': 0})
    note(f'Bước 16 — bắt đầu strategy-first h60: ba rule cố định và một bộ lọc meta. Output `{output}`.')
    events, periods = [], []
    for fold in folds:
        vals = [datetime.fromisoformat(fold[k]) for k in ('train_start', 'train_end', 'validation_start', 'validation_end')]
        train_start, cutoff, valid_start, valid_end = map(minute, vals)
        embargo = [(minute(datetime.fromisoformat(a)), minute(datetime.fromisoformat(b)))
                   for a, b in fold['prior_embargo_windows']]
        _, fit, tail = split_rows(times, train_start, cutoff, embargo)
        if cutoff > valid_start:
            raise ValueError('validation starts before training cutoff')
        test = valid[(times[valid] >= valid_start) & (times[valid] < valid_end)]
        events.append(fit_filter(features, signals, payoff, end_time, fit, tail, test, cutoff))
        periods.append((fold['fold_id'], vals[2], min(end, vals[3])))
    row, rule, side, p, prior, net = (np.concatenate(parts) for parts in zip(*events))
    indices = np.searchsorted(valid, row)
    actual = payoff[row, side]
    mature = np.where(side == 0, left['mature'][indices], right['mature'][indices])
    np.savez_compressed(output / 'events.npz', time=times[row], rule=rule, side=side,
                        probability=p, prior=prior, net=net, actual=actual, mature=mature)
    funds, _ = funding_history(cfg)
    pc = PolicyConfig(**cfg['profiles'][1], fee_rate=cfg['fee'], slippage=cfg['slippage'])
    results = {}
    for i, name in enumerate(RULES):
        modeled = (rule == i) & mature
        y = actual[modeled]
        group = {'probability': probability_metrics(p[modeled], y > 0),
                 'prior': probability_metrics(prior[modeled], y > 0)}
        for variant in ('rule', 'meta'):
            group[variant] = {}
            for cost, config in [('base', pc), ('stress', replace(pc, slippage=cfg['stress']))]:
                extra = 2 * (config.slippage - cfg['slippage'])
                selected = (rule == i) & ((net > extra) if variant == 'meta' else True)
                scores = np.zeros((len(valid), 2))
                scores[indices[selected], side[selected]] = ENTRY_SCORE
                preds = {'time': left['time'], 'risk': left['risk'], 'sigma': left['sigma'],
                         'long': scores[:, 0], 'short': scores[:, 1]}
                account = replay(clock, price, preds, funds, config, lo, hi)
                group[variant][cost] = dict(account['summary'], folds=marked_periods(account['curve'], periods),
                                            signals=int((selected & mature).sum()))
        results[name] = group
        note(f'Strategy-first {name}: rule {group["rule"]["base"]["net_pnl"]:.4f}, '
             f'meta {group["meta"]["base"]["net_pnl"]:.4f} USDT (base).')
    write(output / 'results.json', {'rules': results, 'oos': 'SEALED_NOT_EVALUATED'})
    note(f'Bước 17 — hoàn tất strategy-first. Kết quả `{output / "results.json"}`.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, default=WORKSPACE)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    run(args.workspace, args.output)
