"""Offline h60 two-part payoff model over the frozen V4 barrier labels."""
import argparse
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import numpy as np
from scipy.optimize import minimize
from scipy.special import expit, logit
import xgboost as xgb

from predict_engine.research_actions_v2.contracts import PolicyConfig
from predict_engine.research_actions_v2.experiment import _local_months
from predict_engine.research_multiframe_v3.common import CONFIG, minute, read, sha, write
from predict_engine.research_multiframe_v3.targets import split_rows
from .ablation_evaluate import opportunity_metrics
from .barrier import replay
from .evaluate import assembled, marked_periods
from .experiment import WORKSPACE, funding_history, note
from .training import predict, train_logged


SIDES = ('long', 'short')
PROBABILITY_BINS = np.array([0., .1, .2, .3, .4, .5, .6, .7, .8, .9, 1.])


def expected_net(probability, win, loss):
    """Loss is the nonnegative magnitude conditional on payoff <= 0."""
    return probability * win - (1 - probability) * loss


def fit_calibration(margin, won):
    margin = np.asarray(margin, dtype=np.float64)
    prior = np.clip(won.mean(), 1e-6, 1 - 1e-6)
    if np.ptp(margin) < 1e-7 or not 0 < won.mean() < 1:
        return np.array([logit(prior), 0.])

    def objective(coef):
        score = coef[0] + coef[1] * margin
        error = expit(score) - won
        value = np.mean(np.logaddexp(0, score) - won * score) + .001 * coef[1] ** 2
        gradient = [error.mean(), np.mean(error * margin) + .002 * coef[1]]
        return value, np.asarray(gradient)

    fitted = minimize(objective, [logit(prior), 0.], jac=True, method='L-BFGS-B',
                      bounds=[(None, None), (0., None)])
    if not fitted.success:
        raise ValueError(f'probability calibration failed: {fitted.message}')
    return fitted.x


def probability_metrics(p, won):
    p = np.clip(p, 1e-7, 1 - 1e-7)
    return {'n': len(won), 'brier': float(np.mean((p - won) ** 2)),
            'log_loss': float(-np.mean(np.where(won, np.log(p), np.log1p(-p)))),
            'mean_probability': float(p.mean()), 'win_rate': float(won.mean())}


def reliability(probability, actual):
    group = np.searchsorted(PROBABILITY_BINS[1:-1], probability, side='right')
    return [{'low': float(PROBABILITY_BINS[i]), 'high': float(PROBABILITY_BINS[i + 1]),
             'n': int(keep.sum()), 'mean_probability': float(probability[keep].mean()),
             'win_rate': float(np.mean(actual[keep] > 0)), 'mean_net': float(actual[keep].mean())}
            for i in range(len(PROBABILITY_BINS) - 1) if (keep := group == i).any()]


def entry_reliability(prediction, actual, mature, probability, extra):
    rows = np.flatnonzero(mature)
    sides = prediction[rows].argmax(axis=1)
    net = prediction[rows, sides] - extra
    selected = net > 0
    records = []
    for low, high in ((0., .0001), (.0001, .0005), (.0005, np.inf)):
        keep = selected & (net > low) & (net <= high)
        if keep.any():
            payoff = actual[rows[keep], sides[keep]]
            p = probability[rows[keep], sides[keep]]
            records.append({'lower_net': low, 'upper_net': high if np.isfinite(high) else None,
                            'n': int(keep.sum()), 'predicted_net': float(net[keep].mean()),
                            'realized_base_net': float(payoff.mean()),
                            'probability': float(p.mean()), 'realized_base_win_rate': float((payoff > 0).mean())})
    return records


def fit_side(x, y, fit, tail, valid, params, folder):
    won = y > 0
    if len(np.unique(won[fit])) != 2 or len(np.unique(won[tail])) != 2:
        raise ValueError('both payoff outcomes are required in train and calibration tail')
    args = dict(params, objective='binary:logistic', eval_metric='logloss')
    matrix_args = {k: args[k] for k in ('max_bin', 'nthread')}
    train = xgb.QuantileDMatrix(x[fit], won[fit], **matrix_args)
    validation = xgb.QuantileDMatrix(x[tail], won[tail], ref=train, **matrix_args)
    model = xgb.train(args, train, 800, evals=[(validation, 'tail')],
                      early_stopping_rounds=18, verbose_eval=False)
    rounds = model.best_iteration + 1
    model = model[:rounds]
    model.set_param({'device': 'cpu', 'nthread': 1})
    coef = fit_calibration(model.inplace_predict(x[tail], predict_type='margin'), won[tail])
    margin = model.inplace_predict(x[valid], predict_type='margin')
    model.save_model(folder / 'probability.ubj')
    prior = float(won[fit].mean())
    fitted_amounts, constant_amounts, transforms = [], [], {}
    for name, condition, signed in [('win', won, y), ('loss', ~won, -y)]:
        eligible = fit[condition[fit]]
        model, transform, _ = train_logged(x, signed, eligible, tail[condition[tail]], params)
        fitted = predict(model, x[valid], transform)
        fitted_amounts.append(np.maximum(0., fitted))
        constant_amounts.append(float(signed[eligible].mean()))
        model.save_model(folder / f'{name}.ubj')
        restored = xgb.Booster(params={'device': 'cpu', 'nthread': 1},
                               model_file=folder / f'{name}.ubj')
        np.testing.assert_array_equal(fitted, predict(restored, x[valid], transform))
        transforms[name] = transform
    raw, calibrated = expit(margin), expit(coef[0] + coef[1] * margin)
    reload = xgb.Booster(params={'device': 'cpu', 'nthread': 1}, model_file=folder / 'probability.ubj')
    np.testing.assert_array_equal(margin, reload.inplace_predict(x[valid], predict_type='margin'))
    arrays = {'prob_raw': raw, 'prob_calibrated': calibrated, 'prob_prior': np.full(len(valid), prior),
              'prior': np.full(len(valid), expected_net(prior, *constant_amounts)),
              'raw_fixed': expected_net(raw, *constant_amounts),
              'calibrated_fixed': expected_net(calibrated, *constant_amounts),
              'calibrated_conditional': expected_net(calibrated, *fitted_amounts),
              'win_amount': fitted_amounts[0], 'loss_amount': fitted_amounts[1]}
    return arrays, {'rounds': rounds, 'calibration': coef.tolist(), 'amount_transforms': transforms,
                    'constant_amounts': constant_amounts}


def fit_folds(workspace, base, output, folds, cfg):
    cache = workspace / 'work/multiframe-model-v3'
    t = np.load(cache / 'times.npy')
    x = np.load(cache / 'static.npy', mmap_mode='r')
    with np.load(base / 'target-audit.npz') as targets, np.load(cache / 'labels.npz') as labels:
        np.testing.assert_array_equal(t, targets['time'])
        payoff, exit_time, risk_target = targets['payoff'], targets['end'], labels['r'][:, 0]
    for k, fold in enumerate(folds, 1):
        cutoff = minute(datetime.fromisoformat(fold['train_end']))
        start = minute(datetime.fromisoformat(fold['train_start']))
        embargo = [(minute(datetime.fromisoformat(a)), minute(datetime.fromisoformat(b)))
                   for a, b in fold['prior_embargo_windows']]
        _, fit, tail = split_rows(t, start, cutoff, embargo)
        for j, side in enumerate(SIDES):
            name = f'barrier_{side}-fold{k:02d}'
            source = base / 'models' / name
            if sha(source / 'oof.npz') != read(source / 'metrics.json')['oof_sha256']:
                raise ValueError(f'control forecast changed: {name}')
            with np.load(source / 'oof.npz') as data:
                control = {key: data[key] for key in data.files}
            valid = np.searchsorted(t, control['time'])
            y = payoff[:, j]
            np.testing.assert_array_equal(t[valid], control['time'])
            np.testing.assert_array_equal(y[valid], control['actual'])
            good = np.isfinite(y) & np.isfinite(risk_target)
            train, calibration = fit[good[fit]], tail[good[tail]]
            if (np.any(exit_time[train, j] >= cutoff - 14 * 1440)
                    or np.any(exit_time[calibration, j] >= cutoff) or t[valid[0]] < cutoff):
                raise ValueError(f'noncausal train/validation split: {name}')
            folder = output / 'models' / name
            folder.mkdir(parents=True)
            arrays, receipt = fit_side(x, y, train, calibration, valid, cfg['xgboost'], folder)
            mature = control['mature']
            metrics = {m: probability_metrics(arrays[f'prob_{m}'][mature], y[valid][mature] > 0)
                       for m in ('prior', 'raw', 'calibrated')}
            np.savez_compressed(folder / 'oof.npz', **control, **arrays)
            write(folder / 'metrics.json', dict(receipt, metrics=metrics, fold=fold['fold_id'], side=side,
                  rows={'fit': len(train), 'tail': len(calibration)},
                  oof_sha256=sha(folder / 'oof.npz'),
                  models={p.name: sha(p) for p in folder.glob('*.ubj')}))
        note(f'Payoff probability h60: fold {k}/{len(folds)} đã fit, hiệu chỉnh và kiểm tra reload 6 heads.')


def evaluate(workspace, base, output, folds, cfg):
    original = read(base / 'results.json')
    start, end = (datetime.fromisoformat(original[k]) for k in ('start', 'end'))
    lo, hi = minute(start), minute(end)
    with np.load(workspace / 'work/multiframe-model-v3/prices.npz') as data:
        use = (data['time'] >= lo) & (data['time'] <= hi)
        clock, prices = data['time'][use], data['price'][use]
    funds, _ = funding_history(cfg)
    periods = [(f['fold_id'], datetime.fromisoformat(f['validation_start']),
                min(end, datetime.fromisoformat(f['validation_end']))) for f in folds]
    left, right = (assembled(output, f'barrier_{s}') for s in SIDES)
    for key in ('time', 'risk', 'sigma'):
        np.testing.assert_array_equal(left[key], right[key])
    actual = np.column_stack([left['actual'], right['actual']])
    mature = left['mature'] & right['mature']
    probabilities = {}
    for side, data in zip(SIDES, (left, right)):
        target = data['actual'][data['mature']]
        probabilities[side] = {m: {**probability_metrics(data[f'prob_{m}'][data['mature']], target > 0),
                                   'reliability': reliability(data[f'prob_{m}'][data['mature']], target)}
                               for m in ('prior', 'raw', 'calibrated')}

    trials, opportunities = [], {}
    mappings = ('prior', 'raw_fixed', 'calibrated_fixed', 'calibrated_conditional', 'calibrated')
    for mapping in mappings:
        prediction = np.column_stack([left[mapping], right[mapping]])
        opportunities[mapping] = opportunity_metrics(prediction, actual, mature)
        if mapping != 'calibrated':
            probability_key = 'prob_' + mapping.split('_')[0]
            probability = np.column_stack([left[probability_key], right[probability_key]])
            for cost, extra in [('base', 0.), ('stress', 2 * (cfg['stress'] - cfg['slippage']))]:
                opportunities[mapping][f'entry_{cost}'] = entry_reliability(
                    prediction, actual, mature, probability, extra)
        for profile in cfg['profiles'][:2]:
            config = PolicyConfig(**profile, fee_rate=cfg['fee'], slippage=cfg['slippage'])
            key = f'{mapping}-{profile["name"]}'
            row = {'id': key}
            for cost, pc in [('baseline', config), ('stress', replace(config, slippage=cfg['stress']))]:
                extra = 2 * (pc.slippage - cfg['slippage'])
                pred = {'time': left['time'], 'long': prediction[:, 0] - extra,
                        'short': prediction[:, 1] - extra, 'risk': left['risk'], 'sigma': left['sigma']}
                result = replay(clock, prices, pred, funds, pc, lo, hi)
                row[cost] = result['summary']
                row[cost]['folds'] = marked_periods(result['curve'], periods)
                row[cost]['months'] = marked_periods(result['curve'], _local_months(start, end))
                if mapping == 'calibrated':
                    control_id = f'barrier_payoff-calibrated-finite_barrier-{profile["name"]}'
                    control = next(r for r in original['trials'] if r['id'] == control_id)
                    if abs(row[cost]['net_pnl'] - control[cost]['net_pnl']) >= 1e-7:
                        raise ValueError(f'control replay diverged: {key}/{cost}')
                write(output / 'accounts' / f'{key}-{cost}.json', result['trades'])
            trials.append(row)
            note(f'Payoff probability replay {key}: base={row["baseline"]["net_pnl"]:.4f}, '
                 f'stress={row["stress"]["net_pnl"]:.4f}, lệnh={row["baseline"]["trade_count"]}.')
    write(output / 'results.json', {'start': start, 'end': end, 'probabilities': probabilities,
          'opportunities': opportunities, 'trials': trials, 'oos': 'SEALED_NOT_EVALUATED'})


def run(workspace, output):
    base = workspace / 'outputs/predict-engine-v4-local/run-02'
    cfg = read(CONFIG)
    frozen = read(base / 'manifest.json')['inputs']
    for name, digest in frozen.items():
        # The writable project copy carries the same configuration bytes.
        path = CONFIG if Path(name).name == CONFIG.name else Path(name)
        if sha(path) != digest:
            raise ValueError(f'frozen input changed: {path}')
    folds = read(Path(cfg['phase4']) / 'fold-manifest.json')['folds']
    output.mkdir(parents=True, exist_ok=False)
    write(output / 'manifest.json', {'inputs': frozen, 'source': str(base),
          'target_sha256': sha(base / 'target-audit.npz'), 'code_sha256': sha(Path(__file__)),
          'horizon': 60, 'folds': len(folds), 'features': 404, 'sides': list(SIDES),
          'fit': 'V3 purged inner fit; frozen model scored on outer validation; no outer refit',
          'calibration': 'monotone Platt mapping on inner tail; also used for round selection',
          'threshold': 'positive expected net payoff; existing account sizing and costs',
          'oos': 'SEALED_NOT_EVALUATED', 'market_downloads': 0})
    note(f'Bước 14 — bắt đầu thử xác suất có lời h60 và độ lớn payoff theo side. Output `{output}`.')
    fit_folds(workspace, base, output, folds, cfg)
    evaluate(workspace, base, output, folds, cfg)
    note(f'Bước 15 — hoàn tất payoff probability và replay base/stress. Kết quả `{output / "results.json"}`.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, default=WORKSPACE)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    run(args.workspace, args.output)
