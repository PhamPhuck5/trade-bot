"""Logged inner selection and outer refit, in train-standardized target units."""
import numpy as np
import xgboost as xgb


def train_logged(x, target, fit, tail, params, rounds=800, patience=18):
    mean = float(target[fit].mean())
    sd = max(float(target[fit].std()), 1e-7)
    args = dict(params, objective='reg:squarederror', eval_metric='rmse')
    dm = xgb.QuantileDMatrix(x[fit], (target[fit] - mean) / sd,
                            max_bin=args['max_bin'], nthread=args['nthread'])
    ev = []
    if tail is not None:
        dt = xgb.QuantileDMatrix(x[tail], (target[tail] - mean) / sd,
                                max_bin=args['max_bin'], nthread=args['nthread'], ref=dm)
        ev = [(dm, 'train'), (dt, 'tail')]
    curves = {}
    model = xgb.train(args, dm, rounds, evals=ev, evals_result=curves,
                      early_stopping_rounds=patience if ev else None, verbose_eval=False)
    best = model.best_iteration + 1 if ev else rounds
    if ev:
        model = model[:best]
    model.set_param({'device': 'cpu', 'nthread': 1})
    return model, {'mean': mean, 'sd': sd, 'rounds': int(best)}, curves


def predict(model, x, transform):
    return model.inplace_predict(x) * transform['sd'] + transform['mean']


def return_calibration(raw, target):
    good = np.isfinite(raw) & np.isfinite(target)
    a, y = raw[good], target[good]
    slope = float(np.clip(np.mean((a - a.mean()) * (y - y.mean()))
                          / max(float(np.var(a)), 1e-14), 0., 1.))
    return {'slope': slope, 'offset': float(y.mean() - slope * a.mean())}


def mapping_variants(raw, cal):
    return {'raw': raw, 'calibrated': raw * cal['slope'] + cal['offset'],
            'shrunk_zero': raw * cal['slope']}


def forecast_metrics(actual, predicted, prior):
    good = np.isfinite(actual) & np.isfinite(predicted)
    y, p = actual[good], predicted[good]
    mse, zero = float(np.mean((p - y) ** 2)), float(np.mean(y ** 2))
    prior_mse = float(np.mean((prior - y) ** 2))
    corr = float(np.corrcoef(y, p)[0, 1]) if np.ptp(p) > 1e-12 else 0.
    return {'n': len(y), 'mse': mse, 'mse_zero': zero,
            'skill_zero': 1 - mse / zero if zero else 0.,
            'skill_prior': 1 - mse / prior_mse if prior_mse else 0.,
            'ic': corr, 'mean_prediction': float(p.mean()),
            'std_prediction': float(p.std()), 'mean_actual': float(y.mean()),
            'std_actual': float(y.std()), 'prior': float(prior)}
