"""Predeclared group removal/depth experiment on frozen V4 payoff targets."""
import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path
import time

import numpy as np

from predict_engine.research_multiframe_v3.common import CONFIG, read, write, sha, minute
from predict_engine.research_multiframe_v3.targets import split_rows
from .experiment import WORKSPACE, note

VARIANTS = ('btc_only', 'no_flow', 'no_long', 'shallow')
FLOW = {'taker_imbalance', 'aggregate_flow', 'log_quote_per_min', 'log_trades_per_min',
        'log_mean_event_notional', 'largest_event_share', 'trades_per_aggregate',
        'relative_volume', 'relative_intensity'}


def feature_columns(names, group):
    keep = []
    for i, name in enumerate(names):
        asset, rest = name.split('.', 1)
        stem, window = rest.rsplit('_', 1)
        if group == 'btc_only' and asset != 'BTC':
            continue
        if group == 'no_flow' and stem in FLOW:
            continue
        if group == 'no_long' and int(window[:-1]) >= 1440:
            continue
        keep.append(i)
    return np.asarray(keep, dtype=np.int64)


def model_params(original, variant):
    return dict(original, max_depth=3) if variant == 'shallow' else dict(original)


def fit_all(workspace, output):
    from .training import train_logged, predict, return_calibration, mapping_variants, forecast_metrics

    base = workspace / 'outputs/predict-engine-v4-local/run-02'
    cache = workspace / 'work/multiframe-model-v3'
    source_manifest = read(base / 'manifest.json')
    for name, digest in source_manifest['inputs'].items():
        if sha(Path(name)) != digest:
            raise ValueError('frozen input changed')
    cfg = read(CONFIG)
    t = np.load(cache / 'times.npy')
    x = np.load(cache / 'static.npy', mmap_mode='r')
    target = np.load(base / 'target-audit.npz')
    assert np.array_equal(t, target['time'])
    names = read(workspace / 'outputs/multiframe-model-v3/feature-inventory.json')['static']['features']
    groups = {v: feature_columns(names, 'full' if v == 'shallow' else v) for v in ('full',) + VARIANTS}
    protocol = {
        'inputs': {str(base / 'manifest.json'): sha(base / 'manifest.json'),
                   str(base / 'target-audit.npz'): sha(base / 'target-audit.npz')},
        'code': sha(Path(__file__)), 'training_code': sha(Path(__file__).with_name('training.py')),
        'variants': {v: {'columns': ix.tolist(), 'names': [names[i] for i in ix],
                         'params': model_params(cfg['xgboost'], v)} for v, ix in groups.items()},
        'target': 'same run-02 LONG/SHORT barrier net payoff h60',
        'risk': 'same run-02 XGBoost60 OOF risk', 'mappings': ['raw', 'calibrated'],
        'profiles': ['conservative', 'balanced'], 'folds': 9, 'purge_minutes': 1441,
        'sampling': 'unchanged five-minute decisions', 'TP_SL': [1.5, 1.],
        'oos': 'SEALED_NOT_EVALUATED', 'market_downloads': 0,
        'full_control': str(base), 'checkpoint_commit': '4a967b2f54bf59b5b9f2b23df27526c85d26e892'}
    fingerprint = hashlib.sha256(json.dumps(protocol, sort_keys=True).encode()).hexdigest()
    output.mkdir(parents=True, exist_ok=True)
    manifest = output / 'manifest.json'
    if manifest.exists() and read(manifest)['fingerprint'] != fingerprint:
        raise ValueError('ablation producer changed; use new output')
    write(manifest, dict(protocol, fingerprint=fingerprint))
    note('Ablation: feature counts ' + ', '.join(f'{v}={len(ix)}' for v, ix in groups.items())
         + '; 72 new heads, full control reused; no market download.')
    folds = read(Path(cfg['phase4']) / 'fold-manifest.json')['folds']
    for variant in VARIANTS:
        selected = groups[variant]
        xx = np.ascontiguousarray(x[:, selected])
        params = model_params(cfg['xgboost'], variant)
        for k, fold in enumerate(folds, 1):
            tm = lambda value: minute(datetime.fromisoformat(value))
            split = split_rows(t, tm(fold['train_start']), tm(fold['train_end']),
                               [(tm(a), tm(b)) for a, b in fold['prior_embargo_windows']])
            for j, side in enumerate(('long', 'short')):
                name = 'barrier_' + side
                folder = output / 'variants' / variant / 'models' / f'{name}-fold{k:02d}'
                folder.mkdir(parents=True, exist_ok=True)
                receipt = folder / 'metrics.json'
                if receipt.exists():
                    record = read(receipt)
                    if record['fingerprint'] != fingerprint or sha(folder / 'oof.npz') != record['oof_sha256']:
                        raise ValueError('ablation checkpoint mismatch')
                    continue
                started = time.perf_counter()
                control = np.load(base / 'models' / f'{name}-fold{k:02d}' / 'oof.npz')
                valid = np.searchsorted(t, control['time'])
                assert np.array_equal(t[valid], control['time'])
                y = target['payoff'][:, j]
                outer, inner, tail = [rows[np.isfinite(y[rows])] for rows in split]
                mdl, inner_tr, curves = train_logged(xx, y, inner, tail, params)
                cal = return_calibration(predict(mdl, xx[tail], inner_tr), y[tail])
                del mdl
                mdl, tr, _ = train_logged(xx, y, outer, None, params, inner_tr['rounds'])
                raw = predict(mdl, xx[valid], tr)
                mdl.save_model(folder / 'mean.ubj')
                del mdl
                mapped = mapping_variants(raw, cal)
                mature = control['mature']
                metrics = {m: forecast_metrics(y[valid][mature], mapped[m][mature], float(y[inner].mean()))
                           for m in ('raw', 'calibrated')}
                np.savez_compressed(folder / 'oof.npz', time=t[valid], actual=y[valid],
                                    mature=mature, risk=control['risk'], sigma=control['sigma'], **mapped)
                record = {'fingerprint': fingerprint, 'variant': variant, 'name': name, 'fold': k,
                          'train_cutoff': fold['train_end'], 'fold_id': fold['fold_id'],
                          'rows': [len(outer), len(inner), len(tail)],
                          'columns': selected.tolist(), 'column_names': [names[i] for i in selected],
                          'params': params, 'inner': {'transform': inner_tr, 'calibration': cal},
                          'outer_transform': tr, 'curves': curves, 'metrics': metrics,
                          'seconds': time.perf_counter() - started,
                          'model_sha256': sha(folder / 'mean.ubj'), 'oof_sha256': sha(folder / 'oof.npz')}
                write(receipt, record)
                note(f'Ablation `{variant}` {side} fold{k}/9: rounds={tr["rounds"]}, '
                     f'raw skill_prior={metrics["raw"]["skill_prior"]:.3%}; {record["seconds"]:.1f}s.')
        del xx
    write(output / 'progress.json', {'stage': 'training_complete', 'complete': True, 'new_heads': 72})
    note(f'Ablation training complete: 72 heads; output `{output}`; next capital evaluation.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--workspace', type=Path, default=WORKSPACE)
    parser.add_argument('--output', type=Path, default=WORKSPACE / 'outputs/predict-engine-v4-ablation/run-01')
    args = parser.parse_args()
    fit_all(args.workspace, args.output)
