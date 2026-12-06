"""Offline experiments over immutable V3 caches; no ingestion or OOS scan."""
import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path
import time
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow.parquet as pq

from predict_engine.research_multiframe_v3.common import CONFIG, read, write, sha, minute
from predict_engine.research_multiframe_v3.targets import split_rows
from .targets import trailing_scale, barrier_targets
from .training import train_logged, predict, return_calibration, mapping_variants, forecast_metrics

WORKSPACE = Path('C:/Users/ADMIN/Documents/Codex/2026-12-05/referenced-chatgpt-conversation-this-is-an')
REPO = Path(__file__).resolve().parents[4]
LOG = REPO / 'PREDICT_ENGINE_V4_CHANGELOG.md'
NAMES = ('endpoint', 'normalized', 'barrier_long', 'barrier_short')


def note(message):
    stamp = datetime.now(ZoneInfo('Asia/Ho_Chi_Minh')).isoformat(timespec='seconds')
    with LOG.open('a', encoding='utf-8') as f:
        f.write(f'\n- [{stamp}] {message}\n')
    print(message, flush=True)


def funding_history(cfg):
    root = Path(cfg['historian'])
    manifest = read(root / 'manifest.json')
    payments, hashes = [], {}
    for a in manifest['artifacts']:
        p = a['partition_values']
        if (a['data_type'] != 'funding' or p.get('symbol') != 'BTCUSDT'
                or p.get('year') != 2026 or p.get('month') not in range(1, 8)):
            continue
        file = root / a['relative_path']
        digest = sha(file)
        if digest != a['sha256']:
            raise ValueError('local funding source changed')
        hashes[str(file)] = digest
        rows = pq.ParquetFile(file).read(columns=['funding_time', 'funding_rate', 'mark_price']).to_pylist()
        payments.extend((r['funding_time'].timestamp() / 60, float(r['funding_rate']), float(r['mark_price']))
                        for r in rows)
    payments.sort()
    if len({p[0] for p in payments}) != len(payments) or len(payments) != 636:
        raise ValueError('expected complete Jan-Jul funding settlements')
    return payments, hashes


def prepare(workspace, output):
    cache = workspace / 'work/multiframe-model-v3'
    old_out = workspace / 'outputs/multiframe-model-v3'
    cfg = read(CONFIG)
    seal = Path(cfg['phase4']) / 'oos-seal.json'
    if sha(seal) != cfg['seal_sha256']:
        raise ValueError('sealed OOS changed')
    output.mkdir(parents=True, exist_ok=True)
    t = np.load(cache / 'times.npy')
    x = np.load(cache / 'static.npy', mmap_mode='r')
    label = np.load(cache / 'labels.npz')
    prices = np.load(cache / 'prices.npz')
    clock, price = prices['time'], prices['price']
    end = minute(datetime.fromisoformat(cfg['financial_end']))
    if t.max() >= end:
        raise ValueError('V4 must remain inside existing development window')
    # V3 retained one extra day to mature its h1440 labels. V4 h60 stops here.
    clock, price = clock[clock <= end], price[clock <= end]
    funding, fund_hashes = funding_history(cfg)
    inputs = {str(p): sha(p) for p in [seal, CONFIG, old_out / 'results.json',
              old_out / 'fit-freeze.json', cache / 'static.npy', cache / 'times.npy',
              cache / 'labels.npz', cache / 'prices.npz',
              Path(cfg['phase4']) / 'fold-manifest.json']}
    inputs.update(fund_hashes)
    target_code = {p.name: sha(p) for p in [Path(__file__).with_name('targets.py'),
                                          Path(__file__).with_name('training.py')]}
    protocol = {'family': 'xgboost', 'horizon': 60, 'features': 404,
                'purge_minutes': 1441, 'inner_tail_days': 14,
                'tp': 1.5, 'sl': 1., 'sigma': 'trailing 60 observed VWAP log-return RSS, floor 1bp',
                'exit': 'next minute after observed hit, timeout t+61',
                'sampling': 'same V3 five-minute decisions', 'models': list(NAMES),
                'funding_clock': 'original settlement timestamp in fractional UTC minutes; never floor',
                'calibration': ['raw', 'calibrated', 'shrunk_zero'],
                'profiles': ['conservative', 'balanced'],
                'oos': 'SEALED_NOT_EVALUATED', 'market_downloads': 0,
                'xgboost_params': cfg['xgboost'], 'max_rounds': 800, 'patience': 18}
    provenance = {'inputs': inputs, 'target_training_code': target_code, 'protocol': protocol}
    digest = hashlib.sha256(json.dumps(provenance, sort_keys=True).encode()).hexdigest()
    manifest = output / 'manifest.json'
    if manifest.exists() and read(manifest)['fingerprint'] != digest:
        raise ValueError('new target/config/input needs a fresh output directory')
    write(manifest, dict(provenance, fingerprint=digest))
    sigma = trailing_scale(t, clock, price, 60)
    barrier = barrier_targets(t, clock, price, sigma, funding=funding)
    np.savez_compressed(output / 'target-audit.npz', time=t, sigma=sigma, **barrier)
    finite = np.isfinite(barrier['payoff'])
    write(output / 'target-summary.json', {
        'rows': len(t), 'static_columns': x.shape[1], 'funding_settlements': len(funding),
        'valid_sigma': int(np.isfinite(sigma).sum()),
        'barriers': [{'side': side, 'rows': int(finite[:, j].sum()),
                      'mean_net_payoff': float(np.nanmean(barrier['payoff'][:, j])),
                      'positive_fraction': float(np.mean(barrier['payoff'][finite[:, j], j] > 0)),
                      'tp_count': int(np.sum(barrier['reason'][finite[:, j], j] == 1)),
                      'sl_count': int(np.sum(barrier['reason'][finite[:, j], j] == -1)),
                      'timeout_count': int(np.sum(barrier['reason'][finite[:, j], j] == 0))}
                     for j, side in enumerate(('LONG', 'SHORT'))]})
    return cfg, t, x, label, sigma, barrier, digest


def fit_all(workspace, output):
    cfg, t, x, labels, sigma, barrier, fingerprint = prepare(workspace, output)
    cache = workspace / 'work/multiframe-model-v3'
    fold_data = read(Path(cfg['phase4']) / 'fold-manifest.json')['folds']
    models = output / 'models'
    models.mkdir(exist_ok=True)
    write(output / 'progress.json', {'stage': 'training', 'complete': False})
    note(f'V4 bắt đầu fit; output `{output}`; 404 features, 9 folds, 4 target heads; không crawl.')
    y = labels['y'][:, 0]
    for k, f in enumerate(fold_data, 1):
        tm = lambda v: minute(datetime.fromisoformat(v))
        split = split_rows(t, tm(f['train_start']), tm(f['train_end']),
                           [(tm(a), tm(b)) for a, b in f['prior_embargo_windows']])
        original = np.load(cache / f'xgboost-fold{k:02d}-h60.npz')
        idx = np.searchsorted(t, original['time'])
        assert np.array_equal(t[idx], original['time'])
        valid = idx
        for name in NAMES:
            path = models / f'{name}-fold{k:02d}'
            path.mkdir(exist_ok=True)
            receipt = path / 'metrics.json'
            if receipt.exists():
                if read(receipt)['fingerprint'] != fingerprint:
                    raise ValueError('checkpoint provenance differs')
                continue
            started = time.perf_counter()
            target = y / sigma if name == 'normalized' else y
            actual = y
            if name.startswith('barrier_'):
                j = 0 if name.endswith('long') else 1
                target = barrier['payoff'][:, j]
                actual = target
            eligible = np.isfinite(target) & np.isfinite(labels['r'][:, 0])
            outer, inner, tail = [rows[eligible[rows]] for rows in split]
            mdl, inner_tr, curves = train_logged(x, target, inner, tail, cfg['xgboost'])
            raw_tail = predict(mdl, x[tail], inner_tr)
            if name == 'normalized':
                raw_tail *= sigma[tail]
            cal = return_calibration(raw_tail, actual[tail])
            inner_info = {'transform': inner_tr, 'calibration': cal,
                          'target_train_mean': float(target[inner].mean()),
                          'tail_zero_rmse_standardized': float(np.sqrt(np.mean(((0 - inner_tr['mean']) / inner_tr['sd']
                                                           - (target[tail] - inner_tr['mean']) / inner_tr['sd']) ** 2))),
                          'tail_prior_rmse_standardized': float(np.sqrt(np.mean(((target[tail] - inner_tr['mean']) / inner_tr['sd']) ** 2)))}
            del mdl
            mdl, tr, _ = train_logged(x, target, outer, None, cfg['xgboost'], inner_tr['rounds'])
            raw = predict(mdl, x[valid], tr)
            if name == 'normalized':
                raw *= sigma[valid]
            mdl.save_model(path / 'mean.ubj')
            del mdl
            predictions = mapping_variants(raw, cal)
            matured = (t[valid] + 61 < min(tm(f['validation_end']), tm(cfg['financial_end']))) & np.isfinite(actual[valid])
            prior = float(actual[inner].mean())
            stats = {n: forecast_metrics(actual[valid][matured], p[matured], prior)
                     for n, p in predictions.items()}
            parity = None
            if name == 'endpoint':
                mapped = predictions['calibrated']
                parity = float(np.max(np.abs(mapped - original['pred'][:, 0])))
            np.savez_compressed(path / 'oof.npz', time=t[valid], actual=actual[valid],
                                mature=matured, risk=original['pred'][:, 1],
                                sigma=sigma[valid], **predictions)
            record = {'fingerprint': fingerprint, 'fold': k, 'name': name,
                      'fold_id': f['fold_id'], 'train_cutoff': f['train_end'],
                      'rows': [len(outer), len(inner), len(tail)],
                      'last_outer_label_max_end': int(t[outer].max() + 61),
                      'inner': inner_info, 'outer_transform': tr, 'curves': curves,
                      'metrics': stats, 'seconds': time.perf_counter() - started,
                      'v3_calibrated_max_abs_error': parity,
                      'oof_sha256': sha(path / 'oof.npz'),
                      'model_sha256': sha(path / 'mean.ubj')}
            write(receipt, record)
            note(f'Fit `{name}` fold {k}/9: rounds={tr["rounds"]}, slope={cal["slope"]:.4g}, '
                 f'raw skill0={stats["raw"]["skill_zero"]:.3%}, cal skill0={stats["calibrated"]["skill_zero"]:.3%}; '
                 f'{record["seconds"]:.1f}s; receipt `{receipt}`.')
    write(output / 'progress.json', {'stage': 'training_complete', 'complete': True,
                                    'models': len(list(models.glob('*/metrics.json')))})
    note('Đã xong 36 return/payoff heads V4; chưa kết luận PnL trước khi replay tài khoản.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--workspace', type=Path, default=WORKSPACE)
    parser.add_argument('--output', type=Path, default=WORKSPACE / 'outputs/predict-engine-v4-local/run-02')
    args = parser.parse_args()
    fit_all(args.workspace, args.output)
