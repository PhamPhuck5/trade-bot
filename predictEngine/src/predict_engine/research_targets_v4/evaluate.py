"""Controlled capital replays for V4; every new policy is labelled research."""
import argparse
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import numpy as np

from predict_engine.research_actions_v2.contracts import Forecast, FundingPayment, MarketBar, PolicyConfig
from predict_engine.research_actions_v2.experiment import _window, _summary, _local_months
from predict_engine.research_multiframe_v3.common import CONFIG, read, write, sha, minute, utc
from .experiment import WORKSPACE, note, funding_history
from .barrier import replay


def assembled(output, name):
    chunks = []
    for folder in sorted((output / 'models').glob(name + '-fold*')):
        meta = read(folder / 'metrics.json')
        if sha(folder / 'oof.npz') != meta['oof_sha256']:
            raise ValueError('OOF checksum changed')
        with np.load(folder / 'oof.npz') as a:
            chunks.append({key: a[key] for key in a.files})
    if len(chunks) != 9:
        raise ValueError('expected nine complete folds')
    result = {key: np.concatenate([a[key] for a in chunks]) for key in chunks[0]}
    if np.any(np.diff(result['time']) != 5):
        raise ValueError('OOF decision clock differs')
    return result


def marked_periods(curve, periods):
    rows = []
    for name, left, right in periods:
        before = np.searchsorted(curve[:, 0], minute(left)) - 1
        last = np.searchsorted(curve[:, 0], minute(right)) - 1
        if minute(right) == int(curve[-1, 0]):
            last = len(curve) - 1
        a = curve[before, 1] if before >= 0 else 1000.
        b = curve[last, 1]
        rows.append({'period': name, 'start_equity': float(a), 'end_equity': float(b),
                     'net_pnl': float(b - a)})
    return rows


def run(workspace, output):
    cfg = read(CONFIG)
    for path, digest in read(output / 'manifest.json')['inputs'].items():
        if sha(Path(path)) != digest:
            raise ValueError('immutable input changed')
    source = workspace / 'outputs/multiframe-model-v3'
    old = read(source / 'results.json')
    start, end = (datetime.fromisoformat(old[k]) for k in ('financial_start', 'financial_end'))
    lo, hi = minute(start), minute(end)
    p = np.load(workspace / 'work/multiframe-model-v3/prices.npz')
    keep = (p['time'] >= lo) & (p['time'] <= hi)
    clock, prices = p['time'][keep], p['price'][keep]
    bars = [MarketBar(utc(t), utc(t), float(px)) for t, px in zip(clock, prices)]
    funds, _ = funding_history(cfg)
    payments = [FundingPayment(datetime.fromtimestamp(t * 60, UTC), rate, mark)
                for t, rate, mark in funds if lo <= t < hi]
    months = _local_months(start, end)
    folds = [(f['fold_id'], datetime.fromisoformat(f['validation_start']),
              min(end, datetime.fromisoformat(f['validation_end'])))
             for f in read(Path(cfg['phase4']) / 'fold-manifest.json')['folds']]
    series = {name: assembled(output, name) for name in ('endpoint', 'normalized', 'barrier_long', 'barrier_short')}
    cases = []
    for name in ('endpoint', 'normalized'):
        for mapping in ('raw', 'calibrated', 'shrunk_zero'):
            for profile in cfg['profiles'][:2]:
                cases.append((name, mapping, profile, 'v2_actor'))
    for name in ('endpoint', 'barrier_payoff'):
        for mapping in ('raw', 'calibrated', 'shrunk_zero'):
            for profile in cfg['profiles'][:2]:
                cases.append((name, mapping, profile, 'finite_barrier'))
    unit = output / 'accounts'
    unit.mkdir(exist_ok=True)
    producer = {name: sha(Path(__file__).with_name(name + '.py'))
                for name in ('evaluate', 'barrier')}
    producer['fit_manifest'] = sha(output / 'manifest.json')
    write(output / 'evaluation-producer.json', producer)
    write(output / 'evaluation-protocol.json', {
        'cases': [{'target': n, 'mapping': m, 'profile': p['name'], 'actor': a} for n, m, p, a in cases],
        'barrier_sizing': 'argmax LONG/SHORT expected net; x=min(vol/DD cap, net/(lambda*risk^2)); no fixed 25%',
        'finite_endpoint_control': 'signed endpoint return minus 2*(fee+slip), same finite barrier actor; proxy not barrier-trained payoff',
        'stress': 'same fitted models; net forecast subtracts 2*extra_slip for finite actor; actual ledger exact; V2 actor reoptimizes costs',
        'comparison_limits': 'finite actor changes holding/sizing semantics; compare its endpoint control before attributing effects to labels',
        'monthly': 'independent resets to 1000 USDT, starts flat',
        'folds': 'marked-equity contribution of continuous account, boundary event belongs to following period'})
    note(f'Bắt đầu {len(cases)} account cases, base/stress và 4 tháng reset, dùng ledger V2; không retrain trong evaluate.')
    for name, mapping, profile, actor in cases:
        key = f'{name}-{mapping}-{actor}-{profile["name"]}'
        receipt = unit / (key + '.json')
        if receipt.exists():
            if read(receipt).get('producer') != producer:
                raise ValueError('account checkpoint differs; use a fresh evaluation directory')
            continue
        pc = PolicyConfig(**profile, fee_rate=cfg['fee'], slippage=cfg['slippage'])
        a = series['endpoint' if name == 'barrier_payoff' else name]
        forecasts = None
        if actor == 'v2_actor':
            forecasts = [Forecast(utc(t), utc(t), float(mu), float(r), 60)
                         for t, mu, r in zip(a['time'], a[mapping], a['risk'])]

        def capital(config, left, right):
            if actor == 'v2_actor':
                rep = _window(forecasts, bars, payments, config, 1000., left, right)
                summary = _summary(rep, payments, left, right)
                curve = np.asarray([(minute(r['event_time']), r['equity'], r['exposure'] or 0.)
                                    for r in rep['equity']])
                return summary, curve, {'fills': rep['fills'], 'trades': rep['trades']}
            extra = 2 * (config.slippage - cfg['slippage'])
            if name == 'barrier_payoff':
                longs = series['barrier_long'][mapping] - extra
                shorts = series['barrier_short'][mapping] - extra
            else:
                cost = 2 * (config.fee_rate + config.slippage)
                longs, shorts = a[mapping] - cost, -a[mapping] - cost
            pred = {'time': a['time'], 'long': longs, 'short': shorts,
                    'risk': a['risk'], 'sigma': a['sigma']}
            rep = replay(clock, prices, pred, funds, config, minute(left), minute(right))
            return rep['summary'], rep['curve'], {k: rep[k] for k in ('fills', 'trades', 'decisions')}

        row = {'id': key, 'target': name, 'mapping': mapping, 'actor': actor,
               'profile': profile['name'], 'producer': producer}
        for label, conf in [('baseline', pc), ('stress', replace(pc, slippage=cfg['stress']))]:
            summary, curve, traces = capital(conf, start, end)
            assert summary['complete'] and abs(summary['reconciliation_error']) < 1e-7
            row[label] = summary
            if label == 'baseline':
                row['folds_continuous'] = marked_periods(curve, folds)
                row['months_continuous'] = marked_periods(curve, months)
                np.savez_compressed(unit / (key + '-curve.npz'), curve=curve)
                write(unit / (key + '-traces.json'), traces)
                if name == 'endpoint' and mapping == 'calibrated' and actor == 'v2_actor':
                    original = next(t for t in old['trials'] if t['id'] == f'xgboost-h60-{profile["name"]}')
                    error = abs(summary['net_pnl'] - original['baseline']['net_pnl'])
                    assert error < 1e-7, error
                    row['control_net_pnl_error'] = error
        row['months_reset'] = []
        for month, left, right in months:
            summary, _, _ = capital(pc, left, right)
            row['months_reset'].append({'period': month, **summary})
        write(receipt, row)
        note(f'Account `{key}`: net={row["baseline"]["net_pnl"]:.4f}, stress={row["stress"]["net_pnl"]:.4f}, '
             f'DD={row["baseline"]["max_drawdown_pct"]:.3f}%, trades={row["baseline"]["trade_count"]}; `{receipt}`.')
    rows = [read(unit / (f'{n}-{m}-{a}-{p["name"]}.json')) for n, m, p, a in cases]
    write(output / 'results.json', {'initial_cash': 1000., 'start': start, 'end': end,
                                   'oos': 'SEALED_NOT_EVALUATED', 'trials': rows})
    note(f'Hoàn tất {len(rows)} account cases. Results `{output / "results.json"}`. Đang phân tích, chưa chọn candidate bằng outer PnL.')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--workspace', type=Path, default=WORKSPACE)
    p.add_argument('--output', type=Path, default=WORKSPACE / 'outputs/predict-engine-v4-local/run-02')
    a = p.parse_args()
    run(a.workspace, a.output)
