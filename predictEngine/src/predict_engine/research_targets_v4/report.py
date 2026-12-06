"""Vietnamese research findings with figures, control comparisons and handoff."""
import argparse
import html
import sys
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np

from predict_engine.research_multiframe_v3.common import read, write
from .experiment import WORKSPACE, LOG, note


def table(headers, rows):
    return '| ' + ' | '.join(headers) + ' |\n| ' + ' | '.join(['---'] * len(headers)) + ' |\n' + '\n'.join(
        '| ' + ' | '.join(str(v) for v in row) + ' |' for row in rows)


def fmt(v, places=2):
    return f'{v:,.{places}f}'.replace(',', '@').replace('.', ',').replace('@', '.')


def run(workspace, output):
    results = read(output / 'results.json')
    metrics = read(output / 'prediction-summary.json')
    extended = read(output / 'extended-inner-curves.json')['records']
    trials = results['trials']
    records = [read(p) for p in sorted((output / 'models').glob('*/metrics.json'))]
    assert len(trials) == 24 and len(records) == 36
    positives = sum(t['baseline']['net_pnl'] > 1e-8 for t in trials)
    flat = sum(t['baseline']['trade_count'] == 0 for t in trials)
    control = next(t for t in trials if t['id'] == 'endpoint-calibrated-v2_actor-conservative')
    asset = output / 'figures'
    asset.mkdir(exist_ok=True)
    fig, axs = plt.subplots(1, 2, figsize=(12, 4.5))
    for ax, row in zip(axs, extended):
        for split, color in [('train', '#2563eb'), ('tail', '#ea580c')]:
            ax.plot(np.arange(1, 201), row['curves'][split]['rmse'], label=split, color=color)
        ax.axhline(row['zero_rmse'], ls=':', color='#555', label='zero baseline')
        ax.axvline(row['best_round_in_200'], ls='--', color='#777', alpha=.5)
        ax.set(title=f'Inner fold {row["fold"]}: best round {row["best_round_in_200"]}',
               xlabel='Round', ylabel='RMSE in standardized target units')
        ax.legend(fontsize=8)
    fig.tight_layout(); fig.savefig(asset / 'learning-curves.png', dpi=150); plt.close(fig)
    fig, ax = plt.subplots(figsize=(12, 9))
    labels = [t['id'].replace('conservative', 'cons').replace('balanced', 'bal') for t in trials]
    vals = [t['baseline']['net_pnl'] for t in trials]
    ax.barh(np.arange(len(trials)), vals, color=['#059669' if v > 0 else '#dc2626' if v < 0 else '#94a3b8' for v in vals])
    ax.set_yticks(np.arange(len(trials)), labels, fontsize=8)
    ax.invert_yaxis(); ax.axvline(0, color='#475569', linewidth=.8)
    ax.set(xlabel='Net PnL (USDT), initial capital 1,000', title='24 predeclared V4 research account cases')
    fig.tight_layout(); fig.savefig(asset / 'capital-comparison.png', dpi=150); plt.close(fig)
    account_table = table(['Target / mapping / actor / profile', 'Net', 'Stress', 'Max DD', 'Trades', 'Fills'],
                          [[t['id'], fmt(t['baseline']['net_pnl']), fmt(t['stress']['net_pnl']),
                            fmt(t['baseline']['max_drawdown_pct']) + '%', t['baseline']['trade_count'],
                            t['baseline']['fill_count']] for t in trials])
    pred_table = table(['Target', 'Mapping', 'Skill vs zero', 'Skill vs prior', 'Within-fold IC', 'Folds vượt prior'],
                       [[r['target'], r['mapping'], fmt(r['mse_skill_zero'] * 100, 3) + '%',
                         fmt(r['mse_skill_prior'] * 100, 3) + '%', fmt(r['weighted_within_fold_ic'], 4),
                         str(r['positive_skill_prior_folds']) + '/9'] for r in metrics['metrics']])
    monthly = table(['Account', 'Tháng 4', 'Tháng 5', 'Tháng 6', 'Tháng 7'],
                    [[t['id']] + [fmt(r['net_pnl']) for r in t['months_reset']] for t in trials])
    training = table(['Target', 'Selected rounds (fold1→9)', 'Tail best thua zero', 'Tail best thua train-prior'],
                     [[name, ', '.join(str(r['outer_transform']['rounds']) for r in records if r['name'] == name),
                       str(sum(r['best_worse_than_zero'] for r in metrics['learning'] if r['target'] == name)) + '/9',
                       str(sum(r['best_worse_than_prior'] for r in metrics['learning'] if r['target'] == name)) + '/9']
                      for name in ('endpoint', 'normalized', 'barrier_long', 'barrier_short')])
    fold_table = table(['Account', 'Các đóng góp equity theo 9 folds (USDT)'],
                      [[t['id'], '; '.join(fmt(r['net_pnl']) for r in t['folds_continuous'])] for t in trials])
    text = f'''# Predict Engine V4 — kết quả thử nghiệm local

Ngày 06/12/2026 · Run chính xác: **run-02** · Vốn giả lập **1.000 USDT/account** · Chưa commit/push.

## 1. Kết quả chính

- Đã fit 36 heads XGBoost trên chín expanding folds với 404 features giữ nguyên; bốn target là endpoint, volatility-normalized endpoint, LONG và SHORT barrier net payoff.
- Đã replay **24 account cases**, mỗi case có base, stress và bốn tháng reset. Có **{positives} case net dương**, **{flat} case không giao dịch**, còn lại âm. Không giao dịch giữ vốn không phải alpha.
- Control dự báo tái tạo V3 có max abs error **{max(r['v3_calibrated_max_abs_error'] for r in records if r['name']=='endpoint')}**; control tài khoản conservative net **{fmt(control['baseline']['net_pnl'], 6)}**, sai khác V3 **{control['control_net_pnl_error']:.3g} USDT**.
- Normalized return giảm lỗi so với target gốc, nhưng còn phải xem baseline prior, mức dự đoán có đủ bù chi phí và số giao dịch. Một dự báo gần 0 có thể giảm MSE mà không tạo cơ hội có lời.
- Barrier net payoff có skill dương so zero nhưng **cả raw LONG/SHORT vẫn kém prior từ quá khứ** trong lượt này. Không được diễn giải việc dự đoán được payoff trung bình âm thành dự đoán được cơ hội LONG/SHORT có lời.
- Hai probe inner chạy đủ 200 rounds vẫn chọn best ở round **{extended[0]['best_round_in_200']} và {extended[1]['best_round_in_200']}**. Trong hai probe này, ép train thêm làm validation loss xấu hơn; không có bằng chứng sửa bằng cách tắt early stopping.

**Các case dương chưa đạt điều kiện chọn candidate:** barrier raw/shrunk chỉ có một trade, calibrated có năm trades. Case calibrated balanced đạt +6,7601 USDT (+0,676%) nhưng đóng góp dương nằm ở fold 1, fold 5 âm, bảy folds còn lại không giao dịch. Trong cùng model, tăng slip thêm 2bp mỗi chiều làm không còn entry nào; stress PnL=0 ở đây là abstain, không phải chứng minh lời bền vững sau chi phí. Không đủ mẫu để suy ra win rate hay edge ổn định.

## 2. Phạm vi đã làm và giữ cố định

Nguồn là cache V3 local và export funding local Jan–Jul; **không crawl/backfill/download**, không đọc sealed OOS. Risk của tất cả account vẫn là OOF risk XGBoost60 cũ để tách tác động thay return/payoff head. Không thử model risk mới, TCN, Optuna hay dữ liệu Order Book/OI.

Folds, prior embargo và purge 1.441 phút giữ như V3, kể cả h60; cadence quyết định năm phút, execution marks mỗi phút. Model selection/calibration chỉ dùng inner train/tail trước cutoff. Không tuning bằng outer PnL. Development đã được nghiên cứu từ trước, nên đây là bằng chứng research, chưa phải một kiểm định độc lập mới.

Metric chỉ dùng labels hoàn tất trước cuối từng fold hoặc financial end. Nó không nhất thiết bằng metric gộp dùng maturation bound khác trong báo cáo cũ; prediction/account control mới là phép đối chiếu cùng artifact.

## 3. Định nghĩa target và cách đổi thành hành động

**Endpoint:** return VWAP(t+61)/VWAP(t+1)−1.

**Normalized:** target endpoint chia trailing 60-minute realized VWAP volatility biết tại t, floor 1bp. Chuẩn hóa train mean/std tiếp theo chỉ fit trên train. Output được nhân lại với trailing volatility của request trước calibration/actor; không nhập đơn vị normalized vào optimizer lợi suất.

**Barrier net payoff:** hai head LONG/SHORT; TP=1,5× và SL=1× trailing volatility tại decision. Entry tại t+1 với adverse slip. Barrier được quan sát trên VWAP phút đã hoàn tất; khi chạm, thoát ở VWAP phút tiếp theo với adverse slip. Timeout fill tại t+61. Không dựng thứ tự high/low intrabar. Net payoff trên executed entry notional gồm phí hai chiều, slip qua giá khớp và funding thực hiện trong [entry,exit). Label lưu end, MAE, MFE và hit reason. Tất cả đường giá tối đa phải đủ, kể cả khi barrier chạm sớm.

**Ba mapping:** raw; calibration slope/offset hiện tại; shrunk_zero chỉ giữ slope×raw, bỏ offset. Không mặc định a=0 là bug hay offset luôn xấu.

**Actor V2:** endpoint/normalized đi qua optimizer và tài khoản hiện có, sizing liên tục. Đây là phép so sánh target có giữ actor.

**Finite barrier actor:** chỉ mở khi flat và expected net tốt nhất LONG/SHORT >0; exposure=min(vol/DD cap, expected_net/(lambda×risk²)), không cố định 25%. Một episode theo barrier/timeout đã ghi, không gia hạn bởi forecast mới. Gross/DD safety có thể override exit plan. Tái sử dụng Account V2 cho fills/fees/funding; units giữ nguyên giữa fills, trừ risk reductions.

Endpoint cũng được chạy với cùng finite actor: net proxy LONG=mu−2×(fee+slip), SHORT=−mu−2×(fee+slip). Nó là control cho thay actor, không phải tuyên bố endpoint return đã bằng barrier payoff. Vì sizing/exit cũng khác V2, không quy mọi thay đổi PnL cho label.

Stress tăng slip từ 1 lên 3bp mỗi chiều. Finite actor trừ thêm 4bp khỏi expected net để quyết định, một xấp xỉ cho gate/sizing; ledger tính chi phí thật theo executed notional. Actor V2 tự tối ưu lại theo costs. Stress không giữ nguyên orders.

## 4. Chẩn đoán huấn luyện

{training}

![Learning curves inner, chạy 200 rounds](figures/learning-curves.png)

Train loss tiếp tục giảm trong khi tail loss xấu hơn phù hợp với overfit/mismatch giữa train và tail. Chưa phân biệt được nguyên nhân feature thiếu alpha, nonstationarity, target noise hay effective sample size thấp. Hai probes không chứng minh mọi fold/model nên dùng một round, và chưa kiểm tra TCN early stopping.

## 5. Predictive skill

Skill = 1−MSE_model/MSE_baseline; zero và inner train-prior là hai baseline khác nhau. IC là trung bình có trọng số theo số mẫu trong từng fold; forecast hằng được gán 0 thông tin. Các target khác nhau không dùng chung denominator.

{pred_table}

## 6. Tài khoản xuyên suốt

Đơn vị tiền USDT, DD phần trăm. Trades là directional episodes, khác fills.

{account_table}

![PnL của 24 cases](figures/capital-comparison.png)

## 7. Các tháng độc lập

Mỗi tháng reset 1.000 USDT và flat; không cộng chúng rồi gọi là PnL account xuyên suốt.

{monthly}

## 8. Theo fold của account xuyên suốt

Đây là đóng góp marked equity; vị thế có thể đi qua biên fold. Các khoản ở đúng boundary được tính cho kỳ sau; phí terminal tính ở kỳ cuối.

{fold_table}

## 9. Kiểm tra và giới hạn

- Test mới kiểm tra causal scale, missing path, next-minute barrier fill, payoff LONG/SHORT khớp ledger, funding entry/exit và timestamp phân số phút, no-renew, sizing động và round-selection.
- Lượt kiểm tra kết hợp đã ghi nhận **18 tests pass trong 6,55s** (11 tests V4 và các tests account/timing liên quan). Kết quả kiểm tra cuối và hashes ở `verification.json` khi hoàn thành.
- Run-01 account bị loại vì helper mới làm tròn funding timestamp; run-02 giữ nguyên thứ tự sự kiện millisecond. Không có thay đổi Account hay producer V3.
- Minute VWAP, fractional units và fee tier giả định; chưa có order book, spread/impact theo size, partial fills, lot/min-notional hay feed live latency. Không nâng gate production, không gọi đây là paper runtime đã triển khai.
- Labels chồng lấn; một seed; chưa có block CI/multi-seed. Đã giữ một cấu hình barrier, không search hàng chục TP/SL theo outer PnL.

## 10. Việc nên làm tiếp

1. Chưa mở sealed OOS để săn một kết quả dương. Chốt tiêu chí predictor phải vượt prior và có positive net payoff ở vùng vào lệnh trước.
2. Normalized return đáng giữ làm đối chứng vì giảm lỗi, nhưng phải tách cải thiện do shrink về 0 khỏi alpha có điều kiện; ưu tiên payoff/coverage theo fold hơn accuracy toàn bộ mẫu.
3. Barrier target cần chứng minh model vượt train-prior và chọn được subset có expectancy dương. Không tăng TP/SL search chỉ để tìm một account thắng trong development.
4. Nếu tiếp tục với dữ liệu hiện có: ablation flow/cross-asset/long-history hoặc một strategy-first candidate rồi mới thử meta-labeling. Giữ risk head cũ làm control.
5. Collector Order Book/OI/Basis, lịch sử mới, TCN multi-task/model mới, sequential bootstrap/CPCV và hardening vẫn để sau theo phạm vi đã thống nhất.

## 11. Tệp và lệnh tiếp tục

- [Results tiền vốn](results.json), [metric/learning summary](prediction-summary.json), [200-round inner curves](extended-inner-curves.json).
- [Protocol tài khoản](evaluation-protocol.json), [manifest đầu vào](manifest.json), [target summary](target-summary.json).
- `models/*`: native UBJ, OOF NPZ, inner/outer transforms, calibration và curves.
- `accounts/*`: summaries base/stress/monthly, fills/trades/decisions và equity curves.
- Changelog gốc nằm tại `{LOG}`; bản snapshot kèm output ở [CHANGELOG.md](CHANGELOG.md).

Chạy từ worktree `predictEngine` (không cần crawl):

```powershell
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.experiment
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.diagnose
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.evaluate
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.report
```

Train/evaluate có checkpoint trong run-02. Không ghi đè receipt khi thay target/config/source; tạo output mới và giữ đối chứng. Không commit/push trừ khi người dùng yêu cầu lại.
'''
    (output / 'report-vi.md').write_text(text, encoding='utf-8')
    sys.path.insert(0, str(workspace / 'work/report-runtime'))
    import markdown
    body = markdown.markdown(text, extensions=['tables', 'fenced_code'])
    css = 'body{font:16px/1.65 system-ui,Segoe UI,sans-serif;color:#193047;margin:0;background:#f2f5f9}main{max-width:1200px;margin:auto;padding:32px;background:white}h2{margin-top:38px;border-top:1px solid #d9e3ee;padding-top:18px}a{color:#1759a1}table{display:block;overflow:auto;border-collapse:collapse;font-size:12px;margin:20px 0}td,th{border:1px solid #d7e0ea;padding:8px;vertical-align:top}th{background:#eaf1fa}pre{background:#eef3f8;padding:15px;overflow:auto}img{width:100%;height:auto}@media(max-width:700px){main{padding:16px}body{font-size:15px}}'
    (output / 'report-vi.html').write_text('<!doctype html><html lang="vi"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Predict Engine V4 local</title><style>' + css + '</style><main>' + body + '</main></html>', encoding='utf-8')
    write(output / 'headline.json', {'accounts': len(trials), 'positive_accounts': positives,
                                   'no_trade_accounts': flat, 'models': len(records),
                                   'control_parity': control['control_net_pnl_error']})
    note(f'Đã tạo báo cáo V4 `{output / "report-vi.html"}`; {positives}/24 net dương, {flat}/24 không giao dịch. Không commit/push.')
    (output / 'CHANGELOG.md').write_text(LOG.read_text(encoding='utf-8'), encoding='utf-8')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--workspace', type=Path, default=WORKSPACE)
    p.add_argument('--output', type=Path, default=WORKSPACE / 'outputs/predict-engine-v4-local/run-02')
    a = p.parse_args()
    run(a.workspace, a.output)
