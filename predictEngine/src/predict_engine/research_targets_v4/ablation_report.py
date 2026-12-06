"""Local report for the predeclared feature/depth ablation."""
import argparse
import sys
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np

from predict_engine.research_multiframe_v3.common import read, write
from .experiment import WORKSPACE, LOG, note
from .report import table, fmt


def run(workspace, output):
    result = read(output / 'results.json')
    pred = read(output / 'prediction-summary.json')
    manifest = read(output / 'manifest.json')
    trials = result['trials']
    assert len(trials) == 20
    best = max(trials, key=lambda t: t['baseline']['net_pnl'])
    controls = {(t['mapping'], t['profile']): t for t in trials if t['variant'] == 'full'}
    cases = table(['Variant', 'Mapping', 'Profile', 'Net USDT', 'Δ vs full', 'Stress', 'Trades', 'Max DD'],
                  [[t['variant'], t['mapping'], t['profile'], fmt(t['baseline']['net_pnl']),
                    fmt(t['baseline']['net_pnl'] - controls[t['mapping'], t['profile']]['baseline']['net_pnl']),
                    fmt(t['stress']['net_pnl']), t['baseline']['trade_count'],
                    fmt(t['baseline']['max_drawdown_pct']) + '%'] for t in trials])
    predictive = table(['Variant', 'Head', 'Mapping', 'Skill vs prior', 'Skill vs zero', 'IC', 'Folds vượt prior'],
                       [[r['variant'], r['head'].replace('barrier_', ''), r['mapping'],
                         fmt(r['skill_prior'] * 100, 3) + '%', fmt(r['skill_zero'] * 100, 3) + '%',
                         fmt(r['ic'], 4), str(r['positive_prior_folds']) + '/9'] for r in pred['head_metrics']])
    opportunity = table(['Variant', 'Mapping', 'Signals', 'Coverage', 'Mean label net', 'Mean predicted net', 'Win fraction'],
                        [[r['variant'], r['mapping'], r['signal_count'], fmt(r['coverage'] * 100, 3) + '%',
                          fmt(r['mean_net_label'] * 10000, 3) + ' bp' if r['mean_net_label'] is not None else '—',
                          fmt(r['mean_predicted_net'] * 10000, 3) + ' bp' if r['mean_predicted_net'] is not None else '—',
                          fmt(r['win_fraction'] * 100, 1) + '%' if r['win_fraction'] is not None else '—']
                         for r in pred['opportunities']])
    monthly = table(['Case', 'Apr', 'May', 'Jun', 'Jul'],
                    [[t['id']] + [fmt(m['net_pnl']) for m in t['months_reset']] for t in trials])
    folds = table(['Case', 'Đóng góp equity theo chín folds'],
                  [[t['id'], '; '.join(fmt(f['net_pnl']) for f in t['folds_continuous'])] for t in trials])
    fig, ax = plt.subplots(figsize=(12, 8))
    values = [t['baseline']['net_pnl'] for t in trials]
    labels = [t['id'].replace('conservative', 'cons').replace('balanced', 'bal') for t in trials]
    ax.barh(np.arange(len(trials)), values,
            color=['#059669' if v > 0 else '#dc2626' if v < 0 else '#94a3b8' for v in values])
    ax.set_yticks(np.arange(len(trials)), labels, fontsize=9)
    ax.axvline(0, color='#64748b', linewidth=.8); ax.invert_yaxis()
    ax.set(xlabel='Net PnL (USDT), initial 1,000', title='Feature/depth ablation: same barrier targets and finite actor')
    fig.tight_layout(); fig.savefig(output / 'capital-comparison.png', dpi=150); plt.close(fig)
    counts = table(['Variant', 'Features', 'Đổi gì'], [[v, len(r['columns']),
                   {'full': 'Control tái dùng run-02', 'btc_only': 'Bỏ toàn bộ ETH/SOL/context',
                    'no_flow': 'Bỏ chín stems flow/activity/volume', 'no_long': 'Bỏ các windows >=1440 phút',
                    'shallow': 'Chỉ đổi max_depth 6→3'}[v]] for v, r in manifest['variants'].items()])
    txt = f'''# Predict Engine V4 — feature ablation và cây nông

Ngày 06/12/2026 · Chạy sau checkpoint GitHub **4a967b2** · Kết quả lượt này chỉ ở local, chưa commit/push.

## 1. Kết quả và cách đọc

Đã train **72 heads mới**, tái dùng 18 full-control heads; chấm **20 account cases × 6 = 120 replays**, vốn 1.000 USDT mỗi account/reset. Có {sum(t['baseline']['net_pnl'] > 1e-8 for t in trials)}/20 case dương ở base, {sum(t['stress']['net_pnl'] > 1e-8 for t in trials)}/20 dương ở stress; {sum(t['baseline']['trade_count'] == 0 for t in trials)} case không trade ở base.

Case PnL development cao nhất là `{best['id']}`: **{fmt(best['baseline']['net_pnl'], 4)} USDT**, stress **{fmt(best['stress']['net_pnl'], 4)}**, {best['baseline']['trade_count']} trades, DD {fmt(best['baseline']['max_drawdown_pct'], 3)}%. Đây là mô tả bảng kết quả, **không phải đã chọn candidate hoặc chứng minh edge ngoài mẫu độc lập**. Các profiles/mappings dùng chung model và cơ hội không phải các chiến lược độc lập.

**Không có cấu hình mới thắng ở base:** cả 16 account của bốn variants mới đều âm. Bốn case base dương trong bảng là full-control đã có từ run-02. BTC-only/no-flow/no-long/shallow thường giảm MSE so full, nhưng chưa chuyển thành positive net expectancy ở vùng model chọn giao dịch. No-long SHORT raw vượt prior khoảng 0,005%, rất sát 0, chưa có kiểm định cho chênh lệch này.

Trong các nhóm mới, mean net label của những cơ hội được chọn đều âm, khoảng −5,34 tới −15,10bp tùy mapping/variant. Shallow raw stress có +0,96/+2,37 USDT với 6 trades; base tương ứng −18,09/−27,00 với 26 trades. Stress thay đổi gate nên chọn subset khác, không chứng minh tăng chi phí làm cùng một tập orders sinh lời hơn. Cần tách rõ hiệu ứng chọn subset khỏi robustness của edge.

Không đánh giá bằng một PnL cao nhất. Đối chiếu skill so prior, payoff/coverage của vùng vào lệnh, số episode, sự phân bố qua fold/tháng và độ nhạy chi phí. Dự báo payoff trung bình âm có thể thắng zero baseline nhưng vẫn không vượt prior; giữ tiền do không trade cũng không phải alpha.

## 2. Thiết kế đóng băng trước lượt thử

{counts}

Tất cả dùng cùng LONG/SHORT barrier net-payoff h60 của run-02, TP=1,5× trailing VWAP vol và SL=1×; nhãn tạo bằng giá phút local và funding timestamp thật. Giữ 9 folds, sampling 5 phút, inner tail 14 ngày, purge 1441 phút, seed42, target scaling/calibration và OOF risk cũ. Shallow chỉ đổi depth; các nhóm khác giữ nguyên XGBoost params.

Feature nhóm flow bị bỏ theo tên có sẵn: taker_imbalance, aggregate_flow, log_quote_per_min, log_trades_per_min, log_mean_event_notional, largest_event_share, trades_per_aggregate, relative_volume, relative_intensity. Không chọn cột bằng outcome hoặc outer importance. File manifest lưu đủ tên/thứ tự cột và params.

Finite actor giữ nguyên: chọn phía có expected net lớn nhất và >0, sizing theo utility/risk/vol/DD cap, không cố định 25%; exit ở phút sau khi quan sát barrier hoặc timeout đã ghi, không refresh vì forecast mới. Reuse Account V2; risk/gross safety có thể override. Fee 5bp mỗi chiều, slip base1bp/stress3bp. Stress trừ thêm 4bp khỏi expected net cho gate; ledger cashflow tính theo giá/notional thực thi.

## 3. Tài khoản và chênh lệch so full control

{cases}

![So sánh PnL](capital-comparison.png)

## 4. Predictive skill

Skill=1−MSE_model/MSE_baseline. Prior là mean label inner train của từng fold, chưa nhìn validation. IC tính trong fold rồi cân theo số mẫu; forecast hằng là 0 thông tin. Các labels chồng lấn, chưa có block confidence interval.

{predictive}

## 5. Payoff của cơ hội được chọn

Chọn side argmax từ dự đoán rồi gate expected net >0, sau đó mới nhìn outcome để chấm. Đây là các cơ hội unit notional chồng lấn, không phải một account; không có cap vốn/stop tài khoản và không tính thành PnL danh mục. Chỉ chấm label đã mature trước cuối fold. Live replay không dùng maturity flag để vào lệnh.

{opportunity}

## 6. Các tháng reset độc lập

Mỗi tháng 1.000 USDT, bắt đầu flat. Không cộng thành kết quả account xuyên suốt.

{monthly}

## 7. Folds account xuyên suốt

Đóng góp marked equity có thể gồm vị thế qua boundary; khác backtest mỗi fold reset.

{folds}

## 8. Giới hạn và kết luận được phép rút ra

- Đây là ablation có kiểm soát trong một seed và development đã được nghiên cứu. Không suy ra ETH/SOL, flow hay khung dài vô ích nói chung chỉ vì một lượt bỏ nhóm thay đổi PnL.
- Cây nông có thể giảm overfit; muốn nói đã cải thiện cần đồng thời xem skill/prior, net payoff, số episode và ổn định theo thời gian. Không quay lại Ridge hoặc tìm hyperparameters theo outer PnL.
- Giữ sealed OOS. Chưa crawl dữ liệu, chưa thêm Order Book/OI/Funding vào predictor, chưa sửa production runtime. Fee tier, minute VWAP, fractional units và funding historical vẫn là giả định nghiên cứu.
- V4 full control được replay lại base/stress và assert parity run-02; các kiểm tra cuối, native CPU reload, row-count/input hashes và reconciliation ghi ở `verification.json`.
- Review độc lập trước lúc kết thúc train không thấy blocker; row counts ở 71 receipts đã khớp control. Verification cuối phải xác nhận đủ cả 72.
- Không tự nhận các case tốt nhất trong nhiều trials là lợi nhuận tương lai. Nếu tiếp tục, cần chốt giao thức/candidate, xác nhận độ ổn định rồi mới dùng dữ liệu độc lập; không mở OOS để tối ưu tiếp.

## 9. Artifact và tiếp tục

- [Toàn bộ account results](results.json), [skill và payoff/coverage](prediction-summary.json), [manifest feature groups](manifest.json).
- [Changelog snapshot](CHANGELOG.md); changelog gốc tại `{LOG}`.
- `variants/*/models`: native heads, cột feature, transforms/calibration, curves và OOF.
- `accounts/*`: base/stress/month reset, fills/trades/decisions và equity curves.

Từ thư mục `predictEngine` của worktree:

```powershell
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.ablation
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.ablation_evaluate
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.ablation_report
```

Output mặc định: `outputs/predict-engine-v4-ablation/run-01` trong workspace. Không ghi đè frozen producer; đổi thiết kế thì tạo run mới. Checkpoint đã push là 4a967b2; các thay đổi ablation này đang local để review tiếp.
'''
    (output / 'report-vi.md').write_text(txt, encoding='utf-8')
    sys.path.insert(0, str(workspace / 'work/report-runtime'))
    import markdown
    body = markdown.markdown(txt, extensions=['tables', 'fenced_code'])
    css = 'body{font:16px/1.65 system-ui,Segoe UI,sans-serif;background:#f1f5fa;color:#183047;margin:0}main{max-width:1200px;margin:auto;padding:30px;background:white}h2{margin-top:38px;border-top:1px solid #dce5ef;padding-top:16px}table{display:block;overflow:auto;border-collapse:collapse;font-size:12px;margin:18px 0}td,th{border:1px solid #d4dfeb;padding:7px;vertical-align:top}th{background:#e8f0fa}img{width:100%;height:auto}pre{background:#eef3f8;padding:14px;overflow:auto}a{color:#1759a1}@media(max-width:700px){main{padding:14px}}'
    (output / 'report-vi.html').write_text('<!doctype html><html lang="vi"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>V4 ablation</title><style>' + css + '</style><main>' + body + '</main></html>', encoding='utf-8')
    write(output / 'headline.json', {'new_heads': 72, 'accounts': 20, 'best_case': best['id'],
                                    'best_net': best['baseline']['net_pnl'], 'best_stress': best['stress']['net_pnl'],
                                    'checkpoint_commit': '4a967b2f54bf59b5b9f2b23df27526c85d26e892'})
    note(f'Ablation report `{output / "report-vi.html"}`; best descriptive case {best["id"]}, '
         f'net={best["baseline"]["net_pnl"]:.4f}, stress={best["stress"]["net_pnl"]:.4f}; not independent OOS.')
    (output / 'CHANGELOG.md').write_text(LOG.read_text(encoding='utf-8'), encoding='utf-8')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--workspace', type=Path, default=WORKSPACE)
    p.add_argument('--output', type=Path, default=WORKSPACE / 'outputs/predict-engine-v4-ablation/run-01')
    args = p.parse_args()
    run(args.workspace, args.output)
