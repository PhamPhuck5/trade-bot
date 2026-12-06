# Predict Engine V4 — kết quả thử nghiệm local

Ngày 06/12/2026 · Run chính xác: **run-02** · Vốn giả lập **1.000 USDT/account** · Snapshot research trước checkpoint; dữ liệu và native weights giữ ở local.

## 1. Kết quả chính

- Đã fit 36 heads XGBoost trên chín expanding folds với 404 features giữ nguyên; bốn target là endpoint, volatility-normalized endpoint, LONG và SHORT barrier net payoff.
- Đã replay **24 account cases**, mỗi case có base, stress và bốn tháng reset. Có **6 case net dương**, **6 case không giao dịch**, còn lại âm. Không giao dịch giữ vốn không phải alpha.
- Control dự báo tái tạo V3 có max abs error **0.0**; control tài khoản conservative net **-30,152902**, sai khác V3 **0 USDT**.
- Normalized return giảm lỗi so với target gốc, nhưng còn phải xem baseline prior, mức dự đoán có đủ bù chi phí và số giao dịch. Một dự báo gần 0 có thể giảm MSE mà không tạo cơ hội có lời.
- Barrier net payoff có skill dương so zero nhưng **cả raw LONG/SHORT vẫn kém prior từ quá khứ** trong lượt này. Không được diễn giải việc dự đoán được payoff trung bình âm thành dự đoán được cơ hội LONG/SHORT có lời.
- Hai probe inner chạy đủ 200 rounds vẫn chọn best ở round **1 và 3**. Trong hai probe này, ép train thêm làm validation loss xấu hơn; không có bằng chứng sửa bằng cách tắt early stopping.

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

| Target | Selected rounds (fold1→9) | Tail best thua zero | Tail best thua train-prior |
| --- | --- | --- | --- |
| endpoint | 22, 1, 26, 2, 2, 3, 1, 1, 24 | 5/9 | 4/9 |
| normalized | 1, 1, 1, 3, 2, 1, 4, 4, 3 | 4/9 | 4/9 |
| barrier_long | 31, 3, 17, 16, 1, 2, 1, 1, 66 | 0/9 | 3/9 |
| barrier_short | 12, 4, 13, 46, 3, 1, 1, 1, 44 | 1/9 | 3/9 |

![Learning curves inner, chạy 200 rounds](assets/v4-local-2026-12-06/figures/learning-curves.png)

Train loss tiếp tục giảm trong khi tail loss xấu hơn phù hợp với overfit/mismatch giữa train và tail. Chưa phân biệt được nguyên nhân feature thiếu alpha, nonstationarity, target noise hay effective sample size thấp. Hai probes không chứng minh mọi fold/model nên dùng một round, và chưa kiểm tra TCN early stopping.

## 5. Predictive skill

Skill = 1−MSE_model/MSE_baseline; zero và inner train-prior là hai baseline khác nhau. IC là trung bình có trọng số theo số mẫu trong từng fold; forecast hằng được gán 0 thông tin. Các target khác nhau không dùng chung denominator.

| Target | Mapping | Skill vs zero | Skill vs prior | Within-fold IC | Folds vượt prior |
| --- | --- | --- | --- | --- | --- |
| endpoint | raw | -1,606% | -1,540% | 0,0063 | 3/9 |
| endpoint | calibrated | -2,056% | -1,990% | 0,0071 | 4/9 |
| endpoint | shrunk_zero | -1,481% | -1,414% | 0,0071 | 4/9 |
| normalized | raw | -0,262% | -0,196% | 0,0088 | 3/9 |
| normalized | calibrated | -0,508% | -0,442% | -0,0007 | 4/9 |
| normalized | shrunk_zero | -0,067% | -0,001% | -0,0007 | 4/9 |
| barrier_long | raw | 8,631% | -2,306% | 0,0034 | 3/9 |
| barrier_long | calibrated | 7,915% | -3,108% | 0,0008 | 2/9 |
| barrier_long | shrunk_zero | 6,609% | -4,571% | 0,0008 | 2/9 |
| barrier_short | raw | 8,119% | -1,803% | 0,0006 | 4/9 |
| barrier_short | calibrated | 7,645% | -2,328% | -0,0145 | 2/9 |
| barrier_short | shrunk_zero | 5,435% | -4,777% | -0,0145 | 2/9 |

## 6. Tài khoản xuyên suốt

Đơn vị tiền USDT, DD phần trăm. Trades là directional episodes, khác fills.

| Target / mapping / actor / profile | Net | Stress | Max DD | Trades | Fills |
| --- | --- | --- | --- | --- | --- |
| endpoint-raw-v2_actor-conservative | -14,71 | -15,01 | 3,54% | 2 | 817 |
| endpoint-raw-v2_actor-balanced | -25,15 | -27,51 | 5,85% | 2 | 938 |
| endpoint-calibrated-v2_actor-conservative | -30,15 | -25,10 | 4,10% | 3 | 1045 |
| endpoint-calibrated-v2_actor-balanced | -68,14 | -61,36 | 8,05% | 3 | 1286 |
| endpoint-shrunk_zero-v2_actor-conservative | -14,71 | -15,01 | 3,54% | 2 | 817 |
| endpoint-shrunk_zero-v2_actor-balanced | -25,15 | -27,51 | 5,85% | 2 | 938 |
| normalized-raw-v2_actor-conservative | 0,00 | 0,00 | 0,00% | 0 | 0 |
| normalized-raw-v2_actor-balanced | 0,00 | 0,00 | 0,00% | 0 | 0 |
| normalized-calibrated-v2_actor-conservative | 0,00 | 0,00 | 0,00% | 0 | 0 |
| normalized-calibrated-v2_actor-balanced | 0,00 | 0,00 | 0,00% | 0 | 0 |
| normalized-shrunk_zero-v2_actor-conservative | 0,00 | 0,00 | 0,00% | 0 | 0 |
| normalized-shrunk_zero-v2_actor-balanced | 0,00 | 0,00 | 0,00% | 0 | 0 |
| endpoint-raw-finite_barrier-conservative | -46,20 | -44,24 | 4,79% | 166 | 333 |
| endpoint-raw-finite_barrier-balanced | -88,05 | -79,95 | 9,00% | 166 | 333 |
| endpoint-calibrated-finite_barrier-conservative | -47,62 | -45,68 | 4,94% | 223 | 447 |
| endpoint-calibrated-finite_barrier-balanced | -94,15 | -82,79 | 9,61% | 223 | 447 |
| endpoint-shrunk_zero-finite_barrier-conservative | -46,20 | -44,24 | 4,79% | 166 | 333 |
| endpoint-shrunk_zero-finite_barrier-balanced | -88,05 | -79,95 | 9,00% | 166 | 333 |
| barrier_payoff-raw-finite_barrier-conservative | 1,07 | 0,00 | 0,03% | 1 | 2 |
| barrier_payoff-raw-finite_barrier-balanced | 4,27 | 0,00 | 0,11% | 1 | 2 |
| barrier_payoff-calibrated-finite_barrier-conservative | 1,85 | 0,00 | 0,08% | 5 | 10 |
| barrier_payoff-calibrated-finite_barrier-balanced | 6,76 | 0,00 | 0,30% | 5 | 10 |
| barrier_payoff-shrunk_zero-finite_barrier-conservative | 1,07 | 0,00 | 0,03% | 1 | 2 |
| barrier_payoff-shrunk_zero-finite_barrier-balanced | 4,27 | 0,00 | 0,11% | 1 | 2 |

![PnL của 24 cases](assets/v4-local-2026-12-06/figures/capital-comparison.png)

## 7. Các tháng độc lập

Mỗi tháng reset 1.000 USDT và flat; không cộng chúng rồi gọi là PnL account xuyên suốt.

| Account | Tháng 4 | Tháng 5 | Tháng 6 | Tháng 7 |
| --- | --- | --- | --- | --- |
| endpoint-raw-v2_actor-conservative | -26,27 | 30,16 | 0,00 | 0,00 |
| endpoint-raw-v2_actor-balanced | -47,18 | 43,91 | 0,00 | 0,00 |
| endpoint-calibrated-v2_actor-conservative | -32,19 | 25,07 | 0,00 | 0,00 |
| endpoint-calibrated-v2_actor-balanced | -63,76 | 25,96 | 0,00 | 0,00 |
| endpoint-shrunk_zero-v2_actor-conservative | -26,27 | 30,16 | 0,00 | 0,00 |
| endpoint-shrunk_zero-v2_actor-balanced | -47,18 | 43,91 | 0,00 | 0,00 |
| normalized-raw-v2_actor-conservative | 0,00 | 0,00 | 0,00 | 0,00 |
| normalized-raw-v2_actor-balanced | 0,00 | 0,00 | 0,00 | 0,00 |
| normalized-calibrated-v2_actor-conservative | 0,00 | 0,00 | 0,00 | 0,00 |
| normalized-calibrated-v2_actor-balanced | 0,00 | 0,00 | 0,00 | 0,00 |
| normalized-shrunk_zero-v2_actor-conservative | 0,00 | 0,00 | 0,00 | 0,00 |
| normalized-shrunk_zero-v2_actor-balanced | 0,00 | 0,00 | 0,00 | 0,00 |
| endpoint-raw-finite_barrier-conservative | -40,41 | -32,83 | 0,00 | 0,00 |
| endpoint-raw-finite_barrier-balanced | -75,44 | -52,94 | 0,00 | 0,00 |
| endpoint-calibrated-finite_barrier-conservative | -42,24 | -42,23 | 0,00 | 0,00 |
| endpoint-calibrated-finite_barrier-balanced | -81,14 | -71,16 | 0,00 | 0,00 |
| endpoint-shrunk_zero-finite_barrier-conservative | -40,41 | -32,83 | 0,00 | 0,00 |
| endpoint-shrunk_zero-finite_barrier-balanced | -75,44 | -52,94 | 0,00 | 0,00 |
| barrier_payoff-raw-finite_barrier-conservative | 1,07 | 0,00 | 0,00 | 0,00 |
| barrier_payoff-raw-finite_barrier-balanced | 4,27 | 0,00 | 0,00 | 0,00 |
| barrier_payoff-calibrated-finite_barrier-conservative | 2,10 | 0,00 | -0,25 | 0,00 |
| barrier_payoff-calibrated-finite_barrier-balanced | 7,77 | 0,00 | -1,00 | 0,00 |
| barrier_payoff-shrunk_zero-finite_barrier-conservative | 1,07 | 0,00 | 0,00 | 0,00 |
| barrier_payoff-shrunk_zero-finite_barrier-balanced | 4,27 | 0,00 | 0,00 | 0,00 |

## 8. Theo fold của account xuyên suốt

Đây là đóng góp marked equity; vị thế có thể đi qua biên fold. Các khoản ở đúng boundary được tính cho kỳ sau; phí terminal tính ở kỳ cuối.

| Account | Các đóng góp equity theo 9 folds (USDT) |
| --- | --- |
| endpoint-raw-v2_actor-conservative | -26,27; 0,00; 11,56; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| endpoint-raw-v2_actor-balanced | -47,18; 0,00; 22,03; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| endpoint-calibrated-v2_actor-conservative | -28,54; -0,03; 3,54; -5,07; -0,06; 0,00; 0,00; 0,00; 0,00 |
| endpoint-calibrated-v2_actor-balanced | -56,17; -0,11; 5,92; -17,65; -0,14; 0,00; 0,00; 0,00; 0,00 |
| endpoint-shrunk_zero-v2_actor-conservative | -26,27; 0,00; 11,56; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| endpoint-shrunk_zero-v2_actor-balanced | -47,18; 0,00; 22,03; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| normalized-raw-v2_actor-conservative | 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| normalized-raw-v2_actor-balanced | 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| normalized-calibrated-v2_actor-conservative | 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| normalized-calibrated-v2_actor-balanced | 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| normalized-shrunk_zero-v2_actor-conservative | 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| normalized-shrunk_zero-v2_actor-balanced | 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| endpoint-raw-finite_barrier-conservative | -38,78; 0,00; -7,43; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| endpoint-raw-finite_barrier-balanced | -72,27; 0,00; -15,78; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| endpoint-calibrated-finite_barrier-conservative | -40,34; 0,00; -7,29; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| endpoint-calibrated-finite_barrier-balanced | -76,27; 0,00; -17,88; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| endpoint-shrunk_zero-finite_barrier-conservative | -38,78; 0,00; -7,43; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| endpoint-shrunk_zero-finite_barrier-balanced | -72,27; 0,00; -15,78; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| barrier_payoff-raw-finite_barrier-conservative | 1,07; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| barrier_payoff-raw-finite_barrier-balanced | 4,27; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| barrier_payoff-calibrated-finite_barrier-conservative | 2,10; 0,00; 0,00; 0,00; -0,25; 0,00; 0,00; 0,00; 0,00 |
| barrier_payoff-calibrated-finite_barrier-balanced | 7,77; 0,00; 0,00; 0,00; -1,01; 0,00; 0,00; 0,00; 0,00 |
| barrier_payoff-shrunk_zero-finite_barrier-conservative | 1,07; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |
| barrier_payoff-shrunk_zero-finite_barrier-balanced | 4,27; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00; 0,00 |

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

- [Results tiền vốn](assets/v4-local-2026-12-06/results.json), [metric/learning summary](assets/v4-local-2026-12-06/prediction-summary.json), [200-round inner curves](assets/v4-local-2026-12-06/extended-inner-curves.json).
- [Protocol tài khoản](assets/v4-local-2026-12-06/evaluation-protocol.json), [manifest đầu vào](assets/v4-local-2026-12-06/manifest.json), [target summary](assets/v4-local-2026-12-06/target-summary.json).
- `models/*`: native UBJ, OOF NPZ, inner/outer transforms, calibration và curves.
- `accounts/*`: summaries base/stress/monthly, fills/trades/decisions và equity curves.
- Changelog gốc nằm tại `C:\Users\ADMIN\.codex\worktrees\historian-paper-check\trade-bot-source\PREDICT_ENGINE_V4_CHANGELOG.md`; bản snapshot kèm output ở [CHANGELOG.md](../../../PREDICT_ENGINE_V4_CHANGELOG.md).

Chạy từ worktree `predictEngine` (không cần crawl):

```powershell
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.experiment
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.diagnose
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.evaluate
& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.report
```

Train/evaluate có checkpoint trong run-02. Không ghi đè receipt khi thay target/config/source; tạo output mới và giữ đối chứng. Không commit/push trừ khi người dùng yêu cầu lại.


Snapshot Git gồm research code/tests, báo cáo và số liệu nhẹ. Native weights, feature caches, raw market data và full execution traces không nằm trong Git. Verification HEAD trong artifact là commit gốc lúc chạy kiểm tra, trước checkpoint này.
