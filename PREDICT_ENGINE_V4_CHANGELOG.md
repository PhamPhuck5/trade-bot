# Predict Engine V4 — nhật ký thực nghiệm và điểm tiếp tục

## Thử nghiệm nhiều khung thời gian (06/12/2026)

- Tái sử dụng dự báo ngoài tập train của XGBoost V3 cho **h60, h240, h1440**. Lớp Ridge thứ hai lấy return thô, return đã hiệu chỉnh, risk của ba horizon và 24 feature BTC tại **5m, 15m, 1h, 4h, 1d, 7d**. Lớp này dự báo net payoff LONG/SHORT riêng cho từng thời hạn và có thể học từ tín hiệu trái chiều. Đối chứng Ridge cùng kiến trúc chỉ thấy forecast và feature của một horizon. Lớp gộp huấn luyện từ dự báo ngoài tập train quá khứ có nhãn đã đáo hạn. [Wolpert về stacked generalization](https://doi.org/10.1016/S0893-6080(05)80023-1)
- Train 108 head XGBoost payoff trên expanding và rolling 60 ngày ở cả ba horizon, giữ 404 feature, risk head và bộ barrier. Early stopping dùng 14 ngày đuôi trước cutoff. Horizon quyết định độ dài target và trailing volatility của chính nó. Trong mỗi cửa sổ giữ các mẫu đủ dữ liệu sau khi áp dụng embargo cũ và kiểm tra nhãn đáo hạn theo horizon. So sánh các arm trên cùng fold 3–9 để lớp gộp và phép đặt ngưỡng có lịch sử.
- Kiểm tra top 1%, 5%, 10% theo hai cách. Replay tín hiệu dùng điều kiện kỳ vọng ròng dương. Diagnostic ngưỡng kiểm tra coverage thực tế với ngưỡng lấy từ điểm quá khứ. Diagnostic đối chứng lấy chính xác cùng số cơ hội mỗi fold dựa vào thứ hạng score trong fold, so với payoff nền cùng tỷ lệ LONG/SHORT. Cách thứ hai chỉ đo khả năng xếp hạng, vì danh sách top của cả fold chỉ biết đầy đủ sau khi fold kết thúc. Có lát cắt trend/range và biến động cao/thấp; mốc biến động lấy từ các fold trước.
- Dùng forecast V3 gốc để thử riêng expiry sau đúng horizon mở vị thế và tăng cost buffer cho ADD/REDUCE tự nguyện. Giữ sổ cái, phí thực trả và slippage thống nhất giữa các đối chứng. Expiry thực thi ở quyết định hợp lệ đầu tiên đến hoặc qua hạn, rồi khớp giá quan sát kế tiếp. [Boyd và cộng sự về chi phí trong tối ưu giao dịch](https://web.stanford.edu/~boyd/papers/cvx_portfolio.html)

Từ `predictEngine`, đặt `PYTHONPATH=src` và chạy ba module dưới đây bằng Python venv. Hai chương trình replay nhận thư mục output mới. Chương trình chẩn đoán ghi vào thư mục kết quả nhiều horizon vừa tạo. Có thể chỉ định `--workspace` cho thư mục chứa cache và artifacts lịch sử.

```powershell
.\.venv\Scripts\python.exe -X utf8 -m predict_engine.research_targets_v4.multi_range --output <thu-muc-multi-range-moi>
.\.venv\Scripts\python.exe -X utf8 -m predict_engine.research_targets_v4.range_actions --output <thu-muc-action-moi>
.\.venv\Scripts\python.exe -X utf8 -m predict_engine.research_targets_v4.range_diagnostics --folder <thu-muc-multi-range-moi> --replay-gates
```

### Kết quả các fold development 3–9

| Horizon | Expanding base/stress (USDT) | Rolling 60 ngày base/stress (USDT) | Lớp một range base/stress (USDT) | Lớp gộp base/stress (USDT) |
| --- | ---: | ---: | ---: | ---: |
| 1h | 0,00 / 0,00 | 0,00 / 0,00 | −1,86 / 0,00 | −94,99 / −98,96 |
| 4h | −50,16 / −65,77 | −76,18 / −75,41 | −97,11 / −82,94 | −88,23 / −89,61 |
| 1d | −32,68 / −73,85 | −77,41 / −83,30 | −83,53 / −84,18 | −72,08 / −77,08 |

- Hai bản XGBoost payoff 1h không mở lệnh. Rolling 60 ngày thua expanding về PnL base ở cả 4h và 1d. Các lát cắt thị trường trong `matched-ranking.json` chỉ dùng để chẩn đoán vì đã quan sát kết quả toàn kỳ development.
- Cùng 267 cơ hội h60 ở mức top 1% mỗi fold, lớp gộp đạt +0,39 bps/cơ hội sau phí, so với −10,90 bps của lớp một range. Ở top 5% lớp gộp vẫn âm −6,39 bps. Tín hiệu xếp hạng h240 với endpoint ở top 1% và h1440 ở top 5% đạt lần lượt +20,50 / +18,75 bps trong diagnostic hồi cứu. Các nhóm này dùng điểm của cả fold, và nhiều cơ hội chồng lấn.
- Thử thêm replay với ngưỡng score top 1/5/10% tính hoàn toàn từ các fold trước, đồng thời giữ điều kiện kỳ vọng ròng dương. H1440 endpoint với ngưỡng tham chiếu 1% đạt +14,14 USDT base và +8,00 USDT stress, 16 lệnh ở mỗi mức phí. Tỷ lệ ứng viên thực tế có thể lệch xa quota tham chiếu. H1440 lớp gộp với ngưỡng tham chiếu 5% đạt +4,50 / +3,91 USDT, chỉ 2 lệnh mỗi mức phí. Hai kết quả đều ở development và được nhận diện sau khi xem bảng đối chứng, nên chỉ ghi nhận là tín hiệu để kiểm chứng tiếp. H60/h240 lớp gộp ở ngưỡng 5% giảm lỗ base xuống −1,80 / −0,60 USDT nhưng vẫn lỗ khi tăng slippage.
- Expiry cố định làm PnL base xấu hơn trên cả ba horizon với cùng forecast V3. Tăng buffer chỉ trên ADD/REDUCE giảm fill ở cả ba horizon. Riêng h60 giảm từ 472 còn 180 fills nhưng PnL từ +0,45 xuống −17,69 USDT. Ở h1440 PnL base nhích từ −77,14 lên −76,38 USDT và stress xấu hơn nhẹ.
- Đối soát 84 replay chính và chạy lại 4 replay có PnL dương để lưu từng lệnh, PnL theo fold và so kết quả với receipt. H1440 endpoint ngưỡng 1% có lệnh ở 2/7 fold và cả hai fold đó dương ở cả hai mức slippage. H1440 lớp gộp ngưỡng 5% chỉ có lệnh trong một fold. Hash các input và seal khớp. 24 test liên quan pass. `positive-gates-audit.json` chứa chi tiết bốn replay chạy lại.
- Outputs local: `D:/agent/predict-engine-v4-continuation/outputs/multi-range/run-01` và `D:/agent/predict-engine-v4-continuation/outputs/range-actions/run-01`. Hai bộ kết quả dùng cùng profile balanced và vốn đầu 1.000 USDT. Không crawl hoặc mở dữ liệu sealed OOS.

## Lượt tiếp tục trên tài khoản hiện tại (06/12/2026)

Chạy hai thử nghiệm h60 trên cache local sau bước 13. Lượt này chỉ cập nhật file và artifacts local theo yêu cầu không commit. Toàn bộ kết quả dùng chín fold development, cùng nhãn barrier, risk head và ledger V4 cũ. Giữ sealed OOS, V3, cấu hình production và dữ liệu thị trường gốc.

### Kết quả

| Thử nghiệm, profile balanced | PnL base (USDT) | Lệnh base | PnL stress (USDT) | Lệnh stress |
| --- | ---: | ---: | ---: | ---: |
| V4 hồi quy payoff đã hiệu chỉnh (đối chứng) | +6,76 | 5 | 0,00 | 0 |
| XGBoost xác suất thô, độ lớn payoff cố định | -16,43 | 34 | 0,00 | 0 |
| XGBoost xác suất hiệu chỉnh, độ lớn payoff cố định | -0,26 | 5 | 0,00 | 0 |
| XGBoost xác suất hiệu chỉnh, độ lớn payoff theo feature | -32,29 | 49 | -7,33 | 9 |
| Breakout, rule gốc → meta | -94,46 → -5,62 | 2.028 → 1 | -96,91 → 0,00 | 2.050 → 0 |
| Tiếp diễn xu hướng, rule gốc → meta | -90,61 → 0,00 | 2.182 → 0 | -91,46 → 0,00 | 2.193 → 0 |
| Hồi về VWAP, rule gốc → meta | -99,98 → +3,91 | 774 → 1 | -100,00 → 0,00 | 790 → 0 |

- Classifier dự đoán `P(net payoff > 0)`; hai head hồi quy ước lượng tiền lời khi thắng và độ lớn tiền lỗ khi thua hoặc hoà. So sánh với độ lớn trung bình theo side và xác suất nền từ inner train. Chọn số vòng và fit Platt trên cùng inner tail, giữ nguyên inner model khi chấm validation. Giữ ngưỡng vào lệnh là kỳ vọng payoff ròng dương.
- Trên 34.911 dự đoán đủ thời gian thoát cho mỗi side, Brier LONG từ 0,217685 (prior) xuống 0,215929 (hiệu chỉnh). SHORT đạt 0,219293 ở xác suất thô, so với prior 0,221046 và sau hiệu chỉnh 0,222222. Với độ lớn payoff theo feature, cả ba vùng dự báo kỳ vọng dương đều có payoff thực trung bình âm. Nhóm dự báo trên 5 bps có 15 cơ hội chồng lấn; dự báo trung bình +6,18 bps và payoff thực −59,55 bps sau chi phí base.
- Strategy-first dùng ba rule cố định từ giá phút và feature sẵn có. Logistic regression huấn luyện trên các tín hiệu rule ở inner train, dùng inner tail để hiệu chỉnh, lấy độ lớn lời/lỗ từ inner train theo từng rule/side. Rule gốc và meta dùng cùng điểm vào lệnh 10 bps cho sizing để đo tác dụng của bộ lọc. Meta giữ đúng một lệnh breakout và một lệnh hồi về VWAP, đều ở fold thứ hai. Khi tăng slippage, cả ba rule có meta đều đứng ngoài. Số lệnh quá ít để đánh giá khả năng sinh lời.
- Kiểm tra xác nhận 54 model nạp lại trên CPU cho cùng dự báo, đủ 18 OOF receipts, 32 replay đối soát vốn, hai cấu hình đối chứng khớp PnL base/stress và hash sealed OOS khớp. 14 test liên quan pass. `probability-payoff/run-01` dừng trước khi fit vì đọc nhầm tên trường `exit`; sửa thành `end` theo target audit rồi chạy `run-02`.

### Chạy lại và tra kết quả

Từ `predictEngine`, dùng Python trong venv, đặt `PYTHONPATH=src` và cấp thư mục output mới cho mỗi lệnh. `--workspace` mặc định trỏ tới thư mục artifacts lịch sử ở phần bên dưới và có thể chỉ định khi chạy ở đường dẫn khác.

```powershell
.\.venv\Scripts\python.exe -X utf8 -m predict_engine.research_targets_v4.probability_payoff --output <thu-muc-moi>
.\.venv\Scripts\python.exe -X utf8 -m predict_engine.research_targets_v4.strategy_first --output <thu-muc-moi>
```

Kết quả nằm trong `D:/agent/predict-engine-v4-continuation/outputs`. Xem `probability-payoff/run-02/results.json`, `strategy-first/run-01/results.json` và `verification.json`. Confidence bins, PnL theo fold, số lệnh và đối chứng nằm trong các tệp kết quả. Hai hướng mới chưa tạo được candidate để đưa vào thử nghiệm OOS. Rolling train và market regime vẫn là thí nghiệm riêng chưa chạy.

## Yêu cầu lịch sử — checkpoint rồi tiếp tục (06/12/2026)

Người dùng đã cho phép **commit tạm và push lên GitHub `development/paper-test-models`**, sau đó tiếp tục cải thiện trên worktree. Yêu cầu mới này thay thế ràng buộc không commit/push của lượt trước, chỉ cho checkpoint hiện tại. Các thí nghiệm tiếp theo vẫn ghi log local; không crawl lại, không mở sealed OOS hoặc sửa production gate. Hướng tiếp theo đã đề xuất/được yêu cầu tiếp tục: ablation nhóm feature và đối chứng XGBoost cây nông, giữ target/actor/costs để tìm conditional alpha.

## Yêu cầu đã được người dùng xác nhận (06/12/2026, giờ Việt Nam)

- Làm các thí nghiệm cải thiện đã đề xuất trong phạm vi khoảng 3–4 tiếng.
- Chỉ dùng dữ liệu/cache/model hiện có; KHÔNG crawl, backfill hay tải lại dữ liệu thị trường.
- KHÔNG commit, push hoặc sửa gate production. Giữ V3/control và sealed OOS nguyên trạng.
- Cập nhật file này sau mỗi bước để tiếp tục được khi tài khoản hết token.
- Không mở rộng thành hardening/refactor hạ tầng. Không quay về Ridge làm hướng model chính.

## Vị trí và trạng thái gốc

- Worktree: `C:/Users/ADMIN/.codex/worktrees/historian-paper-check/trade-bot-source`
- Nhánh: `development/paper-test-models`
- HEAD bắt đầu: `02a77ba685a4176d85f8a79dac211054e0413d4b`; working tree sạch trước khi tạo nhật ký này.
- Python: `predictEngine/.venv/Scripts/python.exe` (Python 3.13).
- Workspace artifacts: `C:/Users/ADMIN/Documents/Codex/2026-12-05/referenced-chatgpt-conversation-this-is-an`
- V3 cache (chỉ đọc): `<workspace>/work/multiframe-model-v3`
- V3 outputs (chỉ đọc): `<workspace>/outputs/multiframe-model-v3`
- Diagnosis cũ (chỉ đọc): `<workspace>/outputs/prediction-action-diagnosis`
- Kết quả V4 mới: `<workspace>/outputs/predict-engine-v4-local`
- Intermediate V4 mới: `<workspace>/work/predict-engine-v4-local`
- Dataset: `D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b`.
- Seal Phase4: `D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea/oos-seal.json`, SHA256 `7958c8f4004fff549069302f838669d9f2695902914e90a2a0f58cec58938a99`.

## Thiết kế và kế hoạch đã được duyệt trong chat

Research riêng tái sử dụng 404 features, giá VWAP phút, chín time folds và ledger V2. Không sửa producer V3 (có hash freeze). Một family XGBoost, horizon 60 phút để giảm số biến thay đổi. Zero/train-prior chỉ là baseline đo, không phải đề xuất dùng model đơn giản thay hệ thống.

1. Ghi provenance/hash và reproduce control; lưu train/inner-tail learning curves để tìm nguyên nhân early stopping. Calibration được fit chỉ trong quá khứ.
2. Thử volatility-normalized return, dùng trailing volatility biết tại decision time; chuyển về đơn vị return trước calibration/actor. Giữ feature/risk/actor của control để so sánh.
3. Thử Triple Barrier và LONG/SHORT net-payoff targets giới hạn một bộ barrier. Volatility dùng quá khứ, minute observed marks, không giả định thứ tự intrabar. Label lưu end/MAE/MFE/exit reason; mọi train label phải mature trước cutoff. Chỉ gọi full-path khi replay dùng đúng exit plan của label.
4. Đánh giá predictor và tài khoản theo folds/tháng/cost stress. Giữ phân biệt research development và final untouched OOS. Không chọn theo outer PnL rồi gọi đó là kiểm định mới.
5. Ghi lại kết quả âm, giới hạn, commands và việc còn lại. Nếu giới hạn thời gian/tài nguyên thì ưu tiên kết quả hoàn chỉnh trước mở thêm model/feature.

## Tiến độ (cập nhật sau mỗi bước)

### Bước 0 — tiếp nhận và kiểm tra workspace

- Đã gửi đường dẫn worktree cho người dùng trước khi sửa.
- Đã kiểm tra source `research_multiframe_v3/{trees,experiment,targets,economics,common}.py` và constraints hiện có.
- Thời gian V3 có sẵn: 27 XGB units tổng 3,46 phút; 27 LGBM 5,46 phút; 9 TCN 2,83 phút. Đây là selected budgets dừng sớm, không phải bảo đảm thời gian run mới.
- Chưa chạy train V4. Chưa sửa source hoặc artifact V3. Chưa commit.

## Điểm tiếp tục hiện tại

Đang chuẩn bị research module/test V4, sau đó sẽ chạy các bước trên. Luôn đọc phần cuối file này trước khi tiếp tục; không tự crawl hoặc mở OOS.

### Bước 1 — test trước cho target và sizing

- Tạo `predictEngine/tests/test_research_targets_v4.py`: causal trailing scale, thiếu phút, TP/SL next-minute execution, đúng cashflow fee/funding, sizing động.
- RED đã chạy: 5 tests fail do research module V4 chưa tồn tại (2,33s).
- Thêm riêng `research_targets_v4/{targets,barrier}.py`; không sửa producer V3.
- Barrier: h60, TP=1,5× trailing realized VWAP vol h60, SL=1×; vào t+1, trigger tại mark thì thoát phút kế, timeout t+h+1. Chỉ dùng observed minute marks; không dựng intrabar.
- Funding label theo lượng sau fill và khoảng [entry,exit); thanh toán lúc thoát bị loại. Net payoff gồm fee/slip hai chiều theo đúng notional.

### Bước 2 — trainer có learning curves

- GREEN: 5 target/sizing tests pass (0,78s).
- Test trainer RED: fail vì `training.py` chưa tồn tại. Thêm trainer riêng ghi train/tail RMSE từng round, chọn theo tail, refit outer train và trả về đơn vị target gốc. GREEN cả 6 tests pass (20,50s, bao gồm import XGBoost).
- Đóng băng 4 heads: endpoint control, normalized endpoint, barrier LONG net payoff, barrier SHORT net payoff. Dùng cùng XGBoost params, 404 features, chín folds, V3 purge 1441 để tránh thay nhiều yếu tố.
- Mỗi head fit inner/outer, calibration fit inner-tail bằng đơn vị return/net payoff, không fit trên validation. Lưu raw/calibrated/shrunk-zero; risk OOF giữ nguyên XGBoost60 V3 để tách tác động target.
- Dùng 636 funding settlements Jan–Jul từ export local có hash, chỉ làm cashflow label và ledger, không làm feature backdated. Không đọc August/September/OOS.
- Chạy: từ `predictEngine`, `& .venv/Scripts/python.exe -m predict_engine.research_targets_v4.experiment`.
- Resume: chạy lại lệnh trên; unit đã xong có fingerprint + hashes và checkpoint. Output `outputs/predict-engine-v4-local/run-01`.

- Lần khởi chạy đầu dừng trước fit do guard phát hiện V3 price cache có thêm ngày để mature nhãn h1440 (tới 01/08 17:01 UTC), còn decisions chỉ tới 31/07 16:55 UTC. Root cause xác nhận bằng min/max; đã cắt view giá dùng cho nhãn V4 tại financial_end 31/07 17:00 UTC. Không sửa cache gốc, không đọc export August hay OOS.
- Console Windows mặc định cp1252 không in được tiếng Việt; lệnh thực chạy/resume cần `& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.experiment`. Nhật ký file vẫn là UTF-8; không đổi thuật toán để xử lý console.

### Bước 3 — hoàn tất training V4 và kiểm tra full-path

- Đã fit đủ 36 heads (4 targets × 9 folds), lưu native UBJ, raw/calibrated/shrunk-zero OOF, learning curves và metrics riêng từng fold trong `run-01/models`.
- Control endpoint reproduce V3 chính xác: max abs error calibrated = **0,0** trên cả chín folds. Selected rounds control [22,1,26,2,2,3,1,1,24]; normalized [1,1,1,3,2,1,4,4,3].
- Thêm test RED cho replay barrier (3 fail do chưa có hàm), sau đó dùng lại Account V2 để implement entry dynamic, TP/SL/timeout trên marks, next-minute fills và funding sau fill. Không refresh expiry vì forecast mới; gross/DD safety vẫn áp dụng.
- GREEN: 9 tests pass (5,58s). Hai test LONG/SHORT kiểm tra PnL trade/notional **khớp chính xác label net payoff** kể cả funding entry/exit; test khác bảo đảm forecast mới không kéo dài lifetime.
- Lưu ý: return normalized vẫn thường chọn ít rounds. Một số skill barrier so zero dương có thể chỉ do học được payoff trung bình âm; phải so thêm prior và account, không được kết luận có alpha từ số đó.
- Bước tiếp: replay control + normalized cùng actor V2; replay barrier-payoff cùng finite exit plan; thêm endpoint forecast dưới cùng finite exit plan để tách tác động actor khỏi label. Vốn 1000, profiles conservative/balanced, base/stress, tháng độc lập và account xuyên suốt.

### Bước 4 — kiểm tra control tài khoản và sửa lỗi clock mới của V4

- Run-01 account control lệch V3 khoảng 0,00010034 USDT dù forecast parity=0. Đã dừng evaluate ở assertion, không dùng kết quả sai này.
- Root cause: helper V4 mới đã floor funding timestamp xuống phút. Export có nhiều settlement trễ mốc phút vài millisecond (vd 05/04 00:00:00.008). Thay thứ tự funding/forecast làm thay đổi sizing, fill đầu khác đúng 05/04 00:01. Source giá/risk/forecast và payment values khớp, không phải lỗi V3.
- Đây là lỗi trực tiếp trong research mới, không phải mở lại hardening. Giữ timestamp phân số phút; settlement chính phút sau fill/trước forecast, settlement trễ sau forecast, drawdown close đặt ở event time thật và fill phút kế.
- Thêm RED test funding fractional: đúng failure decision_minute=2 thay vì 2,5; sửa replay để giữ clock. Không sửa Account/simulator V2/V3.
- **Run đang dùng đổi sang `outputs/predict-engine-v4-local/run-02`** với manifest ghi clock chính xác. Run-01 giữ để audit, account results ở đó KHÔNG là kết quả cuối. Refit có checkpoint mới, không ghi đè dữ liệu cũ.
- Lệnh train/resume: `& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.experiment` (default run-02).
- Lệnh evaluate/resume: `& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.evaluate` (default run-02).

### Bước 5 — hoàn tất run-02 và phân tích learning curves

- Run-02 đủ 36 heads và 24 account cases; mỗi case base/stress và 4 tháng độc lập (144 replays). `results.json`, `prediction-summary.json`, `extended-inner-curves.json`, `target-summary.json`, `evaluation-protocol.json` trong output run-02.
- Control reproduce **forecast max error 0,0**; cả conservative/balanced **PnL error 0,0 USDT** so V3 sau khi giữ đúng timestamp funding.
- Thêm test priority khi TP/SL xảy ra ở mark cuối trước timeout: RED timeout thay vì take_profit, GREEN sau khi ưu tiên hit cùng mark (cùng thời điểm khớp). Kiểm tra kết hợp cuối ở thời điểm này: **18 pass / 6,55s**, gồm 11 V4 tests + Account V2 và timing V3.
- Hai probe inner-only endpoint folds 2/6 chạy đủ 200 rounds, best lần lượt 1/3. RMSE fold2 best 0,76182 → round200 0,91255; fold6 best 1,19994 → round200 1,38462. Không dùng outer PnL để chọn rounds mới. Kết quả ủng hộ early stopping trong hai probe; chưa chứng minh tại sao signal yếu và chưa thử TCN.
- Endpoint raw/calibrated MSE skill zero: −1,606% / −2,056%. Normalized raw/calibrated/shrunk-zero: −0,262% / −0,508% / −0,067%. Vẫn không vượt inner-prior; shrunk-zero gần như chỉ ngang prior, không suy ra alpha.
- Barrier raw LONG/SHORT skill zero +8,631%/+8,119%, nhưng skill so train-prior **−2,306%/−1,803%**: học được payoff trung bình âm không đồng nghĩa tìm được cơ hội dương.
- Account: **6/24 net dương, 6 không trade, 12 âm**. Sáu normalized account đều không trade.
- Barrier raw/shrunk: 1 trade, +1,0681 conservative / +4,2713 balanced. Barrier calibrated: 5 trades, +1,8494 conservative / **+6,7601 balanced**, DD 0,075%/0,300%. Stress tất cả barrier không trade (0 PnL); lợi thế dự đoán quá mỏng để vượt cost tăng 4bp round trip. Các case/profile/mapping tương tự không là chiến lược độc lập.
- Calibrated balanced chỉ active folds 1/5: +7,7670 / −1,0070; bảy folds khác không trade. Monthly reset: Apr +7,7670, May 0, Jun −0,9992, Jul 0. Chỉ 5 trades chưa đủ kết luận win rate hoặc generalization.
- Cùng finite barrier actor nhưng dùng endpoint signals: khoảng −46 tới −94 USDT. Không có bằng chứng chỉ sửa expiry là đủ; predictor/target và chọn subset sau chi phí vẫn là việc chính.

### Bước 6 — artifact và bàn giao

- Research code riêng tại `predictEngine/src/predict_engine/research_targets_v4/`: `targets.py`, `training.py`, `experiment.py`, `barrier.py`, `evaluate.py`, `diagnose.py`, `report.py`.
- Tests: `predictEngine/tests/test_research_targets_v4.py`.
- Báo cáo HTML/MD: `<workspace>/outputs/predict-engine-v4-local/run-02/report-vi.html` và `report-vi.md`; gồm 24 case, monthly/fold, learning curves, công thức, giới hạn và commands.
- **Không commit/push. Không crawl. Không sửa model routing/production policy, không mở OOS.** Run-01 account output bị loại; chỉ dùng run-02.
- Model training fingerprint chỉ bao gồm target/training code và inputs. Evaluation producer riêng lưu `evaluate.py`/`barrier.py` hashes; đổi các file này cần output/evaluation mới, không resume stale accounts.
- Lệnh sinh lại summary/probe: `& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.diagnose`.
- Lệnh report: `& .venv/Scripts/python.exe -X utf8 -m predict_engine.research_targets_v4.report`.
- Verification cuối đang thực hiện: source/input/producer hashes, artifacts, native model reload và git no-commit; kết quả sẽ ghi ngay dưới.

## Điểm tiếp tục mới nhất — đọc mục này thay phần trạng thái ban đầu

Các thí nghiệm target/training/calibration/finite-exit được đề xuất đã chạy xong. Không tự search thêm TP/SL, không mở OOS hoặc crawl để tìm kết quả dương. Bước có ích nếu người dùng muốn tiếp: feature-group ablation trên dữ liệu hiện có hoặc strategy-first candidate có giao thức cố định, kiểm định payoff/coverage ngoài inner. Chưa có candidate đủ mạnh để đưa paper runtime.

### Bước 7 — verification cuối, hoàn tất phạm vi hiện tại

- Chạy lại test command: `& .venv/Scripts/python.exe -X utf8 -m pytest tests/test_research_targets_v4.py tests/research_actions_v2/test_account.py tests/research_multiframe_v3/test_timing.py -q` → **18 passed / 5,38s**. Log tại `run-02/test-results.txt`.
- Verify script: `<workspace>/work/predict-engine-v4-local/verify.py`; chạy bằng Python project `-X utf8`.
- **PASS**: 16 input hashes; 10 V3 producer hashes; 5 ledger V2 hashes; source training/target và evaluation fingerprints.
- **PASS**: CPU reload cả 36 native models, ba sample/model, max prediction error **0,0**.
- **PASS**: 144 replays complete và signed cashflows reconcile; đóng góp equity folds/months cộng đúng net account.
- **PASS**: toàn bộ 14 trades thực hiện của sáu barrier-payoff cases có exit time và unit net payoff khớp nhãn; max abs error **4,69e−17**. Đây không phải 14 giao dịch độc lập (profiles/mappings trùng tín hiệu).
- HEAD vẫn `02a77ba685a4176d85f8a79dac211054e0413d4b`, không có thay đổi tracked file V3/V2; chỉ changelog, research V4, tests mới chưa tracked. Không commit/push.
- Kết quả kiểm tra máy đọc: `run-02/verification.json`.
- Bản source/test snapshot và changelog snapshot được copy dưới output để bàn giao; **file changelog gốc trong worktree này là nguồn trạng thái chính**.
- Ghi nhận giới hạn để sau: chỉ research h60/XGBoost, một seed và một bộ barrier; finite actor chưa là runtime chuẩn. Chưa triển khai OI/book/crawl, TCN, Optuna, meta-labeling hay ablation. Không cần chạy lại các bước đã pass nếu không có thay đổi liên quan.

- [2026-12-06T17:33:56+07:00] V4 bắt đầu fit; output `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01`; 404 features, 9 folds, 4 target heads; không crawl.

- [2026-12-06T17:34:14+07:00] V4 bắt đầu fit; output `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01`; 404 features, 9 folds, 4 target heads; không crawl.

- [2026-12-06T17:34:17+07:00] Fit `endpoint` fold 1/9: rounds=22, slope=1, raw skill0=-7.575%, cal skill0=-8.742%; 3.0s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\endpoint-fold01\metrics.json`.

- [2026-12-06T17:34:19+07:00] Fit `normalized` fold 1/9: rounds=1, slope=0, raw skill0=-1.048%, cal skill0=-1.288%; 2.2s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\normalized-fold01\metrics.json`.

- [2026-12-06T17:34:22+07:00] Fit `barrier_long` fold 1/9: rounds=31, slope=1, raw skill0=-10.716%, cal skill0=-15.784%; 2.7s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_long-fold01\metrics.json`.

- [2026-12-06T17:34:24+07:00] Fit `barrier_short` fold 1/9: rounds=12, slope=1, raw skill0=5.769%, cal skill0=3.391%; 2.4s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_short-fold01\metrics.json`.

- [2026-12-06T17:34:27+07:00] Fit `endpoint` fold 2/9: rounds=1, slope=1, raw skill0=0.336%, cal skill0=-0.208%; 2.5s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\endpoint-fold02\metrics.json`.

- [2026-12-06T17:34:30+07:00] Fit `normalized` fold 2/9: rounds=1, slope=0, raw skill0=-0.101%, cal skill0=-0.251%; 2.7s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\normalized-fold02\metrics.json`.

- [2026-12-06T17:34:32+07:00] Fit `barrier_long` fold 2/9: rounds=3, slope=1, raw skill0=11.001%, cal skill0=10.473%; 2.7s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_long-fold02\metrics.json`.

- [2026-12-06T17:34:35+07:00] Fit `barrier_short` fold 2/9: rounds=4, slope=1, raw skill0=13.737%, cal skill0=13.095%; 2.8s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_short-fold02\metrics.json`.

- [2026-12-06T17:34:39+07:00] Fit `endpoint` fold 3/9: rounds=26, slope=1, raw skill0=-6.116%, cal skill0=-7.286%; 3.5s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\endpoint-fold03\metrics.json`.

- [2026-12-06T17:34:42+07:00] Fit `normalized` fold 3/9: rounds=1, slope=1, raw skill0=-0.301%, cal skill0=0.130%; 2.8s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\normalized-fold03\metrics.json`.

- [2026-12-06T17:34:45+07:00] Fit `barrier_long` fold 3/9: rounds=17, slope=1, raw skill0=14.509%, cal skill0=14.332%; 3.1s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_long-fold03\metrics.json`.

- [2026-12-06T17:34:48+07:00] Fit `barrier_short` fold 3/9: rounds=13, slope=1, raw skill0=16.470%, cal skill0=16.483%; 3.0s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_short-fold03\metrics.json`.

- [2026-12-06T17:34:51+07:00] Fit `endpoint` fold 4/9: rounds=2, slope=1, raw skill0=0.019%, cal skill0=-1.299%; 3.1s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\endpoint-fold04\metrics.json`.

- [2026-12-06T17:34:54+07:00] Fit `normalized` fold 4/9: rounds=3, slope=0, raw skill0=-0.283%, cal skill0=-1.059%; 3.2s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\normalized-fold04\metrics.json`.

- [2026-12-06T17:34:58+07:00] Fit `barrier_long` fold 4/9: rounds=16, slope=1, raw skill0=19.625%, cal skill0=19.572%; 3.4s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_long-fold04\metrics.json`.

- [2026-12-06T17:35:01+07:00] Fit `barrier_short` fold 4/9: rounds=46, slope=1, raw skill0=7.238%, cal skill0=7.462%; 3.7s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_short-fold04\metrics.json`.

- [2026-12-06T17:35:05+07:00] Fit `endpoint` fold 5/9: rounds=2, slope=1, raw skill0=-0.384%, cal skill0=0.110%; 3.3s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\endpoint-fold05\metrics.json`.

- [2026-12-06T17:35:08+07:00] Fit `normalized` fold 5/9: rounds=2, slope=0.3563, raw skill0=-0.228%, cal skill0=0.362%; 3.6s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\normalized-fold05\metrics.json`.

- [2026-12-06T17:35:12+07:00] Fit `barrier_long` fold 5/9: rounds=1, slope=1, raw skill0=8.834%, cal skill0=9.317%; 3.4s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_long-fold05\metrics.json`.

- [2026-12-06T17:35:15+07:00] Fit `barrier_short` fold 5/9: rounds=3, slope=1, raw skill0=-1.441%, cal skill0=-0.636%; 3.6s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_short-fold05\metrics.json`.

- [2026-12-06T17:35:19+07:00] Fit `endpoint` fold 6/9: rounds=3, slope=0, raw skill0=-1.152%, cal skill0=-2.870%; 3.9s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\endpoint-fold06\metrics.json`.

- [2026-12-06T17:35:23+07:00] Fit `normalized` fold 6/9: rounds=1, slope=0, raw skill0=0.013%, cal skill0=-2.870%; 3.9s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\normalized-fold06\metrics.json`.

- [2026-12-06T17:35:27+07:00] Fit `barrier_long` fold 6/9: rounds=2, slope=0, raw skill0=9.192%, cal skill0=7.547%; 3.9s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_long-fold06\metrics.json`.

- [2026-12-06T17:35:31+07:00] Fit `barrier_short` fold 6/9: rounds=1, slope=0, raw skill0=10.097%, cal skill0=7.079%; 3.9s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_short-fold06\metrics.json`.

- [2026-12-06T17:35:35+07:00] Fit `endpoint` fold 7/9: rounds=1, slope=0.678, raw skill0=-0.031%, cal skill0=-0.018%; 4.3s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\endpoint-fold07\metrics.json`.

- [2026-12-06T17:35:40+07:00] Fit `normalized` fold 7/9: rounds=4, slope=0.8508, raw skill0=0.125%, cal skill0=0.116%; 4.4s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\normalized-fold07\metrics.json`.

- [2026-12-06T17:35:44+07:00] Fit `barrier_long` fold 7/9: rounds=1, slope=1, raw skill0=7.840%, cal skill0=7.811%; 4.1s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_long-fold07\metrics.json`.

- [2026-12-06T17:35:48+07:00] Fit `barrier_short` fold 7/9: rounds=1, slope=1, raw skill0=7.703%, cal skill0=7.726%; 4.2s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_short-fold07\metrics.json`.

- [2026-12-06T17:35:53+07:00] Fit `endpoint` fold 8/9: rounds=1, slope=1, raw skill0=-0.216%, cal skill0=0.188%; 4.6s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\endpoint-fold08\metrics.json`.

- [2026-12-06T17:35:58+07:00] Fit `normalized` fold 8/9: rounds=4, slope=1, raw skill0=-0.649%, cal skill0=0.161%; 4.7s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\normalized-fold08\metrics.json`.

- [2026-12-06T17:36:02+07:00] Fit `barrier_long` fold 8/9: rounds=1, slope=0, raw skill0=11.847%, cal skill0=12.016%; 4.5s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_long-fold08\metrics.json`.

- [2026-12-06T17:36:07+07:00] Fit `barrier_short` fold 8/9: rounds=1, slope=0, raw skill0=18.550%, cal skill0=18.875%; 4.6s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_short-fold08\metrics.json`.

- [2026-12-06T17:36:12+07:00] Fit `endpoint` fold 9/9: rounds=24, slope=1, raw skill0=0.078%, cal skill0=-0.743%; 5.1s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\endpoint-fold09\metrics.json`.

- [2026-12-06T17:36:17+07:00] Fit `normalized` fold 9/9: rounds=3, slope=1, raw skill0=-0.008%, cal skill0=-1.390%; 4.7s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\normalized-fold09\metrics.json`.

- [2026-12-06T17:36:23+07:00] Fit `barrier_long` fold 9/9: rounds=66, slope=1, raw skill0=16.981%, cal skill0=16.851%; 6.3s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_long-fold09\metrics.json`.

- [2026-12-06T17:36:29+07:00] Fit `barrier_short` fold 9/9: rounds=44, slope=1, raw skill0=14.784%, cal skill0=14.568%; 5.7s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\models\barrier_short-fold09\metrics.json`.

- [2026-12-06T17:36:29+07:00] Đã xong 36 return/payoff heads V4; chưa kết luận PnL trước khi replay tài khoản.

- [2026-12-06T17:38:12+07:00] Bắt đầu 24 account cases, base/stress và 4 tháng reset, dùng ledger V2; không retrain trong evaluate.

- [2026-12-06T17:38:20+07:00] Account `endpoint-raw-v2_actor-conservative`: net=-14.7104, stress=-15.0138, DD=3.540%, trades=2; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\accounts\endpoint-raw-v2_actor-conservative.json`.

- [2026-12-06T17:38:28+07:00] Account `endpoint-raw-v2_actor-balanced`: net=-25.1514, stress=-27.5096, DD=5.854%, trades=2; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-01\accounts\endpoint-raw-v2_actor-balanced.json`.

- [2026-12-06T17:42:06+07:00] V4 bắt đầu fit; output `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02`; 404 features, 9 folds, 4 target heads; không crawl.

- [2026-12-06T17:42:09+07:00] Fit `endpoint` fold 1/9: rounds=22, slope=1, raw skill0=-7.575%, cal skill0=-8.742%; 3.1s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\endpoint-fold01\metrics.json`.

- [2026-12-06T17:42:12+07:00] Fit `normalized` fold 1/9: rounds=1, slope=0, raw skill0=-1.048%, cal skill0=-1.288%; 2.3s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\normalized-fold01\metrics.json`.

- [2026-12-06T17:42:15+07:00] Fit `barrier_long` fold 1/9: rounds=31, slope=1, raw skill0=-10.716%, cal skill0=-15.784%; 2.8s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_long-fold01\metrics.json`.

- [2026-12-06T17:42:17+07:00] Fit `barrier_short` fold 1/9: rounds=12, slope=1, raw skill0=5.769%, cal skill0=3.391%; 2.5s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_short-fold01\metrics.json`.

- [2026-12-06T17:42:20+07:00] Fit `endpoint` fold 2/9: rounds=1, slope=1, raw skill0=0.336%, cal skill0=-0.208%; 2.7s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\endpoint-fold02\metrics.json`.

- [2026-12-06T17:42:23+07:00] Fit `normalized` fold 2/9: rounds=1, slope=0, raw skill0=-0.101%, cal skill0=-0.251%; 2.6s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\normalized-fold02\metrics.json`.

- [2026-12-06T17:42:25+07:00] Fit `barrier_long` fold 2/9: rounds=3, slope=1, raw skill0=11.001%, cal skill0=10.473%; 2.7s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_long-fold02\metrics.json`.

- [2026-12-06T17:42:28+07:00] Fit `barrier_short` fold 2/9: rounds=4, slope=1, raw skill0=13.737%, cal skill0=13.095%; 2.7s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_short-fold02\metrics.json`.

- [2026-12-06T17:42:32+07:00] Fit `endpoint` fold 3/9: rounds=26, slope=1, raw skill0=-6.116%, cal skill0=-7.286%; 3.5s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\endpoint-fold03\metrics.json`.

- [2026-12-06T17:42:35+07:00] Fit `normalized` fold 3/9: rounds=1, slope=1, raw skill0=-0.301%, cal skill0=0.130%; 2.9s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\normalized-fold03\metrics.json`.

- [2026-12-06T17:42:38+07:00] Fit `barrier_long` fold 3/9: rounds=17, slope=1, raw skill0=14.509%, cal skill0=14.332%; 3.3s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_long-fold03\metrics.json`.

- [2026-12-06T17:42:41+07:00] Fit `barrier_short` fold 3/9: rounds=13, slope=1, raw skill0=16.470%, cal skill0=16.483%; 3.1s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_short-fold03\metrics.json`.

- [2026-12-06T17:42:44+07:00] Fit `endpoint` fold 4/9: rounds=2, slope=1, raw skill0=0.019%, cal skill0=-1.299%; 3.2s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\endpoint-fold04\metrics.json`.

- [2026-12-06T17:42:48+07:00] Fit `normalized` fold 4/9: rounds=3, slope=0, raw skill0=-0.283%, cal skill0=-1.059%; 3.3s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\normalized-fold04\metrics.json`.

- [2026-12-06T17:42:51+07:00] Fit `barrier_long` fold 4/9: rounds=16, slope=1, raw skill0=19.625%, cal skill0=19.572%; 3.5s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_long-fold04\metrics.json`.

- [2026-12-06T17:42:55+07:00] Fit `barrier_short` fold 4/9: rounds=46, slope=1, raw skill0=7.238%, cal skill0=7.462%; 3.9s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_short-fold04\metrics.json`.

- [2026-12-06T17:42:59+07:00] Fit `endpoint` fold 5/9: rounds=2, slope=1, raw skill0=-0.384%, cal skill0=0.110%; 3.5s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\endpoint-fold05\metrics.json`.

- [2026-12-06T17:43:02+07:00] Fit `normalized` fold 5/9: rounds=2, slope=0.3563, raw skill0=-0.228%, cal skill0=0.362%; 3.6s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\normalized-fold05\metrics.json`.

- [2026-12-06T17:43:06+07:00] Fit `barrier_long` fold 5/9: rounds=1, slope=1, raw skill0=8.834%, cal skill0=9.317%; 3.5s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_long-fold05\metrics.json`.

- [2026-12-06T17:43:09+07:00] Fit `barrier_short` fold 5/9: rounds=3, slope=1, raw skill0=-1.441%, cal skill0=-0.636%; 3.6s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_short-fold05\metrics.json`.

- [2026-12-06T17:43:13+07:00] Fit `endpoint` fold 6/9: rounds=3, slope=0, raw skill0=-1.152%, cal skill0=-2.870%; 3.8s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\endpoint-fold06\metrics.json`.

- [2026-12-06T17:43:17+07:00] Fit `normalized` fold 6/9: rounds=1, slope=0, raw skill0=0.013%, cal skill0=-2.870%; 3.9s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\normalized-fold06\metrics.json`.

- [2026-12-06T17:43:21+07:00] Fit `barrier_long` fold 6/9: rounds=2, slope=0, raw skill0=9.192%, cal skill0=7.547%; 3.9s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_long-fold06\metrics.json`.

- [2026-12-06T17:43:25+07:00] Fit `barrier_short` fold 6/9: rounds=1, slope=0, raw skill0=10.097%, cal skill0=7.079%; 3.9s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_short-fold06\metrics.json`.

- [2026-12-06T17:43:29+07:00] Fit `endpoint` fold 7/9: rounds=1, slope=0.678, raw skill0=-0.031%, cal skill0=-0.018%; 4.3s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\endpoint-fold07\metrics.json`.

- [2026-12-06T17:43:34+07:00] Fit `normalized` fold 7/9: rounds=4, slope=0.8508, raw skill0=0.125%, cal skill0=0.116%; 4.3s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\normalized-fold07\metrics.json`.

- [2026-12-06T17:43:38+07:00] Fit `barrier_long` fold 7/9: rounds=1, slope=1, raw skill0=7.840%, cal skill0=7.811%; 4.3s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_long-fold07\metrics.json`.

- [2026-12-06T17:43:42+07:00] Fit `barrier_short` fold 7/9: rounds=1, slope=1, raw skill0=7.703%, cal skill0=7.726%; 4.3s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_short-fold07\metrics.json`.

- [2026-12-06T17:43:47+07:00] Fit `endpoint` fold 8/9: rounds=1, slope=1, raw skill0=-0.216%, cal skill0=0.188%; 4.6s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\endpoint-fold08\metrics.json`.

- [2026-12-06T17:43:52+07:00] Fit `normalized` fold 8/9: rounds=4, slope=1, raw skill0=-0.649%, cal skill0=0.161%; 4.6s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\normalized-fold08\metrics.json`.

- [2026-12-06T17:43:56+07:00] Fit `barrier_long` fold 8/9: rounds=1, slope=0, raw skill0=11.847%, cal skill0=12.016%; 4.5s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_long-fold08\metrics.json`.

- [2026-12-06T17:44:01+07:00] Fit `barrier_short` fold 8/9: rounds=1, slope=0, raw skill0=18.550%, cal skill0=18.875%; 4.5s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_short-fold08\metrics.json`.

- [2026-12-06T17:44:06+07:00] Fit `endpoint` fold 9/9: rounds=24, slope=1, raw skill0=0.078%, cal skill0=-0.743%; 5.4s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\endpoint-fold09\metrics.json`.

- [2026-12-06T17:44:11+07:00] Fit `normalized` fold 9/9: rounds=3, slope=1, raw skill0=-0.008%, cal skill0=-1.390%; 4.8s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\normalized-fold09\metrics.json`.

- [2026-12-06T17:44:17+07:00] Fit `barrier_long` fold 9/9: rounds=66, slope=1, raw skill0=16.981%, cal skill0=16.851%; 6.2s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_long-fold09\metrics.json`.

- [2026-12-06T17:44:23+07:00] Fit `barrier_short` fold 9/9: rounds=44, slope=1, raw skill0=14.784%, cal skill0=14.568%; 5.8s; receipt `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\models\barrier_short-fold09\metrics.json`.

- [2026-12-06T17:44:23+07:00] Đã xong 36 return/payoff heads V4; chưa kết luận PnL trước khi replay tài khoản.

- [2026-12-06T17:44:40+07:00] Bắt đầu 24 account cases, base/stress và 4 tháng reset, dùng ledger V2; không retrain trong evaluate.

- [2026-12-06T17:44:48+07:00] Account `endpoint-raw-v2_actor-conservative`: net=-14.7106, stress=-15.0145, DD=3.540%, trades=2; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-raw-v2_actor-conservative.json`.

- [2026-12-06T17:44:49+07:00] Inner diagnostic fold 2: chạy đủ 200 rounds, best=1, RMSE best=0.76182, last=0.91255; không dùng outer để chọn.

- [2026-12-06T17:44:53+07:00] Inner diagnostic fold 6: chạy đủ 200 rounds, best=3, RMSE best=1.19994, last=1.38462; không dùng outer để chọn.

- [2026-12-06T17:44:57+07:00] Account `endpoint-raw-v2_actor-balanced`: net=-25.1506, stress=-27.5090, DD=5.854%, trades=2; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-raw-v2_actor-balanced.json`.

- [2026-12-06T17:45:05+07:00] Account `endpoint-calibrated-v2_actor-conservative`: net=-30.1529, stress=-25.1013, DD=4.105%, trades=3; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-calibrated-v2_actor-conservative.json`.

- [2026-12-06T17:45:13+07:00] Account `endpoint-calibrated-v2_actor-balanced`: net=-68.1444, stress=-61.3592, DD=8.045%, trades=3; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-calibrated-v2_actor-balanced.json`.

- [2026-12-06T17:45:22+07:00] Account `endpoint-shrunk_zero-v2_actor-conservative`: net=-14.7106, stress=-15.0145, DD=3.540%, trades=2; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-shrunk_zero-v2_actor-conservative.json`.

- [2026-12-06T17:45:30+07:00] Account `endpoint-shrunk_zero-v2_actor-balanced`: net=-25.1506, stress=-27.5090, DD=5.854%, trades=2; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-shrunk_zero-v2_actor-balanced.json`.

- [2026-12-06T17:45:38+07:00] Account `normalized-raw-v2_actor-conservative`: net=0.0000, stress=0.0000, DD=0.000%, trades=0; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\normalized-raw-v2_actor-conservative.json`.

- [2026-12-06T17:45:45+07:00] Account `normalized-raw-v2_actor-balanced`: net=0.0000, stress=0.0000, DD=0.000%, trades=0; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\normalized-raw-v2_actor-balanced.json`.

- [2026-12-06T17:45:53+07:00] Account `normalized-calibrated-v2_actor-conservative`: net=0.0000, stress=0.0000, DD=0.000%, trades=0; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\normalized-calibrated-v2_actor-conservative.json`.

- [2026-12-06T17:46:01+07:00] Account `normalized-calibrated-v2_actor-balanced`: net=0.0000, stress=0.0000, DD=0.000%, trades=0; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\normalized-calibrated-v2_actor-balanced.json`.

- [2026-12-06T17:46:09+07:00] Account `normalized-shrunk_zero-v2_actor-conservative`: net=0.0000, stress=0.0000, DD=0.000%, trades=0; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\normalized-shrunk_zero-v2_actor-conservative.json`.

- [2026-12-06T17:46:17+07:00] Account `normalized-shrunk_zero-v2_actor-balanced`: net=0.0000, stress=0.0000, DD=0.000%, trades=0; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\normalized-shrunk_zero-v2_actor-balanced.json`.

- [2026-12-06T17:46:21+07:00] Account `endpoint-raw-finite_barrier-conservative`: net=-46.2044, stress=-44.2428, DD=4.795%, trades=166; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-raw-finite_barrier-conservative.json`.

- [2026-12-06T17:46:26+07:00] Account `endpoint-raw-finite_barrier-balanced`: net=-88.0475, stress=-79.9532, DD=9.003%, trades=166; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-raw-finite_barrier-balanced.json`.

- [2026-12-06T17:46:30+07:00] Account `endpoint-calibrated-finite_barrier-conservative`: net=-47.6250, stress=-45.6841, DD=4.936%, trades=223; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-calibrated-finite_barrier-conservative.json`.

- [2026-12-06T17:46:35+07:00] Account `endpoint-calibrated-finite_barrier-balanced`: net=-94.1517, stress=-82.7932, DD=9.606%, trades=223; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-calibrated-finite_barrier-balanced.json`.

- [2026-12-06T17:46:39+07:00] Account `endpoint-shrunk_zero-finite_barrier-conservative`: net=-46.2044, stress=-44.2428, DD=4.795%, trades=166; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-shrunk_zero-finite_barrier-conservative.json`.

- [2026-12-06T17:46:44+07:00] Account `endpoint-shrunk_zero-finite_barrier-balanced`: net=-88.0475, stress=-79.9532, DD=9.003%, trades=166; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\endpoint-shrunk_zero-finite_barrier-balanced.json`.

- [2026-12-06T17:46:48+07:00] Account `barrier_payoff-raw-finite_barrier-conservative`: net=1.0681, stress=0.0000, DD=0.028%, trades=1; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\barrier_payoff-raw-finite_barrier-conservative.json`.

- [2026-12-06T17:46:53+07:00] Account `barrier_payoff-raw-finite_barrier-balanced`: net=4.2713, stress=0.0000, DD=0.110%, trades=1; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\barrier_payoff-raw-finite_barrier-balanced.json`.

- [2026-12-06T17:46:57+07:00] Account `barrier_payoff-calibrated-finite_barrier-conservative`: net=1.8494, stress=0.0000, DD=0.075%, trades=5; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\barrier_payoff-calibrated-finite_barrier-conservative.json`.

- [2026-12-06T17:47:02+07:00] Account `barrier_payoff-calibrated-finite_barrier-balanced`: net=6.7601, stress=0.0000, DD=0.300%, trades=5; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\barrier_payoff-calibrated-finite_barrier-balanced.json`.

- [2026-12-06T17:47:07+07:00] Account `barrier_payoff-shrunk_zero-finite_barrier-conservative`: net=1.0681, stress=0.0000, DD=0.028%, trades=1; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\barrier_payoff-shrunk_zero-finite_barrier-conservative.json`.

- [2026-12-06T17:47:12+07:00] Account `barrier_payoff-shrunk_zero-finite_barrier-balanced`: net=4.2713, stress=0.0000, DD=0.110%, trades=1; `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\accounts\barrier_payoff-shrunk_zero-finite_barrier-balanced.json`.

- [2026-12-06T17:47:13+07:00] Hoàn tất 24 account cases. Results `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\results.json`. Đang phân tích, chưa chọn candidate bằng outer PnL.

- [2026-12-06T17:48:35+07:00] Đã tạo báo cáo V4 `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\report-vi.html`; 6/24 net dương, 6/24 không giao dịch. Không commit/push.

- [2026-12-06T17:51:26+07:00] Đã tạo báo cáo V4 `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-local\run-02\report-vi.html`; 6/24 net dương, 6/24 không giao dịch. Không commit/push.

### Bước 8 — chuẩn bị checkpoint theo yêu cầu mới

- Xác nhận nhánh `development/paper-test-models`, remote `github=https://github.com/PhamPhuck5/trade-bot.git`; không tạo nhánh trùng tên, không force push.
- Fresh verification: 18 tests pass trong 4,79s trước checkpoint.
- Thêm báo cáo repo `predictEngine/docs/reports/2026-12-06-v4-local-target-experiments.md` với số liệu/figures nhẹ ở `assets/v4-local-2026-12-06` để GitHub có kết quả đọc được. Không đưa native weights, market data hay cache vào Git.
- Đang kiểm tra độc lập correctness trực tiếp của research checkpoint; lỗi incidental/hardening ghi lại để sau.
- Sau push: thử feature-group ablation trên cùng data h60 và shallow-tree control, đánh giá skill so zero/prior và net payoff trên cùng finite exit plan. Không tối ưu theo outer PnL, không crawl.

- Review độc lập checkpoint: không có lỗi chặn ảnh hưởng run-02. Note để sau: label scan barrier bắt đầu sau entry còn finite replay kiểm tra cả entry mark; ở volatility floor rất thấp, short slip có thể tạo stop ngay entry. Run-02 không bị ảnh hưởng: min sigma 0,00015483114 > ngưỡng liên quan 0,000100010001, không có row rơi vào edge case. Không mở vòng hardening vì lỗi không nằm trong dữ liệu đang thử.

### Bước 9 — checkpoint đã push, bắt đầu cải thiện tiếp local

- Commit đã push: **`4a967b2f54bf59b5b9f2b23df27526c85d26e892`**, GitHub branch `development/paper-test-models`. Đã xác nhận remote SHA = HEAD, working tree sạch sau push.
- Commit gồm 21 files code/tests/changelog/report + nhẹ artifacts; không có raw data/cache/native weights.
- Từ bước này chỉ sửa và thử nghiệm local, chưa commit/push tiếp.
- Thiết kế predeclared ablation: target LONG/SHORT barrier net payoff h60 của run-02; risk/cost/folds/1441 purge/calibration/finite actor giữ nguyên. Các biến thể: full404 control (tái dùng model run-02), BTC-only, bỏ activity/flow/volume, bỏ >=1440m features, full404 với max_depth 3 (chỉ đổi depth6→3).
- Nhóm flow/activity/volume được định nghĩa từ tên feature, không dùng outcome: taker imbalance, aggregate flow, log quote/trade intensity, event notional/share, trades/aggregate, relative volume/intensity. Cross-asset = toàn bộ ETH/SOL. Khung dài = 1440/10080 phút kể cả relative/correlation.
- Train hai payoff heads × 9 folds × 4 variants mới = 72 heads; full control 18 heads tái dùng. Chấm raw/calibrated, conservative/balanced, cùng costs và monthly reset. Không chọn TP/SL, thresholds hoặc feature theo outer PnL. Không gọi development đã nhìn nhiều lần là independent OOS.
- Kết quả mới: `<workspace>/outputs/predict-engine-v4-ablation/run-01`; code/tests mới trong `research_targets_v4` và tests. Cập nhật log sau mỗi bước, giữ nguyên run-02.

- [2026-12-06T18:00:01+07:00] Ablation: feature counts full=404, btc_only=128, no_flow=221, no_long=282, shallow=404; 72 new heads, full control reused; no market download.

- [2026-12-06T18:00:03+07:00] Ablation `btc_only` long fold1/9: rounds=22, raw skill_prior=0.138%; 1.6s.

- [2026-12-06T18:00:04+07:00] Ablation `btc_only` short fold1/9: rounds=11, raw skill_prior=-0.077%; 1.1s.

- [2026-12-06T18:00:06+07:00] Ablation `btc_only` long fold2/9: rounds=92, raw skill_prior=0.552%; 2.0s.

- [2026-12-06T18:00:08+07:00] Ablation `btc_only` short fold2/9: rounds=60, raw skill_prior=0.804%; 1.8s.

- [2026-12-06T18:00:09+07:00] Ablation `btc_only` long fold3/9: rounds=18, raw skill_prior=-1.721%; 1.5s.

- [2026-12-06T18:00:11+07:00] Ablation `btc_only` short fold3/9: rounds=32, raw skill_prior=-0.582%; 1.8s.

- [2026-12-06T18:00:13+07:00] Ablation `btc_only` long fold4/9: rounds=4, raw skill_prior=-0.214%; 1.4s.

- [2026-12-06T18:00:14+07:00] Ablation `btc_only` short fold4/9: rounds=1, raw skill_prior=-0.038%; 1.5s.

- [2026-12-06T18:00:16+07:00] Ablation `btc_only` long fold5/9: rounds=2, raw skill_prior=-0.371%; 1.7s.

- [2026-12-06T18:00:18+07:00] Ablation `btc_only` short fold5/9: rounds=1, raw skill_prior=-0.116%; 1.6s.

- [2026-12-06T18:00:19+07:00] Ablation `btc_only` long fold6/9: rounds=1, raw skill_prior=-0.042%; 1.8s.

- [2026-12-06T18:00:21+07:00] Ablation `btc_only` short fold6/9: rounds=1, raw skill_prior=-0.024%; 1.7s.

- [2026-12-06T18:00:24+07:00] Ablation `btc_only` long fold7/9: rounds=46, raw skill_prior=0.179%; 2.6s.

- [2026-12-06T18:00:26+07:00] Ablation `btc_only` short fold7/9: rounds=29, raw skill_prior=-0.257%; 2.2s.

- [2026-12-06T18:00:28+07:00] Ablation `btc_only` long fold8/9: rounds=37, raw skill_prior=-0.042%; 2.3s.

- [2026-12-06T18:00:30+07:00] Ablation `btc_only` short fold8/9: rounds=6, raw skill_prior=0.048%; 2.1s.

- [2026-12-06T18:00:33+07:00] Ablation `btc_only` long fold9/9: rounds=10, raw skill_prior=-0.151%; 2.5s.

- [2026-12-06T18:00:35+07:00] Ablation `btc_only` short fold9/9: rounds=23, raw skill_prior=-0.484%; 2.5s.

- [2026-12-06T18:00:38+07:00] Ablation `no_flow` long fold1/9: rounds=34, raw skill_prior=1.005%; 2.2s.

- [2026-12-06T18:00:39+07:00] Ablation `no_flow` short fold1/9: rounds=6, raw skill_prior=0.485%; 1.6s.

- [2026-12-06T18:00:42+07:00] Ablation `no_flow` long fold2/9: rounds=23, raw skill_prior=0.801%; 2.3s.

- [2026-12-06T18:00:44+07:00] Ablation `no_flow` short fold2/9: rounds=48, raw skill_prior=1.443%; 2.5s.

- [2026-12-06T18:00:48+07:00] Ablation `no_flow` long fold3/9: rounds=101, raw skill_prior=-2.375%; 3.3s.

- [2026-12-06T18:00:50+07:00] Ablation `no_flow` short fold3/9: rounds=14, raw skill_prior=0.226%; 2.1s.

- [2026-12-06T18:00:53+07:00] Ablation `no_flow` long fold4/9: rounds=62, raw skill_prior=-8.267%; 3.1s.

- [2026-12-06T18:00:56+07:00] Ablation `no_flow` short fold4/9: rounds=46, raw skill_prior=-4.597%; 2.7s.

- [2026-12-06T18:00:58+07:00] Ablation `no_flow` long fold5/9: rounds=2, raw skill_prior=0.019%; 2.5s.

- [2026-12-06T18:01:01+07:00] Ablation `no_flow` short fold5/9: rounds=1, raw skill_prior=-0.159%; 2.6s.

- [2026-12-06T18:01:04+07:00] Ablation `no_flow` long fold6/9: rounds=2, raw skill_prior=0.013%; 2.9s.

- [2026-12-06T18:01:06+07:00] Ablation `no_flow` short fold6/9: rounds=1, raw skill_prior=-0.016%; 2.2s.

- [2026-12-06T18:01:09+07:00] Ablation `no_flow` long fold7/9: rounds=2, raw skill_prior=0.005%; 2.3s.

- [2026-12-06T18:01:11+07:00] Ablation `no_flow` short fold7/9: rounds=7, raw skill_prior=-0.108%; 2.3s.

- [2026-12-06T18:01:14+07:00] Ablation `no_flow` long fold8/9: rounds=34, raw skill_prior=0.329%; 2.7s.

- [2026-12-06T18:01:16+07:00] Ablation `no_flow` short fold8/9: rounds=1, raw skill_prior=0.043%; 2.2s.

- [2026-12-06T18:01:19+07:00] Ablation `no_flow` long fold9/9: rounds=36, raw skill_prior=-0.794%; 2.9s.

- [2026-12-06T18:01:22+07:00] Ablation `no_flow` short fold9/9: rounds=28, raw skill_prior=-0.496%; 2.6s.

- [2026-12-06T18:01:23+07:00] Ablation `no_long` long fold1/9: rounds=1, raw skill_prior=-0.131%; 1.5s.

- [2026-12-06T18:01:25+07:00] Ablation `no_long` short fold1/9: rounds=1, raw skill_prior=-0.159%; 1.6s.

- [2026-12-06T18:01:28+07:00] Ablation `no_long` long fold2/9: rounds=95, raw skill_prior=-0.216%; 2.8s.

- [2026-12-06T18:01:30+07:00] Ablation `no_long` short fold2/9: rounds=95, raw skill_prior=-0.143%; 2.8s.

- [2026-12-06T18:01:32+07:00] Ablation `no_long` long fold3/9: rounds=4, raw skill_prior=0.093%; 1.9s.

- [2026-12-06T18:01:35+07:00] Ablation `no_long` short fold3/9: rounds=19, raw skill_prior=0.135%; 2.2s.

- [2026-12-06T18:01:37+07:00] Ablation `no_long` long fold4/9: rounds=5, raw skill_prior=-0.214%; 2.2s.

- [2026-12-06T18:01:39+07:00] Ablation `no_long` short fold4/9: rounds=8, raw skill_prior=-0.024%; 2.2s.

- [2026-12-06T18:01:42+07:00] Ablation `no_long` long fold5/9: rounds=1, raw skill_prior=-0.068%; 2.4s.

- [2026-12-06T18:01:44+07:00] Ablation `no_long` short fold5/9: rounds=9, raw skill_prior=0.092%; 2.5s.

- [2026-12-06T18:01:47+07:00] Ablation `no_long` long fold6/9: rounds=2, raw skill_prior=-0.034%; 2.6s.

- [2026-12-06T18:01:50+07:00] Ablation `no_long` short fold6/9: rounds=5, raw skill_prior=-0.070%; 2.7s.

- [2026-12-06T18:01:52+07:00] Ablation `no_long` long fold7/9: rounds=1, raw skill_prior=-0.001%; 2.7s.

- [2026-12-06T18:01:55+07:00] Ablation `no_long` short fold7/9: rounds=2, raw skill_prior=0.118%; 2.8s.

- [2026-12-06T18:01:59+07:00] Ablation `no_long` long fold8/9: rounds=27, raw skill_prior=-0.314%; 3.3s.

- [2026-12-06T18:02:02+07:00] Ablation `no_long` short fold8/9: rounds=11, raw skill_prior=0.017%; 3.0s.

- [2026-12-06T18:02:05+07:00] Ablation `no_long` long fold9/9: rounds=1, raw skill_prior=0.010%; 3.3s.

- [2026-12-06T18:02:08+07:00] Ablation `no_long` short fold9/9: rounds=11, raw skill_prior=-0.157%; 3.5s.

- [2026-12-06T18:02:11+07:00] Ablation `shallow` long fold1/9: rounds=14, raw skill_prior=0.032%; 2.0s.

- [2026-12-06T18:02:13+07:00] Ablation `shallow` short fold1/9: rounds=34, raw skill_prior=0.163%; 2.3s.

- [2026-12-06T18:02:15+07:00] Ablation `shallow` long fold2/9: rounds=31, raw skill_prior=0.959%; 2.4s.

- [2026-12-06T18:02:18+07:00] Ablation `shallow` short fold2/9: rounds=32, raw skill_prior=0.855%; 2.3s.

- [2026-12-06T18:02:21+07:00] Ablation `shallow` long fold3/9: rounds=82, raw skill_prior=-0.717%; 3.1s.

- [2026-12-06T18:02:23+07:00] Ablation `shallow` short fold3/9: rounds=48, raw skill_prior=0.586%; 2.7s.

- [2026-12-06T18:02:26+07:00] Ablation `shallow` long fold4/9: rounds=45, raw skill_prior=-1.962%; 2.9s.

- [2026-12-06T18:02:30+07:00] Ablation `shallow` short fold4/9: rounds=68, raw skill_prior=-1.658%; 3.3s.

- [2026-12-06T18:02:33+07:00] Ablation `shallow` long fold5/9: rounds=1, raw skill_prior=-0.083%; 2.9s.

- [2026-12-06T18:02:36+07:00] Ablation `shallow` short fold5/9: rounds=1, raw skill_prior=-0.153%; 3.1s.

- [2026-12-06T18:02:39+07:00] Ablation `shallow` long fold6/9: rounds=10, raw skill_prior=-1.613%; 3.4s.

- [2026-12-06T18:02:43+07:00] Ablation `shallow` short fold6/9: rounds=1, raw skill_prior=0.020%; 3.3s.

- [2026-12-06T18:02:46+07:00] Ablation `shallow` long fold7/9: rounds=1, raw skill_prior=0.003%; 3.6s.

- [2026-12-06T18:02:50+07:00] Ablation `shallow` short fold7/9: rounds=1, raw skill_prior=0.002%; 3.7s.

- [2026-12-06T18:02:52+07:00] Bước 10: 3 tests ablation đã GREEN (6,75s), gồm nhóm feature giữ đúng thứ tự, shallow chỉ đổi depth và chọn side trước khi đọc outcome. Train72 heads đang chạy; full control18 heads tái dùng. Các thay đổi mới sau checkpoint4a967b2 chỉ ở local. Lệnh resume: python -X utf8 -m predict_engine.research_targets_v4.ablation; sau khi training_complete: python -X utf8 -m predict_engine.research_targets_v4.ablation_evaluate. Output outputs/predict-engine-v4-ablation/run-01.

- [2026-12-06T18:02:54+07:00] Ablation `shallow` long fold8/9: rounds=24, raw skill_prior=0.139%; 4.2s.

- [2026-12-06T18:02:58+07:00] Ablation `shallow` short fold8/9: rounds=1, raw skill_prior=0.021%; 3.7s.

- [2026-12-06T18:03:03+07:00] Ablation `shallow` long fold9/9: rounds=62, raw skill_prior=-0.205%; 4.7s.

- [2026-12-06T18:03:07+07:00] Ablation `shallow` short fold9/9: rounds=68, raw skill_prior=-0.154%; 4.7s.

- [2026-12-06T18:03:07+07:00] Ablation training complete: 72 heads; output `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-ablation\run-01`; next capital evaluation.

- [2026-12-06T18:03:35+07:00] Ablation account `full-raw-conservative`: net=1.0681, stress=0.0000, trades=1, DD=0.028%.

- [2026-12-06T18:03:38+07:00] Ablation account `full-raw-balanced`: net=4.2713, stress=0.0000, trades=1, DD=0.110%.

- [2026-12-06T18:03:42+07:00] Ablation account `full-calibrated-conservative`: net=1.8494, stress=0.0000, trades=5, DD=0.075%.

- [2026-12-06T18:03:45+07:00] Ablation account `full-calibrated-balanced`: net=6.7601, stress=0.0000, trades=5, DD=0.300%.

- [2026-12-06T18:03:48+07:00] Ablation account `btc_only-raw-conservative`: net=-18.1095, stress=-9.4730, trades=47, DD=2.409%.

- [2026-12-06T18:03:52+07:00] Ablation account `btc_only-raw-balanced`: net=-26.3453, stress=-17.6076, trades=47, DD=4.037%.

- [2026-12-06T18:03:55+07:00] Ablation account `btc_only-calibrated-conservative`: net=-23.0999, stress=-11.8145, trades=52, DD=2.938%.

- [2026-12-06T18:03:58+07:00] Ablation account `btc_only-calibrated-balanced`: net=-30.2720, stress=-18.1180, trades=52, DD=4.488%.

- [2026-12-06T18:04:02+07:00] Ablation account `no_flow-raw-conservative`: net=-19.1010, stress=-18.2421, trades=65, DD=2.154%.

- [2026-12-06T18:04:05+07:00] Ablation account `no_flow-raw-balanced`: net=-25.3048, stress=-34.1926, trades=65, DD=3.245%.

- [2026-12-06T18:04:08+07:00] Ablation account `no_flow-calibrated-conservative`: net=-17.8110, stress=-20.1764, trades=65, DD=2.159%.

- [2026-12-06T18:04:12+07:00] Ablation account `no_flow-calibrated-balanced`: net=-21.8926, stress=-34.8186, trades=65, DD=3.359%.

- [2026-12-06T18:04:15+07:00] Ablation account `no_long-raw-conservative`: net=-0.9057, stress=-0.4272, trades=22, DD=0.461%.

- [2026-12-06T18:04:19+07:00] Ablation account `no_long-raw-balanced`: net=-6.9354, stress=-1.7293, trades=22, DD=1.428%.

- [2026-12-06T18:04:22+07:00] Ablation account `no_long-calibrated-conservative`: net=-4.3819, stress=-1.1421, trades=36, DD=0.832%.

- [2026-12-06T18:04:25+07:00] Ablation account `no_long-calibrated-balanced`: net=-5.8183, stress=-6.7017, trades=36, DD=1.665%.

- [2026-12-06T18:04:29+07:00] Ablation account `shallow-raw-conservative`: net=-18.0865, stress=0.9618, trades=26, DD=2.020%.

- [2026-12-06T18:04:32+07:00] Ablation account `shallow-raw-balanced`: net=-26.9996, stress=2.3668, trades=26, DD=2.994%.

- [2026-12-06T18:04:36+07:00] Ablation account `shallow-calibrated-conservative`: net=-19.7400, stress=-0.4039, trades=28, DD=2.132%.

- [2026-12-06T18:04:39+07:00] Ablation account `shallow-calibrated-balanced`: net=-29.5830, stress=-3.0522, trades=28, DD=3.181%.

- [2026-12-06T18:04:39+07:00] Hoàn tất ablation: 20 cases × 6 replays; results `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-ablation\run-01\results.json`.

- [2026-12-06T18:07:12+07:00] Ablation report `C:\Users\ADMIN\Documents\Codex\2026-12-05\referenced-chatgpt-conversation-this-is-an\outputs\predict-engine-v4-ablation\run-01\report-vi.html`; best descriptive case full-calibrated-balanced, net=6.7601, stress=0.0000; not independent OOS.

- [2026-12-06T18:07:18+07:00] Bước 11: ablation hoàn tất72 heads, 20cases gồm4 fullcontrol +16mới, 120replays. Tất cả16case mới âm base; loại nhóm/lowerdepth giảmMSE nhưng mean payoff selected opportunities vẫnâm. Full control replay base/stress error0. Tests kết hợp21pass6,44s. Review độc lập không thấyblocker; verifier cuối sẽ xác nhận72/72rows/hash/nativeCPU và reconciliation. Tiếp theo nếu được yêu cầu: strategy-first/đích xác suất payoff và calibration tại vùng trade; không chọnwinner từstress6trades. Reportlocal outputs/predict-engine-v4-ablation/run-01/report-vi.html. Khôngcommit/push ablation.

- [2026-12-06T18:09:38+07:00] Bước 12 — verification cuối PASS: đủ72 native heads CPU reload maxerror0; toàn bộ72 row counts/maturity/risk/targets khớp full-control;120 replays reconcile; fullcontrolbase/stress parity0;694 episode unit-payoffs khớp nhãn (các profiles/mappings trùng tín hiệu, không là694 trades độc lập), maxerror1,12e-16; 10V3producer và5ledgerV2files không đổi. Tests21pass6,44s. GitHub/HEAD vẫn4a967b2; chỉ changelog +3 module ablation +1test local, khôngcommit/push thêm. Verifier workspace/work/predict-engine-v4-local/verify_ablation.py; outputverification.json. Lượt ablation hoàn tất, chưa có candidate tốt hơn về tiền. Nếu tiếp tục: strategy-first hoặc probability/payoff calibration ở vùng trade theo protocol mới; không search rộng bằngouterPnL hoặc mởOOS. Verifier run-02 cũ có assertHEAD trướccheckpoint02a77 nên làreceipt lịch sử; dùng verifierablation cho trạng thái hiện tại.

- [2026-12-06T19:08:36+07:00] Bước 13 — trả lời accuracy bằng diagnostic đọc OOF, không retrain: 34.911 matured h60 rows, 9 folds. Endpoint direction raw49,159%/cal50,440%; normalized raw49,600%/cal50,377%; alwaysUP cùng mẫu50,225%, inner-prior49,775%. Không có label return đúng0. Mapping regression thành3lớp±15bp: endpointcal accuracy41,420%/balanced33,312%; normalizedcal41,772%/33,333%, alwaysFLAT41,772%. Chỉ là diagnostic, không phải head classifier mới; labels overlap, chưa có significance test/OOS mới. AccuracyJSON workspace/outputs/predict-engine-accuracy-check/accuracy.json. Các hướng classifier payoff/strategy-first/regime/sampling là đề xuất chưa triển khai, không hiểu là đã cải thiện.

- [2026-12-06T19:20:58+07:00] Bước 14 — bắt đầu thử xác suất có lời h60 và độ lớn payoff theo side. Output `D:\agent\predict-engine-v4-continuation\outputs\probability-payoff\run-01`.

- [2026-12-06T19:21:26+07:00] Bước 14 — bắt đầu thử xác suất có lời h60 và độ lớn payoff theo side. Output `D:\agent\predict-engine-v4-continuation\outputs\probability-payoff\run-02`.

- [2026-12-06T19:21:34+07:00] Payoff probability h60: fold 1/9 đã fit, hiệu chỉnh và kiểm tra reload 6 heads.

- [2026-12-06T19:21:44+07:00] Payoff probability h60: fold 2/9 đã fit, hiệu chỉnh và kiểm tra reload 6 heads.

- [2026-12-06T19:21:54+07:00] Payoff probability h60: fold 3/9 đã fit, hiệu chỉnh và kiểm tra reload 6 heads.

- [2026-12-06T19:22:05+07:00] Payoff probability h60: fold 4/9 đã fit, hiệu chỉnh và kiểm tra reload 6 heads.

- [2026-12-06T19:22:16+07:00] Payoff probability h60: fold 5/9 đã fit, hiệu chỉnh và kiểm tra reload 6 heads.

- [2026-12-06T19:22:27+07:00] Payoff probability h60: fold 6/9 đã fit, hiệu chỉnh và kiểm tra reload 6 heads.

- [2026-12-06T19:22:39+07:00] Payoff probability h60: fold 7/9 đã fit, hiệu chỉnh và kiểm tra reload 6 heads.

- [2026-12-06T19:22:53+07:00] Payoff probability h60: fold 8/9 đã fit, hiệu chỉnh và kiểm tra reload 6 heads.

- [2026-12-06T19:23:07+07:00] Payoff probability h60: fold 9/9 đã fit, hiệu chỉnh và kiểm tra reload 6 heads.

- [2026-12-06T19:23:08+07:00] Bước 16 — bắt đầu strategy-first h60: ba rule cố định và một bộ lọc meta. Output `D:\agent\predict-engine-v4-continuation\outputs\strategy-first\run-01`.

- [2026-12-06T19:23:10+07:00] Payoff probability replay prior-conservative: base=0.0000, stress=0.0000, lệnh=0.

- [2026-12-06T19:23:12+07:00] Payoff probability replay prior-balanced: base=0.0000, stress=0.0000, lệnh=0.

- [2026-12-06T19:23:14+07:00] Strategy-first breakout: rule -94.4602, meta -5.6246 USDT (base).

- [2026-12-06T19:23:14+07:00] Payoff probability replay raw_fixed-conservative: base=-4.1265, stress=0.0000, lệnh=34.

- [2026-12-06T19:23:17+07:00] Payoff probability replay raw_fixed-balanced: base=-16.4298, stress=0.0000, lệnh=34.

- [2026-12-06T19:23:19+07:00] Strategy-first trend: rule -90.6066, meta 0.0000 USDT (base).

- [2026-12-06T19:23:19+07:00] Payoff probability replay calibrated_fixed-conservative: base=-0.0646, stress=0.0000, lệnh=5.

- [2026-12-06T19:23:21+07:00] Payoff probability replay calibrated_fixed-balanced: base=-0.2588, stress=0.0000, lệnh=5.

- [2026-12-06T19:23:24+07:00] Strategy-first vwap_reversion: rule -99.9786, meta 3.9115 USDT (base).

- [2026-12-06T19:23:24+07:00] Bước 17 — hoàn tất strategy-first. Kết quả `D:\agent\predict-engine-v4-continuation\outputs\strategy-first\run-01\results.json`.

- [2026-12-06T19:23:24+07:00] Payoff probability replay calibrated_conditional-conservative: base=-9.0581, stress=-1.8349, lệnh=49.

- [2026-12-06T19:23:26+07:00] Payoff probability replay calibrated_conditional-balanced: base=-32.2904, stress=-7.3284, lệnh=49.

- [2026-12-06T19:23:28+07:00] Payoff probability replay calibrated-conservative: base=1.8494, stress=0.0000, lệnh=5.

- [2026-12-06T19:23:30+07:00] Payoff probability replay calibrated-balanced: base=6.7601, stress=0.0000, lệnh=5.

- [2026-12-06T19:23:30+07:00] Bước 15 — hoàn tất payoff probability và replay base/stress. Kết quả `D:\agent\predict-engine-v4-continuation\outputs\probability-payoff\run-02\results.json`.

- [2026-12-06T19:55:35+07:00] Bước 18 — backtest nhiều range h60/h240/h1440, expanding/rolling và lớp gộp range. Output `D:\agent\predict-engine-v4-continuation\outputs\multi-range\run-01`.

- [2026-12-06T19:55:41+07:00] Multi-range h60: fold 1/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:55:46+07:00] Multi-range h60: fold 2/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:55:52+07:00] Multi-range h60: fold 3/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:55:58+07:00] Multi-range h60: fold 4/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:56:04+07:00] Multi-range h60: fold 5/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:56:10+07:00] Multi-range h60: fold 6/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:56:17+07:00] Multi-range h60: fold 7/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:56:24+07:00] Multi-range h60: fold 8/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:56:27+07:00] Bước 20 — replay action gốc, expiry cố định và vùng giữ size rộng hơn trên cùng forecasts. Output `D:\agent\predict-engine-v4-continuation\outputs\range-actions\run-01`.

- [2026-12-06T19:56:31+07:00] Action h60 original: base=0.45, stress=26.84 USDT, fills=472.

- [2026-12-06T19:56:32+07:00] Multi-range h60: fold 9/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:56:34+07:00] Action h60 fixed_expiry: base=-52.22, stress=-18.89 USDT, fills=500.

- [2026-12-06T19:56:34+07:00] Multi-range h60 endpoint: base=-77.87, stress=-47.26 USDT.

- [2026-12-06T19:56:37+07:00] Action h60 buffered_resize: base=-17.69, stress=8.33 USDT, fills=180.

- [2026-12-06T19:56:37+07:00] Multi-range h60 expanding: base=0.00, stress=0.00 USDT.

- [2026-12-06T19:56:39+07:00] Multi-range h60 rolling: base=0.00, stress=0.00 USDT.

- [2026-12-06T19:56:40+07:00] Action h240 original: base=-35.02, stress=-45.35 USDT, fills=4838.

- [2026-12-06T19:56:42+07:00] Multi-range h60 same_range: base=-1.86, stress=0.00 USDT.

- [2026-12-06T19:56:43+07:00] Action h240 fixed_expiry: base=-84.60, stress=-77.98 USDT, fills=5051.

- [2026-12-06T19:56:44+07:00] Multi-range h60 multi_range: base=-94.99, stress=-98.96 USDT.

- [2026-12-06T19:56:46+07:00] Action h240 buffered_resize: base=-47.25, stress=-38.82 USDT, fills=3773.

- [2026-12-06T19:56:50+07:00] Action h1440 original: base=-77.14, stress=-79.25 USDT, fills=14816.

- [2026-12-06T19:56:51+07:00] Multi-range h240: fold 1/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:56:54+07:00] Action h1440 fixed_expiry: base=-82.37, stress=-84.02 USDT, fills=19101.

- [2026-12-06T19:56:55+07:00] Multi-range h240: fold 2/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:56:58+07:00] Action h1440 buffered_resize: base=-76.38, stress=-79.59 USDT, fills=13938.

- [2026-12-06T19:56:58+07:00] Bước 21 — hoàn tất 18 replay action tại `D:\agent\predict-engine-v4-continuation\outputs\range-actions\run-01`.

- [2026-12-06T19:57:03+07:00] Multi-range h240: fold 3/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:57:09+07:00] Multi-range h240: fold 4/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:57:15+07:00] Multi-range h240: fold 5/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:57:22+07:00] Multi-range h240: fold 6/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:57:29+07:00] Multi-range h240: fold 7/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:57:36+07:00] Multi-range h240: fold 8/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:57:44+07:00] Multi-range h240: fold 9/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:57:46+07:00] Multi-range h240 endpoint: base=-84.76, stress=-88.62 USDT.

- [2026-12-06T19:57:49+07:00] Multi-range h240 expanding: base=-50.16, stress=-65.77 USDT.

- [2026-12-06T19:57:51+07:00] Multi-range h240 rolling: base=-76.18, stress=-75.41 USDT.

- [2026-12-06T19:57:53+07:00] Multi-range h240 same_range: base=-97.11, stress=-82.94 USDT.

- [2026-12-06T19:57:56+07:00] Multi-range h240 multi_range: base=-88.23, stress=-89.61 USDT.

- [2026-12-06T19:58:05+07:00] Multi-range h1440: fold 1/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:58:10+07:00] Multi-range h1440: fold 2/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:58:18+07:00] Multi-range h1440: fold 3/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:58:24+07:00] Multi-range h1440: fold 4/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:58:30+07:00] Multi-range h1440: fold 5/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:58:36+07:00] Multi-range h1440: fold 6/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:58:43+07:00] Multi-range h1440: fold 7/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:58:50+07:00] Multi-range h1440: fold 8/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:58:57+07:00] Multi-range h1440: fold 9/9 đã fit rolling/expanding và chấm các lớp có đủ lịch sử.

- [2026-12-06T19:59:00+07:00] Multi-range h1440 endpoint: base=-69.13, stress=-82.12 USDT.

- [2026-12-06T19:59:02+07:00] Multi-range h1440 expanding: base=-32.68, stress=-73.85 USDT.

- [2026-12-06T19:59:04+07:00] Multi-range h1440 rolling: base=-77.41, stress=-83.30 USDT.

- [2026-12-06T19:59:06+07:00] Multi-range h1440 same_range: base=-83.53, stress=-84.18 USDT.

- [2026-12-06T19:59:09+07:00] Multi-range h1440 multi_range: base=-72.08, stress=-77.08 USDT.

- [2026-12-06T19:59:09+07:00] Bước 19 — hoàn tất so sánh predictor nhiều range tại `D:\agent\predict-engine-v4-continuation\outputs\multi-range\run-01`.

- [2026-12-06T19:59:24+07:00] Bước 22 — xác nhận đối chứng cùng số cơ hội theo từng fold; có bảng market regime tại `D:\agent\predict-engine-v4-continuation\outputs\multi-range\run-01\matched-ranking.json`.

- [2026-12-06T20:00:32+07:00] Bước 22 — xác nhận đối chứng cùng số cơ hội theo từng fold; có bảng market regime tại `D:\agent\predict-engine-v4-continuation\outputs\multi-range\run-01\matched-ranking.json`.

- [2026-12-06T20:00:45+07:00] Ngưỡng score từ fold trước: hoàn tất 12 replay h60 cho endpoint và lớp gộp.

- [2026-12-06T20:00:57+07:00] Ngưỡng score từ fold trước: hoàn tất 12 replay h240 cho endpoint và lớp gộp.

- [2026-12-06T20:01:10+07:00] Ngưỡng score từ fold trước: hoàn tất 12 replay h1440 cho endpoint và lớp gộp.

- [2026-12-06T20:01:10+07:00] Bước 23 — hoàn tất thử ngưỡng chọn lệnh từ quá khứ tại `D:\agent\predict-engine-v4-continuation\outputs\multi-range\run-01\causal-score-gates.json`.

### Bước 24 — lưu cập nhật worktree theo yêu cầu người dùng

- Người dùng yêu cầu commit/push các cập nhật hiện có lên `development/paper-test-models`.
- Phạm vi checkpoint: ablation, probability/payoff, strategy-first, multi-range, range actions/diagnostics, hai file test mới và changelog. Không đưa cache, dữ liệu hoặc model lớn vào Git.
- Kiểm tra trước commit: **24 tests pass trong 14,76s**; compile các module research và tests mới thành công; staged diff không có lỗi whitespace.
- Đây là checkpoint research; lượt này không retrain/backtest lại các kết quả đã ghi ở bước 14–23, không sửa thuật toán hoặc mở OOS.
