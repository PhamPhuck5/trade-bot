# Báo cáo kỹ thuật Predict Engine và quyết định giao dịch

**Mục đích:** cung cấp đủ thông tin để kiểm tra hệ thống dự đoán đang học gì, đầu ra được biến thành giao dịch như thế nào, kết quả nào đã đo được và nên thử thay đổi gì để tìm nguyên nhân hoặc cải thiện.

**Snapshot mã nguồn:** `526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea`, nhánh `development/paper-test-models`, ngày 06/12/2026. Các số tiền bên dưới là **kết quả mô phỏng với vốn 1.000 USDT**, không phải số dư giao dịch thật.

## Mục lục

1. [Kết luận và cách đọc](#ket-luan)
2. [Các phiên bản đang tồn tại](#phien-ban)
3. [Dữ liệu và thời điểm được phép sử dụng](#du-lieu)
4. [Bộ feature đa khung hiện tại](#feature)
5. [Đích học và nhãn UP FLAT DOWN](#target)
6. [Model và quy trình huấn luyện](#training)
7. [Bước hiệu chỉnh dự đoán](#calibration)
8. [Cách chọn hành động và quy mô vốn](#action)
9. [Khớp lệnh và hạch toán](#account)
10. [Chất lượng dự đoán đã đo được](#metrics)
11. [Kết quả vốn và các đối chứng](#pnl)
12. [Nguyên nhân đã xác nhận và giả thuyết](#nguyen-nhan)
13. [Kế hoạch cải thiện theo thứ tự ưu tiên](#cai-thien)
14. [Cách tái hiện và lần theo một quyết định](#tai-hien)
15. [Khả năng serve và trạng thái paper trading](#serving)
16. [Giới hạn và công việc để sau](#gioi-han)
17. [Phụ lục tham số, dữ liệu và nguồn tham chiếu](#phu-luc)

<a id="ket-luan"></a>
## 1. Kết luận và cách đọc

**Bằng chứng hiện tại nghiêng về việc đầu dự báo lợi suất và bước hiệu chỉnh chưa tạo được edge giao dịch ổn định. Bộ hành động cũng có những lựa chọn thiết kế khiến thời gian giữ và giá trị thoát lệnh lệch khỏi ý nghĩa của forecast.** Đây là kết luận trong phạm vi những cấu hình và đối chứng đã chạy, không phải chứng minh rằng mọi policy khác đều không thể khai thác dữ liệu này.

Các phát hiện quan trọng:

1. Cả chín nhóm model–horizon V3 có MSE lợi suất kém hơn mốc dự báo bằng 0, ở cả đầu ra thô và sau hiệu chỉnh. Sau hiệu chỉnh, MSE kém mốc này khoảng **2–33%**. Mốc 0 chỉ dùng để đo model có thêm thông tin hay không; nó không phải model giao dịch được đề xuất.
2. Đầu risk vẫn có thông tin. Ở 60 và 240 phút, cả ba family giảm MSE dự báo risk khoảng **17–36%** so với biến động quan sát trong cửa sổ quá khứ cùng độ dài. Ở một ngày, TCN cải thiện mốc quá khứ khoảng 12%, còn hai model cây kém mốc đó. Vì vậy cần tách vấn đề **dự báo lợi suất** khỏi **dự báo biến động**.
3. Bước hiệu chỉnh có slope bằng 0 trong **27/81 block fold–horizon**. Trong các block này, return sau hiệu chỉnh chỉ còn là một offset từ quá khứ. Điều đó làm mất sự phân biệt giữa từng thời điểm; offset không tự nó chứng minh có alpha.
4. Forecast 60 phút có thể được gia hạn bởi các cập nhật trung tính. Probe tổng hợp giữ vị thế 239 phút; replay thật XGBoost 60 phút có episode dài **26,33 ngày**. Đây là vấn đề ngữ nghĩa giữa kỳ hạn dự đoán, tín hiệu mới và vòng đời vị thế.
5. Kiến trúc đã phức tạp hơn nhưng ngân sách được chọn rất thấp: median đầu return LightGBM là **1 vòng**, XGBoost **2 vòng**; cả chín TCN chọn **1 epoch**. Chưa có đủ learning curve để kết luận nguyên nhân là regularization đúng, overfit, lệch chế độ thị trường hay tiêu chí chọn epoch/round chưa phù hợp.
6. Cả **27 cấu hình V3** đều âm sau chi phí. Các thay đổi chẩn đoán ở calibration và action giảm lỗ trong một số trường hợp nhưng **40 đối chứng thông thường đã thử vẫn không có trường hợp dương**. Không nên coi thay một công thức riêng lẻ là đã giải quyết khả năng kiếm lời.

### Cách dùng báo cáo để điều tra

| Triệu chứng muốn hiểu | Đọc trước | Bằng chứng chính |
|---|---|---|
| Accuracy cao nhưng không kiếm được tiền | Mục 5, 10, 11 | Phân bố lớp, payoff sau phí, baseline 0 |
| Model lớn nhưng dự đoán gần hằng số | Mục 6, 7, 12 | Số round/epoch, slope và offset theo fold |
| Forecast trung tính nhưng vẫn giữ lệnh | Mục 8, 9, 11 | `expires_at`, cost buffer, episode duration |
| Rất nhiều fills nhưng ít trades | Mục 8, 9 | Giảm/tăng từng phần và risk cap |
| Muốn thay feature hoặc model | Mục 4, 13 | Ablation giữ nguyên những phần còn lại |
| Muốn nạp model chạy thật | Mục 14, 15 | Gói native, schema, preprocessing, ví dụ CPU |

**Trạng thái bằng chứng:** “đã đo” là số đọc từ artifact hoặc probe đã thực thi; “suy luận” là cách giải thích phù hợp với những số đó; “đề xuất” là thử nghiệm chưa được xác nhận. Báo cáo không dùng một thay đổi đề xuất như thể nó đã được triển khai.

<a id="phien-ban"></a>
## 2. Các phiên bản đang tồn tại

Không nên gộp các kết quả dưới đây thành một model duy nhất.

| Luồng | Cách dự đoán | Đầu vào | Horizon | Quyết định và mục đích |
|---|---|---|---|---|
| Pipeline chuẩn cũ và Phase 5 | Direction, forward return, realized risk; Primary/Fallback; anomaly và fusion | Catalog `market_v1`, lookback mặc định tối đa 60 phút | 5, 15, 60 phút | Score hợp nhất; simulator cũ dùng hướng vị thế rời rạc; có admission và gate riêng |
| Research V2 | Ridge, HGB, LightGBM return; risk head; LightGBM có thêm quantile | 84 cột gồm giá trị, masks và một phần metadata | 5, 15, 60 phút | Thử bộ chọn exposure liên tục và tài khoản theo vốn |
| Research V3 | LightGBM lớn hơn, GPU XGBoost, TCN đa độ phân giải | 404 feature tĩnh; TCN thêm ba chuỗi đa khung | 60, 240, 1.440 phút | Cùng cơ chế tài khoản V2; quyết định mỗi 5 phút, marks/fills mỗi phút |

**V3 không học trực tiếp nhãn UP/FLAT/DOWN.** Nó học return và log-risk. Vì vậy thay riêng nhãn Direction của luồng cũ sẽ không tự làm thay đổi kết quả V3 hiện tại.

Ở luồng cũ, score có dạng:

```text
score = clip((0.5 × (P(UP) − P(DOWN))
              + 0.5 × tanh(predicted_return / return_scale))
             × risk_multiplier, −1, +1)
```

Score đó không phải xác suất thắng, không phải lợi suất kỳ vọng ròng và không có đơn vị phần trăm. Mapping cũ dùng ngưỡng score để chọn long/short/flat. Score ở vùng giữa có thể đưa target về 0; trạng thái lỗi/gate không đủ điều kiện lại có semantics giữ expiry khác. Không thể đọc “score 0,3” thành “30% tự tin” hay “lãi kỳ vọng 0,3%”. [Mã fusion](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/models/fusion.py#L37-L80), [mapping cũ](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/simulation/policy.py#L8-L31).

Giả định **mỗi lệnh dùng 25% vốn** trong báo cáo vốn đầu tiên là giả định của sidecar chẩn đoán, không phải ràng buộc gốc của Predict Engine. V2/V3 hiện chọn exposure động; 25% chỉ còn là đối chứng khi cần tách tác động của sizing.

<a id="du-lieu"></a>
![Luồng dự đoán và replay](<assets/predict-engine-2026-12-06/pipeline.svg>)

## 3. Dữ liệu và thời điểm được phép sử dụng

### 3.1 Nguồn và phạm vi

Target giao dịch là **BTCUSDT USD-M perpetual**. ETHUSDT và SOLUSDT là tài sản ngữ cảnh, không phải ba vị thế giao dịch đồng thời trong backtest này.

- Dataset frozen: **1.065.336 hàng**, tương ứng 355.112 decision examples nhân ba horizon 5/15/60 phút; không phải 1.065.336 thời điểm độc lập.
- Dataset cũ phủ từ 01/01/2026 01:00 UTC đến 04/09/2026 15:31 UTC.
- Export Historian dùng trong nghiên cứu có 81 artifact thuộc candles, market statistics và funding, cho ba tài sản và chín tháng. Các file xuất đang dùng là dữ liệu **1 phút/PT1M**; higher timeframe trong V3 được tính lại từ các phút đã hoàn tất, theo ý nghĩa ghép nến của Historian.
- V3 chuẩn hóa **304.860 phút cho mỗi tài sản**, tạo 60.971 decision rows ở lịch 5 phút cho train/development.
- Cửa sổ tiền vốn chung: **01/04/2026 09:01 đến 01/08/2026 00:00 giờ Việt Nam**. V3 có 35.027 thời điểm dự đoán trong cửa sổ này và 175.140 marks phút cần thiết, kể cả mark kết thúc.

Danh tính dataset, export, config và seal được ghi ở phụ lục. [Nguồn đọc và kiểm tra dữ liệu](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/source.py#L59-L116).

### 3.2 Phân biệt ba loại thời gian

1. **Thời điểm sự kiện thị trường:** một phút bắt đầu/kết thúc khi nào.
2. **Thời điểm dữ liệu thực sự được nhận hoặc tính xong:** `received_time`/`computed_at` có thể muộn do archive/backfill.
3. **Thời điểm cho phép dùng trong mô phỏng lịch sử:** nghiên cứu hiện giả định phút hoàn tất được dùng ở mốc hoàn tất của nó.

Giả định thứ ba là **historical reenactment**, chưa phải chứng minh feed thật đã cung cấp dữ liệu đúng latency như vậy vào tháng 4–7. Receipt và import lineage được giữ lại để không che mất sự khác biệt này.

Funding trong export có receipt vào tháng 10, còn settlement xảy ra tháng 4–7. Nghiên cứu giữ nguyên thời điểm/mark/rate của settlement để tính cashflow hồi cứu, nhưng **không đưa các bản ghi nhận muộn đó ngược vào feature tháng 4–7**. OI chưa có lịch sử native đủ dùng trong bộ export này; không được bịa hoặc upsample thành quan sát giả.

### 3.3 Kiểm soát quá khứ và tương lai

Các kiểm tra đã thực hiện gồm checksum nguồn, lọc timestamp trước khi materialize thị trường, chỉ dùng candle đóng/statistic final, kiểm tra riêng độ phủ và `source_cutoff` của family trades, và không dùng cutoffs tương lai của OI/funding để chứng nhận family khác.

Feature chỉ dùng lịch sử đã hoàn tất tại quyết định. Future price dùng để tạo **label** khi train/đánh giá, không được đi vào predictor hoặc điều kiện cho phép dự đoán. V3 đối chiếu 93 label 60 phút với dữ liệu guarded gốc: sai lệch lớn nhất khoảng `4,9e−16` cho return và `1,2e−14` cho realized risk.

Kiểm tra future-mutation và label parity hỗ trợ tính đúng của biến đổi đã thử. Chúng không thay thế bằng chứng về latency feed thật hay một cuộc kiểm toán toàn bộ lịch sử nguồn.

### 3.4 Dữ liệu kiểm định cuối cùng

Locked OOS vẫn là **SEALED/NOT_EVALUATED**, từ **05/08/2026 15:32 UTC đến 04/09/2026 15:32 UTC**. Nó chưa được mở trong các thử nghiệm này.

Các fold development đã được xem và dùng cho nhiều nghiên cứu. Số tiền dương trong development, kể cả V2, không phải một ước lượng lợi nhuận từ tập kiểm định cuối cùng chưa đụng tới.

<a id="feature"></a>
## 4. Bộ feature đa khung hiện tại

### 4.1 Feature tĩnh

V3 có **404 cột giá trị**: BTC 128, ETH 138, SOL 138. Các scale là **1, 5, 15, 60, 240, 1.440 và 10.080 phút**. Lookback lớn nhất là bảy ngày; đây là độ dài lịch sử đầu vào, khác với horizon đầu ra.

| Nhóm | Đại lượng đang tính | Ý nghĩa cần kiểm tra |
|---|---|---|
| Giá và hình dạng nến | Return, range, upper/lower wick, vị trí close trong range | Xu hướng, rút chân, breakout và vị trí giá |
| Biến động | Root-sum-square increments, volatility compression | Mức nhiễu/rủi ro; không mặc nhiên là hướng có thể kiếm lời |
| Thanh khoản và cường độ | Quote volume/phút, trade count/phút, relative volume/intensity | Mức hoạt động và thay đổi so với nền quá khứ |
| VWAP và dòng lệnh | Khoảng cách close–VWAP, taker imbalance, aggregate flow | Giá tương đối và áp lực mua/bán quan sát được |
| Cấu trúc giao dịch tổng hợp | Mean event notional, largest event share, underlying trades/aggregate | Quy mô/concentration và cấu trúc hoạt động thực |
| Xu hướng | EMA distance, breakout quá khứ | Trạng thái xu hướng trên nhiều scale |
| Liên tài sản | Return ETH/SOL trừ BTC và correlation tại 15/60/240/1440/10080 phút | Ngữ cảnh thị trường, chưa phải bằng chứng ETH/SOL dẫn dắt BTC |

Ở mỗi tài sản có 14 feature trên scale 1 phút và 19 feature trên mỗi scale còn lại. ETH/SOL có thêm 10 cột so sánh với BTC. Tổng là `3 × (14 + 6×19) + 20 = 404`.

Các định nghĩa cần chú ý khi đối chiếu với thư viện indicator khác:

- Return quá khứ dùng giá mở đầu cửa sổ tới close hiện tại; target tương lai dùng VWAP. Hai đại lượng có vai trò và price proxy khác nhau.
- `realized_vol` V3 là tổng bình phương increments rồi lấy căn; không đồng nhất với `vol_h` population standard deviation của catalog cũ.
- EMA ở đây là **EMA hữu hạn trong n phút**, decay `exp(−3/n)`, được chuẩn hóa và yêu cầu đủ coverage. Nó không phải một EMA vô hạn với mọi quy ước thư viện đều cho cùng kết quả.
- Relative volume/intensity so cửa sổ ngắn khoảng `n/4` với nền n phút. Breakout dùng high quá khứ đã shift, không nhìn high tương lai.
- Feature taker volume và aggregate events lấy từ trường nguồn thực, không suy diễn trade-level statistics từ candle count.

[Công thức feature](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/features.py#L26-L66). Danh sách đủ 404 tên và observed fraction nằm trong [feature inventory](assets/predict-engine-2026-12-06/feature-inventory.json).

### 4.2 Chuỗi cho TCN

| Nhánh | Số bar tối đa | Độ dài mỗi bar | Lịch sử danh nghĩa | Kênh giá trị |
|---|---:|---:|---:|---:|
| Ngắn | 96 | 1 phút | 96 phút | 27 |
| Trong ngày | 96 | 15 phút | 24 giờ | 27 |
| Dài | 42 | 4 giờ | 7 ngày | 27 |

Mỗi bar có chín biến đổi cho từng tài sản: body, range, location, VWAP distance, log quote, log intensity, taker flow, event share và log event size. Ba tài sản tạo 27 kênh.

TCN thêm mask cho từng giá trị: **54 kênh thực đưa vào mỗi nhánh**, và **808 giá trị/mask ở nhánh tĩnh**. Thiếu dữ liệu được chuẩn hóa thành 0 kèm mask 0; không được coi là một quan sát thị trường có giá trị 0. Chuỗi không đủ history hoặc coarse bar mở trước ngân sách bảy ngày được mask. Vì vậy “42 bar” không có nghĩa lúc nào cũng có 42 bar hoàn chỉnh được quan sát.

Các bar 15 phút/4 giờ được gắn mốc kết thúc UTC. Chỉ chọn bar đã đóng ở hoặc trước thời điểm quyết định. Bảng nền được lưu một lần, cửa sổ được gather theo batch; không materialize toàn bộ `N × sequence_length × feature_count`.

### 4.3 Những điều chưa thể kết luận từ 404 cột

Chưa chạy ablation giữ nguyên model, sampling, target và risk processing rồi chỉ thay feature group. Vì vậy chưa thể kết luận “feature dài hạn làm tệ đi”, “cross-asset vô ích” hoặc “càng nhiều feature càng tốt”. V2/V3 thay đổi nhiều yếu tố đồng thời; Mục 13 nêu cách tách chúng.

<a id="target"></a>
## 5. Đích học và nhãn UP FLAT DOWN

### 5.1 Return và risk của V3

Tại thời điểm quyết định t, gọi `P(u)` là VWAP của phút kết thúc tại u:

```text
entry_price     = P(t + 1 phút)
exit_price      = P(t + h + 1 phút)
forward_return  = exit_price / entry_price − 1
label_end_time  = t + h + 1 phút

realized_risk = sqrt(sum từ j=1..h của
                    log(P(t+j+1) / P(t+j))²)
```

Đây là return số học và một proxy biến động thực hiện trên đường đi bằng VWAP. Risk không được annualize; cũng không tự nó là xác suất lỗ, VaR hay một khoảng tin cậy đã hiệu chỉnh.

Ví dụ quyết định lúc 10:00 với h=60: predictor chỉ biết các bar kết thúc đến 10:00; giá vào proxy kết thúc 10:01; giá ra target kết thúc 11:01. Label này chỉ được dùng sau khi kết quả đã hoàn tất. Không dùng bar 10:00–10:01 như một feature biết sẵn lúc 10:00. [Tạo label và split](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/targets.py#L4-L19).

### 5.2 Direction cũ

Direction được gắn từ forward return ở cuối horizon:

```text
UP    nếu return > +0,0015
DOWN  nếu return < −0,0015
FLAT  trong khoảng còn lại
```

15 bp = 0,15%, xuất phát từ round-trip cost 10 bp và safety margin 5 bp của label config cũ. Trong tài khoản nghiên cứu hiện tại, fee 5 bp/chiều cộng slip 1 bp/chiều là khoảng 12 bp round trip trước funding; fee thực tế còn tính trên notional thực thi từng chiều.

Ngưỡng cố định theo chi phí có thể là một cách mô tả endpoint hợp lệ. Vấn đề là nó không mô tả đầy đủ **giá trị của hành động** và tạo phân bố lớp rất khác nhau theo horizon.

| Horizon | DOWN | FLAT | UP | Accuracy always-FLAT |
| --- | --- | --- | --- | --- |
| 5 phút | 6,99% | 86,14% | 6,87% | 86,14% |
| 15 phút | 15,94% | 68,56% | 15,50% | 68,56% |
| 60 phút | 29,52% | 41,86% | 28,62% | 41,86% |

Balanced accuracy là trung bình recall của các lớp. Nếu luôn đoán FLAT và cả ba lớp đều xuất hiện, recall FLAT bằng 1, hai recall còn lại bằng 0: balanced accuracy bằng 33,33%, dù accuracy tổng thể ở 5 phút lên tới 86,14%. [Định nghĩa metric](https://scikit-learn.org/1.7/modules/generated/sklearn.metrics.balanced_accuracy_score.html).

Trong báo cáo Phase 5 cũ, trên population khác của run frozen, model h5 Primary có accuracy khoảng 86,25% so với always-FLAT 86,28%, balanced accuracy 33,91%, recall DOWN 1,16% và UP 0,77%. Các số này không dùng cùng cửa sổ với bảng trên, nên không ghép thành một phép so sánh thay đổi model.

### 5.3 Vì sao đúng hướng cuối kỳ vẫn có thể thua

Probe đã dựng hai đường giá cùng return cuối kỳ +0,20%, đều được gắn UP. Một đường đi êm cho PnL +0,80 USDT; đường còn lại giảm 6% trước khi hồi, khiến tài khoản chạm giới hạn sụt giảm và đóng sớm, PnL −61,13 USDT. Đây là phép thử tổng hợp có cấu hình risk/position đã chọn, không phải hai giao dịch thị trường thật.

Nhãn endpoint không chứa thông tin về excursion, thời điểm chạm stop, thời gian chờ, vị thế sẵn có và chi phí thay đổi vị thế. Cùng dự báo trung tính, tài khoản trống có thể WAIT; tài khoản đang giữ có thể HOLD, REDUCE hoặc CLOSE. Do đó không nên gán cứng `UP→BUY`, `DOWN→SELL`, `FLAT→CLOSE/HOLD` cho mọi trạng thái.

<a id="training"></a>
## 6. Model và quy trình huấn luyện

### 6.1 Chia thời gian

Nghiên cứu dùng chín expanding folds từ Phase 4: train ban đầu khoảng 90 ngày; validation và step 14 ngày. V3 chỉ dự đoán tới cuối cửa sổ tiền vốn, nên fold 9 có phần validation tài chính ngắn hơn.

V3 dùng purge bảo thủ **1.441 phút** cho cả ba horizon. Một hàng outer train phải có `decision_time + 1441 < train_end`. Các prior embargo windows được loại tiếp. Inner train kết thúc trước một boundary cách train_end 14 ngày, có cùng purge; inner tail bắt đầu ở boundary và chỉ chứa các hàng có label đã mature trong outer train.

Trình tự cho từng fold:

1. Chọn outer/inner/tail hoàn toàn trong quá khứ.
2. Fit preprocessing và model inner trên inner train.
3. Chọn round/epoch bằng loss trên inner tail; dùng tail để fit calibration.
4. Refit model từ đầu trên outer train, với số round/epoch đã chọn; preprocessing của refit chỉ nhìn outer train.
5. Dự đoán validation; không dùng target validation để fit model/calibration.
6. Chỉ dùng label đã mature trong bound đánh giá để tính metric. Forecast đủ điều kiện vẫn có thể tồn tại khi label tương lai chưa được chấm.

Train V3 tăng từ **25.632 đến 57.804 decision rows**; không áp sample cap trong run này. V3 có cadence 5 phút; V2 dự đoán mỗi phút. Do label horizon một ngày chồng lấn rất nhiều, khoảng 3.732–3.744 hàng tail không phải hàng nghìn quan sát độc lập. Cỡ mẫu hiệu dụng và khoảng tin cậy blockwise chưa được ước lượng chính thức.

### 6.2 Hai family cây

LightGBM và XGBoost mỗi horizon có hai head riêng: **return** và **log(max(realized_risk, 1e−7))**. Target của từng head được chuẩn hóa bằng mean/std inner train; refit dùng mean/std outer train. Feature NaN được cây xử lý như dữ liệu thiếu; không fit scaler feature toàn dataset.

- **LightGBM:** tối đa 600 rounds cho return; 63 leaves; depth 8; learning rate 0,03; min leaf 100; L2 10; row/feature fraction 0,8; max_bin 127; bốn CPU threads.
- **XGBoost:** `hist`, `device=cuda`; tối đa 800 rounds return; depth 6; rate 0,03; min child weight 30; L2 10; row/column fraction 0,8; max_bin 128; bốn threads.
- Risk head tối đa 140 rounds; early stopping patience 18. Mỗi head có số rounds được chọn riêng.
- Objective return/log-risk đều là hồi quy L2; XGBoost theo RMSE và LightGBM theo l2 trên inner tail.

Số cây tối đa là capacity budget, không phải số cây thực sự đã dùng. [Mã cây](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/trees.py#L41-L58), [LightGBM parameters](https://lightgbm.readthedocs.io/en/stable/Parameters.html), [XGBoost GPU và CPU interoperability](https://xgboost.readthedocs.io/en/stable/gpu/).

### 6.3 TCN đa khung

TCN có ba nhánh causal convolution và một nhánh feature tĩnh:

```text
Mỗi nhánh chuỗi:
54 channels → Conv1d 1×1 → 32 channels
→ 4 residual Conv1d, kernel 3, dilation 1/2/4/8
→ nối hidden cuối chuỗi với mean pooling

Nhánh tĩnh:
808 values/masks → Linear 64 → LayerNorm → GELU → Dropout

Hợp nhất:
64 + 3×64 = 256 → Linear 64 → GELU → Dropout → 6 outputs
```

Sáu output trước giải chuẩn hóa là return cho 60/240/1440 phút và log-risk cho ba horizon đó. Kiến trúc có khoảng **111 nghìn tham số trainable**. Mỗi convolution chỉ pad bên trái; mean pooling vẫn tổng hợp toàn cửa sổ quá khứ được cung cấp.

Feature được chuẩn hóa bằng mean/std tính từ các hàng hoặc bar có mặt trong train, clip về ±12 đơn vị chuẩn hóa, nối thêm masks. Sáu target cũng được chuẩn hóa theo train. Loss là **Smooth L1 trên các output hợp lệ**, trung bình qua các head, không phải trực tiếp PnL. AdamW dùng lr 0,001, weight decay 0,01, batch 256, gradient clipping norm 2, dropout 0,1, tối đa 12 epochs, patience 3. Bản trainer hiện dùng CUDA; loader inference dùng CPU.

L2 và Smooth L1 không có cùng nghiệm tối ưu trong mọi phân phối. Vì thế output return của TCN không tự động là conditional mean chính xác chỉ vì được đặt tên `mean`; việc dùng nó như kỳ vọng lợi suất trong utility là giả định cần kiểm chứng. Tương tự, exponentiating dự báo log-risk không chứng minh nó là conditional variance phù hợp với mọi penalty rủi ro. [Mã TCN](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/tcn.py#L28-L38), [Smooth L1](https://docs.pytorch.org/docs/2.11/generated/torch.nn.SmoothL1Loss.html). TCN là một kiến trúc sequence có cơ sở nghiên cứu chung; [paper TCN](https://arxiv.org/abs/1803.01271) không phải bằng chứng nó sinh lời trong thị trường này.

### 6.4 Ngân sách thực sự được chọn

| Family | Head | Số model | Ít nhất | Median | Nhiều nhất |
| --- | --- | --- | --- | --- | --- |
| lightgbm | mean | 27 | 1 | 1 | 71 |
| lightgbm | logrisk | 27 | 2 | 80 | 137 |
| xgboost | mean | 27 | 1 | 2 | 47 |
| xgboost | logrisk | 27 | 3 | 86 | 139 |
| TCN | joint 6 outputs | 9 | 1 | 1 | 1 |

Đây là một điểm cần điều tra trước khi tăng kích thước model tiếp. Return heads thường chỉ dùng một hoặc hai rounds, trong khi risk heads dùng nhiều rounds hơn. TCN chọn một epoch ở cả chín folds.

Những dữ kiện này **chưa phân biệt được**: model đã tối ưu sau ít bước; overfit rất nhanh; inner tail đổi regime; hay tiêu chí chọn model gộp nhiều task làm dừng trước khi return head học hữu ích. Artifact hiện có số rounds/epochs đã chọn, nhưng không lưu đủ learning curves tách train/validation và từng head để giải thích nguyên nhân. Không nên tự ép 600 trees/12 epochs rồi mặc định sẽ tốt hơn.

### 6.5 Số gói model

Có **63 gói native**: 27 LightGBM + 27 XGBoost + chín TCN joint. Khi bung TCN thành ba horizon, có 81 block fold–horizon để chấm dự báo. Các model dùng seed 42. Run V3 chưa có đánh giá nhiều seed; seed cố định và reload parity không đồng nghĩa đã chứng minh retrain GPU bit-exact trên mọi máy.

<a id="calibration"></a>
## 7. Bước hiệu chỉnh dự đoán

### 7.1 Công thức đang dùng

Trên inner tail, gọi raw return là z và return thực là y:

```text
a = clip(Cov(z,y) / max(Var(z), 1e−14), 0, 1)
b = mean(y) − a × mean(z)
mu_calibrated = a × mu_raw + b

d = median(log(max(realized_risk, 1e−7)) − raw_log_risk)
risk_calibrated = exp(clip(raw_log_risk + d, −16, 1))
```

Đây là shrinkage/bias correction từ quá khứ, không phải một phép đảm bảo calibration đúng trong regime tương lai. Slope bị chặn trong [0,1]. Khi `a=0`, output return bằng b cho mọi thời điểm của block; b là một prior trung bình từ tail, không còn là sự phân biệt theo feature của từng request. [Mã calibration](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/calibration.py#L4-L11).

### 7.2 Điều đã quan sát

- 27/81 block có a=0; TCN60 là 5/9.
- So với raw output, hiệu chỉnh làm MSE return xấu hơn ở cả ba horizon của hai family cây trong run này; nó cải thiện MSE của TCN, nhưng TCN sau hiệu chỉnh vẫn kém baseline 0.
- Đối chứng bỏ hiệu chỉnh return giúp một số account, làm một số khác xấu hơn. Không có cơ sở bỏ calibration cho mọi model.

Một nguy cơ thiết kế là offset từ tail 14 ngày có thể mang thiên hướng tăng/giảm của giai đoạn cũ sang regime mới. Đây là giải thích phù hợp với dữ liệu, chưa phải nguyên nhân duy nhất đã được chứng minh. Muốn kiểm tra phải tách prior và conditional alpha, dùng calibration rolling trong quá khứ và so với identity/zero/train-prior trên giai đoạn ngoài calibration.

### 7.3 Khác biệt risk giữa V2 và V3

V2 dùng learned log-risk head chung, đặt risk ít nhất bằng residual RMSE của inner tail; LightGBM còn có P10/P90 và lấy thêm độ rộng quy đổi sang normal-equivalent scale. V3 hiện chỉ có mean/log-risk heads và log-offset correction, **không có các quantile head hay residual-risk floor tương đương V2**; policy sau đó áp floor 0,0001.

Do đó cùng risk profile không đảm bảo V2/V3 có cùng sizing. Không được quy toàn bộ khác biệt PnL cho việc thêm 404 feature hoặc cho TCN.

Risk trong V3 là forecast của proxy realized variation. Không diễn giải “risk=1%” thành một khoảng tin cậy 68% hoặc xác suất stop-loss đã được kiểm chứng.

<a id="action"></a>
## 8. Cách chọn hành động và quy mô vốn

### 8.1 Input của bộ chọn vị thế

`Forecast` mang thời gian quyết định, available time, expected return, risk, horizon và quality flag. `AccountState` mang equity, số lượng đang giữ, mark price và peak equity.

Trong V3, `quality_ok` được tạo từ tính hữu hạn của feature giá BTC hiện tại. Nó chủ yếu xác nhận input thị trường có thể dùng, **không phải xác nhận model có predictive skill hoặc forecast có edge**. Metadata slope/độ tin cậy model chưa đi thành một trạng thái validity kinh tế riêng vào policy.

### 8.2 Utility hiện tại

Gọi x là exposure mục tiêu, u là exposure hiện tại, mu là return forecast, sigma là risk đã áp floor:

```text
C = fee_rate + slippage
k_turn = C × cost_buffer
k_exit = C + carry_reserve_per_8h × horizon_minutes / 480

U(x) = mu × x
       − 0.5 × risk_aversion × sigma² × x²
       − k_turn × abs(x − u)
       − k_exit × abs(x)

cap = min(max_gross,
          daily_vol_target × sqrt(horizon_minutes / 1440) / sigma)
cap = cap × (1 − drawdown / drawdown_stop)
x nằm trong [−cap, +cap]
```

Với equity không dương hoặc chạm stop, target về 0. Sigma tối thiểu là 0,0001. Default `cost_buffer=1,25`, `carry_reserve_per_8h=0,0001`, `max_gross=1`; các giá trị này nằm trong `PolicyConfig`, không phải tất cả đều hiện ra trong JSON V3.

Solver xét đúng các điểm gãy, biên và stationary points của hàm lõm từng đoạn. Nó không dùng lưới cố định 25/50/100%. **Giải tối ưu đúng theo U không chứng minh U là mục tiêu trading phù hợp.** Khung return/risk/cost là một cách thiết kế optimizer; [nghiên cứu convex trading](https://web.stanford.edu/~boyd/papers/cvx_portfolio.html) cũng tách riêng chất lượng forecast khỏi cách khai thác forecast. [Policy thực tế](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_actions_v2/policy.py#L22-L77).

### 8.3 Ngưỡng mở vị thế và sizing

Khi tài khoản đang flat, input hợp lệ và cap dương, điều kiện bắt đầu có exposure khác 0 là `abs(mu) > k_turn + k_exit`. Với cấu hình cơ sở:

| Horizon | Phí + slip một chiều | Turnover đã buffer | Exit + carry reserve | Ngưỡng mở xấp xỉ |
|---|---:|---:|---:|---:|
| 60 phút | 6 bp | 7,5 bp | 6,125 bp | 13,625 bp |
| 240 phút | 6 bp | 7,5 bp | 6,5 bp | 14 bp |
| 1.440 phút | 6 bp | 7,5 bp | 9 bp | 16,5 bp |

Điều kiện trên chưa đảm bảo giao dịch có lời; nó chỉ mô tả cách optimizer dùng dự đoán. Sau đó magnitude của x phụ thuộc mu, sigma, lambda, cap và vị thế sẵn có. Fractional sizing có thể tạo lệnh rất nhỏ mà sàn thật không chấp nhận.

| Profile | Risk aversion λ | Daily vol target | Drawdown stop |
| --- | --- | --- | --- |
| conservative | 80 | 1,00% | 5,00% |
| balanced | 20 | 2,00% | 10,00% |
| opportunistic | 5 | 4,00% | 20,00% |

Daily volatility target là ngân sách rủi ro ngày trong công thức cap, không phải phần trăm vốn cố định mỗi lệnh. Drawdown stop được latch cho tới khi reset account. Kỳ tháng độc lập reset account; account xuyên suốt không reset tại ranh giới fold.

### 8.4 Action thực tế

Action gồm WAIT, HOLD, OPEN_LONG/SHORT, ADD_LONG/SHORT, REDUCE_LONG/SHORT, CLOSE_LONG/SHORT và REVERSE. Nó được phân loại từ thay đổi exposure/units, không lấy trực tiếp từ một lớp Direction.

Probe cùng `mu=0` cho thấy:

| Exposure đang có | Risk forecast | Mu | Action | Target exposure |
| --- | --- | --- | --- | --- |
| 0,00% | 0,10% | 0 | WAIT | 0,000% |
| 25,00% | 0,10% | 0 | HOLD | 25,000% |
| 25,00% | 1,00% | 0 | REDUCE_LONG | 6,875% |

Với risk thấp, chi phí thoát ngay được buffer 1,25× còn chi phí thoát tương lai không cùng buffer. Sự bất đối xứng này tạo thêm vùng HOLD. Đây là một lựa chọn mô hình hóa cần đánh giá lại, không phải bằng chứng solver tính sai đạo hàm.

### 8.5 Thời hạn tín hiệu và thời gian giữ

Mỗi forecast hợp lệ cập nhật `expires_at = current_time + horizon`, trước khi biết kết quả tối ưu là HOLD hay có edge mới. Forecast trung tính vì vậy vẫn có thể làm mới expiry. Pending order riêng giữ deadline gốc; hai loại deadline này không cùng nghĩa.

Probe một lần mở theo forecast 60 phút, sau đó mu=0 mỗi năm phút, giữ vị thế tới terminal sau **239 phút**. Trong replay XGBoost60 conservative, ba episode kéo dài **243 giờ, 15,25 giờ và 631,83 giờ**. Episode cuối tương đương khoảng 26,33 ngày.

Giữ lâu hơn một horizon không tự động là sai: một policy có thể tái đánh giá và quyết định tiếp tục nếu forecast mới còn giá trị. Vấn đề hiện tại là freshness của dữ liệu, predictive usefulness và validity kinh tế chưa được tách; thao tác refresh không đòi chứng minh edge của lần giữ tiếp theo. [Nhận forecast và gia hạn](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_actions_v2/simulation.py#L102-L123).

<a id="account"></a>
## 9. Khớp lệnh và hạch toán

Quyết định lúc t chỉ được khớp trên bar hoàn tất **sau t**, với VWAP bar đó và slippage bất lợi. Available time được tôn trọng. Nếu bar đến trễ, pending order không bị forecast mới ghi đè mất trước khi có cơ hội khớp; các lỗi loại này đã có regression trước run V3.

Thứ tự sự kiện gồm mark quan sát được, kiểm tra rủi ro/lệnh chờ, fill đủ điều kiện, settlement funding, rồi xử lý forecast mới và expiry. Funding cùng timestamp dùng lượng sau fill; khoảng settlement là `[start,end)`.

Các công thức hạch toán chính:

```text
equity = wallet + quantity × (mark_price − average_entry)
turnover = abs(delta_quantity) × executed_price
fee = turnover × fee_rate
slippage_cost = abs(delta_quantity) × abs(executed_price − reference_VWAP)
funding_cashflow = −quantity_at_event × funding_mark × funding_rate
```

Giá vốn được cập nhật theo lượng khi add; giảm một phần chỉ realize phần đóng; reversal phân bổ chi phí vào episode đóng và episode mở. Số units giữ nguyên giữa các fills. Equity cập nhật theo giá, không tự động rebalance units mỗi mark chỉ để duy trì một tỷ lệ vốn.

Quantity tại fill được giải sao cho target exposure áp trên **equity sau chi phí fill**, thay vì dùng vốn trước phí rồi vô tình vượt trần. Trần gross 1× áp tại fill. Price/funding drift có thể làm exposure đánh dấu vượt nhẹ 1× trước lần giảm kế tiếp; passive reference đã đạt khoảng 1,00010006× ở marks. Không có một bảo đảm vật lý rằng exposure luôn ≤1× giữa mọi quan sát.

Đối soát độc lập dùng signed cashflows:

```text
E_final = E_initial
          + sum(−delta_quantity × executed_price − fee)
          + sum(funding_cashflow)
          + remaining_quantity × final_mark
```

Khi flat cuối kỳ, hạng tử cuối bằng 0. Bằng chứng này hỗ trợ tính nhất quán tiền vốn; nó không chứng minh VWAP là giá chắc chắn khớp được trên sổ lệnh. Chưa có bằng chứng cho kết luận “tài khoản bị cộng tiền sai nên mọi model đều lỗ”. [Hạch toán](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_actions_v2/account.py#L43-L180), [simulator](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_actions_v2/simulation.py#L36-L293).

**Fill khác trade:** add/reduce nhiều lần vẫn có thể thuộc một directional episode. XGBoost60 conservative V3 có 1.045 fills nhưng chỉ ba episode đóng; win rate của episode không phải accuracy mỗi forecast hoặc mỗi fill.

<a id="metrics"></a>
## 10. Chất lượng dự đoán đã đo được

### 10.1 Return

Metric chẩn đoán dùng:

```text
MSE_skill_zero = 1 − mean((prediction − actual_return)²)
                     / mean(actual_return²)
```

Đây là skill so với dự báo 0, **không gọi là R² chuẩn** vì denominator của R² chuẩn dùng sai lệch quanh mean của y. Skill âm nghĩa là model có MSE lớn hơn zero-return baseline.

IC return ở bảng là Pearson correlation tính trong từng fold rồi cân theo số mẫu; block forecast cố định được tính là 0 thông tin. Cách này hạn chế nhầm tín hiệu trong một fold với thay đổi prior trung bình giữa các folds. Không có kiểm định thống kê độc lập hay khoảng tin cậy cho các IC nhỏ này.

| Nhóm | Skill raw | Skill calibrated | IC trong fold | Slope0 | Net cơ hội sau costs |
| --- | --- | --- | --- | --- | --- |
| LightGBM · 1 giờ | -3,73% | -4,33% | -0,0265 | 3/9 | -16,34 bp |
| LightGBM · 4 giờ | -10,40% | -14,64% | -0,0429 | 4/9 | -14,25 bp |
| LightGBM · 1 ngày | -13,85% | -27,30% | -0,0037 | 2/9 | -6,49 bp |
| XGBoost · 1 giờ | -1,59% | -2,04% | 0,0075 | 1/9 | -15,33 bp |
| XGBoost · 4 giờ | -4,86% | -8,87% | -0,0006 | 2/9 | -16,63 bp |
| XGBoost · 1 ngày | -15,60% | -24,56% | -0,0124 | 3/9 | -23,88 bp |
| TCN · 1 giờ | -4,44% | -2,47% | -0,0175 | 5/9 | -15,12 bp |
| TCN · 4 giờ | -17,03% | -4,48% | -0,0056 | 3/9 | -12,09 bp |
| TCN · 1 ngày | -84,38% | -32,92% | 0,0013 | 4/9 | -10,33 bp |

Cột net cơ hội xét riêng các điểm vượt entry gate, vào/ra ở endpoint cố định, tính phí/slippage từng chiều theo giá và funding thực. Nó không có stop, các cửa sổ chồng lấn và không phải một tài khoản đầu tư. Tất cả chín nhóm có payoff trung bình âm trong phép chấm này: sự yếu của forecast xuất hiện trước khi đưa qua policy đầy đủ.

### 10.2 Risk

Baseline risk là căn tổng bình phương VWAP log-returns **trong quá khứ** cùng độ dài horizon, kết thúc tại decision time. Skill risk trong bảng dùng MSE của baseline quá khứ này, khác denominator của skill return phía trên.

| Nhóm | Corr risk gộp | MSE skill so với trailing | Mean forecast / mean actual |
| --- | --- | --- | --- |
| LightGBM · 1 giờ | 0,715 | +17,39% | 0,912 |
| LightGBM · 4 giờ | 0,600 | +21,58% | 0,909 |
| LightGBM · 1 ngày | 0,370 | -26,80% | 1,033 |
| XGBoost · 1 giờ | 0,724 | +18,84% | 0,911 |
| XGBoost · 4 giờ | 0,596 | +23,04% | 0,925 |
| XGBoost · 1 ngày | 0,393 | -22,95% | 1,034 |
| TCN · 1 giờ | 0,723 | +20,56% | 0,915 |
| TCN · 4 giờ | 0,676 | +35,69% | 0,939 |
| TCN · 1 ngày | 0,605 | +12,40% | 1,011 |

Correlation risk được tính gộp các OOF rows đã mature; nó không cùng phép tổng hợp với IC return cân theo fold. Không dùng tỷ lệ giữa hai con số để nói một head “tốt gấp bao nhiêu lần” head khác. Kết hợp correlation và so sánh với baseline cho thấy đặc biệt các head 60/240 phút có thông tin về biến động, nhưng không đồng nghĩa chúng dự đoán được lợi suất sau phí.

### 10.3 Các metric không được thay thế nhau

| Metric | Trả lời được | Không trả lời được |
|---|---|---|
| Accuracy, balanced accuracy | Đúng lớp giá endpoint đến đâu | Có lời với vị thế/stop/fee hiện tại hay không |
| MAE/MSE return | Sai số dự báo endpoint | Edge có nằm ở vùng quyết định giao dịch hay không |
| IC và rank spread | Xếp hạng return có thông tin không | Khả năng khớp, đủ bù phí và drawdown |
| Calibration | Mapping forecast–outcome có phù hợp trong mẫu chấm không | Tính ổn định của regime tương lai |
| Net payoff riêng cơ hội | Hướng vào lệnh có bù chi phí dưới quy tắc exit đã chọn không | Một danh mục có vốn hữu hạn, overlap, stops và sizing |
| PnL, drawdown, turnover của account | Hành vi toàn hệ thống trong giả định replay | Khả năng sinh lời ngoài mẫu hoặc thực thi thật |

<a id="pnl"></a>
## 11. Kết quả vốn và các đối chứng

### 11.1 Bối cảnh V1 và V2

Bản capital replay đầu tiên dùng tín hiệu h5 đã tồn tại, không retrain model. Với giả định vào 25% vốn ở threshold score 0,10, vốn 1.000 còn khoảng **698,76 USDT**. Gross trước phí/slip khoảng +47,64, nhưng phí khoảng 290,74 và slip 58,15. Threshold 0,30–0,50 không giao dịch, nên vốn giữ nguyên không phải bằng chứng có lời.

V2 mới fit lại các model và dùng sizing liên tục. Chỉ một trong 27 cấu hình account liên tục dương: **LightGBM60 opportunistic +17,35 USDT**, stress +10,53, maximum drawdown 3,42%, 36 episode đóng. Giao dịch hoàn tất tập trung ở hai folds. Cùng forecast, đối chứng sizing 25% đạt +10,85 với drawdown 0,97%; ở stress nó đạt +12,84. Sizing động vì thế không tự động tốt hơn trên mọi thước đo.

Các kết quả V1/V2 là bối cảnh nghiên cứu. Chúng khác feature, model, risk processing, lịch quyết định, purge và một số convention đóng vị thế; không coi chênh lệch V2→V3 là một causal ablation của riêng model family.

### 11.2 V3

Cả 27 cấu hình đều âm ở base và stress. Cấu hình ít lỗ nhất của mỗi family đều là 60 phút, profile conservative:

| Family | Gross | Fee + slip | Funding | Net | Max DD | Fills / trades |
| --- | --- | --- | --- | --- | --- | --- |
| xgboost | -20,58 | 8,01 + 1,60 | +0,04 | -30,15 | 4,10% | 1045 / 3 |
| lightgbm | -24,15 | 13,93 + 2,79 | +0,18 | -40,68 | 4,79% | 2896 / 4 |
| tcn | -24,58 | 12,36 + 2,47 | +0,05 | -39,37 | 4,32% | 1273 / 7 |

Ngay cả gross trước phí/slip/funding của ba cấu hình này cũng âm. Vì vậy không thể giải thích toàn bộ kết quả bằng việc phí quá cao. Tuy nhiên, điều này chưa tách được riêng contribution của raw predictor và action; đối chứng bên dưới làm việc đó ở phạm vi hữu hạn.

![Lãi lỗ của 27 cấu hình V3](assets/predict-engine-2026-12-06/v3-pnl.png)

| Model và horizon | Conservative base / stress | Balanced base / stress | Opportunistic base / stress |
| --- | --- | --- | --- |
| LightGBM · 1 giờ | -40,68 / -39,16 | -65,10 / -69,58 | -81,31 / -82,71 |
| LightGBM · 4 giờ | -45,39 / -46,51 | -76,36 / -78,86 | -107,29 / -107,98 |
| LightGBM · 1 ngày | -47,68 / -48,55 | -80,38 / -85,64 | -54,78 / -81,58 |
| XGBoost · 1 giờ | -30,15 / -25,10 | -68,14 / -61,36 | -99,14 / -88,23 |
| XGBoost · 4 giờ | -42,06 / -40,83 | -72,59 / -74,00 | -100,15 / -112,11 |
| XGBoost · 1 ngày | -49,70 / -49,78 | -97,72 / -98,02 | -154,85 / -153,95 |
| TCN · 1 giờ | -39,37 / -31,39 | -64,72 / -48,34 | -89,48 / -60,21 |
| TCN · 4 giờ | -46,32 / -45,23 | -82,51 / -84,03 | -91,48 / -88,86 |
| TCN · 1 ngày | -46,88 / -48,28 | -91,29 / -94,97 | -137,90 / -145,98 |

Trong mỗi cặp, số trước là base, số sau là stress, đơn vị USDT. Stress hiện **tính lại cả quyết định lẫn fills theo mức slip cao hơn**; nó không phải giữ nguyên order rồi chỉ tăng execution cost. Do bộ lọc entry thay đổi, stress có thể lỗ ít hơn base mà không có lỗi cộng phí.

### 11.3 Đối chứng tách predictor, calibration và action

Giữ nguyên OOF forecasts/nguồn native đã fit, market bars, initial capital, execution fee và funding. “Raw return” chỉ bỏ bước hiệu chỉnh return, **giữ nguyên forecast risk**. “Matched held-exit cost” chỉ đổi cách optimizer so sánh giữ/thoát khi đã có vị thế; không giảm phí sàn trong ledger.

Ví dụ XGBoost60 conservative:

| Biến thể | PnL USDT |
| --- | --- |
| Gốc | -30,15 |
| Bỏ hiệu chỉnh return, cùng risk và actor | -14,71 |
| Cùng forecast, đổi so sánh giữ/thoát | -21,49 |
| Đóng khi hết horizon mà không còn edge | -22,55 |
| Raw return + đổi so sánh giữ/thoát | -13,94 |

Đã chạy chín nhóm model–horizon ở profile balanced và thêm cấu hình đại diện conservative này: 30 đối chứng đơn, 10 đối chứng kết hợp. Tất cả 40 còn âm. Những đổi action không cải thiện ở mọi trường hợp; raw return cũng không tốt hơn calibrated return cho mọi family.

![Dự đoán và đối chứng hành động](assets/predict-engine-2026-12-06/prediction-action-diagnosis.png)

Ba sanity cases cố tình dùng endpoint tương lai được đánh dấu ORACLE trong dữ liệu chẩn đoán, không có trong bảng chiến lược. Chúng chỉ kiểm tra cơ chế với thông tin không thể biết trước; không được dùng làm candidate, kết quả forward hay mục tiêu lợi nhuận.

### 11.4 Theo tháng

| Model60 conservative | Tháng4 | Tháng5 | Tháng6 | Tháng7 |
| --- | --- | --- | --- | --- |
| xgboost | -32,19 | 25,07 | 0,00 | 0,00 |
| lightgbm | -38,35 | -15,17 | 0,00 | 0,00 |
| tcn | -39,37 | 0,00 | 0,00 | 0,00 |

Đây là **các account tháng độc lập**, mỗi tháng reset về 1.000 USDT và bắt đầu flat. Không cộng các cột này để khẳng định account xuyên suốt có cùng PnL: compounding, vị thế qua biên tháng và drawdown latch khác nhau. Report và JSON vẫn giữ riêng monthly marked-equity contribution của account liên tục.

<a id="nguyen-nhan"></a>
## 12. Nguyên nhân đã xác nhận và giả thuyết

| Vấn đề | Trạng thái | Kết luận được phép rút ra | Chưa thể khẳng định |
|---|---|---|---|
| Return forecast yếu trước khi qua actor | Đã đo | Cả raw/calibrated kém zero theo MSE; vùng entry gate có payoff âm | Mọi dạng alpha đều không tồn tại trong dữ liệu |
| Head risk có thông tin | Đã đo | Short-horizon risk tốt hơn trailing baseline trong run | Một forecast risk là distribution/stop probability đúng |
| Calibration slope 0 và prior offset | Đã đo | 27 block mất variation có điều kiện; offset vẫn được feed vào actor | Mọi offset hoặc mọi calibration đều xấu |
| Gia hạn forecast trung tính | Đã tái hiện bằng real code | Expiry có thể được làm mới không cần action mới/edge mới | Mọi vị thế dài hơn horizon đều sai |
| Phí tức thời và phí thoát tương lai khác buffer | Đã đọc công thức và chạy đối chứng | Tạo thêm vùng HOLD; thay đổi giúp một số account | Chỉ sửa buffer sẽ làm chiến lược dương |
| Early stop return rất sớm | Đã đo | Budget được chọn nhỏ hơn capacity tối đa rất nhiều | Đã chứng minh underfit hoặc phải ép train lâu hơn |
| Nhiều feature gây overfit | Giả thuyết | Đáng thử ablation cùng model và split | 404 feature đã được chứng minh là nguyên nhân lỗ |
| Regime/overlapping labels làm calibration bất ổn | Giả thuyết có cơ sở | Inner tail ngắn với outcome overlap cần kiểm tra blockwise | Đã ước lượng được effective N hay causal contribution |
| Lỗi ledger khiến mọi case đều âm | Chưa có bằng chứng ủng hộ | Tiền được reconcile; lịch sử V2 và sanity có case dương | Mọi giả định execution đều phản ánh được sàn thật |

Một mismatch sâu hơn cần kiểm tra là **mục tiêu học và giá trị dùng trong optimizer**. Model đang tối ưu lỗi return/log-risk ở endpoint; TCN dùng Smooth L1 tổng hợp sáu head. Actor lại cần kỳ vọng lợi nhuận ròng của thay đổi vị thế, độ bất lợi trên đường đi và một exit plan. Những đại lượng này không tương đương chỉ vì có cùng đơn vị tỷ lệ.

<a id="cai-thien"></a>
## 13. Kế hoạch cải thiện theo thứ tự ưu tiên

Các bước sau là đề xuất nghiên cứu, chưa được coi là sửa đã áp dụng. Giữ lại mọi kết quả âm và chỉ so sánh trên giao thức đóng băng trước khi chấm.

### Ưu tiên 1 Làm rõ mục tiêu và tiêu chí chọn model

Chốt một schema đánh giá gồm: predictor skill so với zero và train-prior; payoff sau chi phí tại vùng thật sự định giao dịch; số và thời gian episode; drawdown, turnover, tỷ trọng cash; sự ổn định theo fold/tháng. Accuracy không đứng một mình làm lý do nhận model.

Lưu riêng train/inner-tail loss của **từng return head và risk head** theo round/epoch; đồng thời log baseline 0/prior. Với TCN, tách tác động của metric gộp sáu task. Chỉ khi có curves mới phân biệt được train chưa đủ, overfit sớm hay validation regime khác.

Một thử nghiệm hợp lệ là thay criterion chọn epoch/round trên inner time splits, còn outer windows, feature, costs và actor giữ nguyên. Không chọn epoch tốt nhất bằng PnL outer rồi gọi đó là ngoài mẫu. Không ép tăng rounds chỉ vì model trông còn nhỏ.

### Ưu tiên 2 Sửa semantics forecast và vòng đời vị thế

Tách ba khái niệm hiện đang gần như bị gộp: **input mới**, **forecast có predictive support**, **edge cho vị thế này còn hiệu lực**. Hợp đồng đề xuất nên lưu được `data_as_of`, `forecast_generated_at`, `target_end_time`, `model_quality/edge_status`, `last_actionable_edge_time` và entry/position state.

Gia hạn một vị thế cần một quyết định HOLD có giá trị sau risk/carry, không chỉ một forecast đến đúng lịch. Đồng thời không đóng rồi mở lại máy móc sau mỗi horizon nếu forecast mới vẫn ủng hộ vị thế, vì sẽ tạo phí thừa.

So sánh HOLD/REDUCE/CLOSE phải dùng nhất quán chi phí hiện tại, chi phí terminal và thời hạn. Các đối chứng matching cost/expiry đã là bằng chứng để thiết kế lại; chúng chưa phải policy thắng đủ để triển khai.

### Ưu tiên 3 Hiệu chỉnh theo thời gian và tách prior khỏi alpha

So sánh có kiểm soát: identity; calibration hiện tại; shrinkage về 0; prior riêng cộng conditional residual. Nếu conditional slope bằng 0, không gắn độ tự tin của model có edge vào offset một cách ngầm định. Một prior xu hướng vẫn có thể là candidate riêng, nhưng phải được chấm như một dự báo riêng.

Dùng nhiều đoạn calibration trong quá khứ, outcome maturation đúng và block phù hợp horizon để kiểm tra độ ổn định của coefficient. Không đảo dấu dự đoán hoặc lựa chọn offset vì đã thấy outer PnL âm. Với horizon một ngày, hàng nghìn nhãn chồng lấn không thay thế được nhiều regime độc lập.

### Ưu tiên 4 Đổi đích học sang kết quả kinh tế và path risk

Có thể giữ return/risk hiện tại làm auxiliary targets, đồng thời thử:

- Net payoff LONG và SHORT theo một exit plan rõ ràng, có phí/slippage/funding.
- Khả năng take-profit trước stop-loss trong thời hạn; maximum adverse/favorable excursion và time-to-exit.
- Quantile hoặc distribution của payoff, nếu quy trình đánh giá chứng minh được coverage/calibration.

Biên TP/SL nếu phụ thuộc volatility phải dùng volatility biết tại decision time. Future path được dùng để tạo label là hợp lệ sau khi label mature; nó không được nhập vào feature. Future funding thực hiện có thể là thành phần **label payoff**, nhưng không được backdate vào predictor.

Để tránh giả lập intrabar quá mức khi chỉ có minute data, bước đầu có thể dùng barrier trên các observed minute marks. Nếu dùng high/low và cả TP/SL cùng chạm trong một bar, cần ghi quy tắc bảo thủ hoặc đánh dấu mơ hồ; không tự nhận biết thứ tự tick không có trong nguồn.

Target cho OPEN và target cho HOLD một vị thế đang có không giống nhau. Một cách đi tiếp là học kết quả LONG/SHORT/path rồi để optimizer state-aware chọn exposure; không cần bắt mọi trạng thái vào ba lớp thị trường loại trừ nhau.

### Ưu tiên 5 Ablation feature và độ phức tạp

Chọn một family trước, ví dụ XGBoost60, giữ nguyên lịch/target/round-selection/risk processing/actor. So sánh full404 với bỏ lần lượt: khung dài, cross-asset, aggregate statistics; rồi so một ngân sách tree nhỏ/lớn dưới cùng quy trình chọn. Sau đó mới tách TCN sequence branches hoặc static branch.

Feature importance chỉ cho biết model đã dùng biến nào; nó không chứng minh biến đó tạo alpha. Lựa chọn feature phải fit trong train/inner windows. Không lọc feature bằng toàn bộ development rồi chấm lại những fold đó như một kiểm định mới.

### Ưu tiên 6 Kiểm định cuối và paper vận hành

Sau khi chốt label/objective/calibration/actor, đánh giá trên một giai đoạn độc lập chưa dùng để chọn. Chỉ sau bước đó mới có cơ sở tốt hơn cho forward paper. Trong paper cần đo riêng lỗi feed, prediction drift, decision, fill, reconciliation và costs; paper không biến một predictor yếu thành tốt.

### Ma trận thử nghiệm tối thiểu

| Thử nghiệm | Giữ nguyên | Thay đúng một phần | Dấu hiệu cần tìm |
|---|---|---|---|
| Fit selection | Features, folds, actor | Criterion chọn round/epoch trong inner | Return learning curve/skill có cải thiện ngoài inner không |
| Calibration | Native raw model, sigma, actor | Mapping return | Edge và net payoff tăng ổn định, không chỉ một fold |
| Signal expiry | Cùng forecast/costs | Điều kiện renew validity | Giảm holding lệch horizon mà không tăng churn vô ích |
| HOLD/CLOSE value | Forecast và execution fees | Cost/terminal objective | Cải thiện PnL/DD/turnover có support |
| Label mới | Feature/model family và split | Payoff/path targets | Điểm dự báo liên hệ đúng hơn với reward giao dịch |
| Feature ablation | Training và actor | Một nhóm input | Đóng góp thực của history/context/trades |

<a id="tai-hien"></a>
## 14. Cách tái hiện và lần theo một quyết định

### 14.1 Hồ sơ nên giữ cho mỗi quyết định

Một bản ghi chẩn đoán đầy đủ nên nối được: decision time; nguồn/anchor feature; feature schema/hash; fold/model; output raw; slope/offset/risk correction; output calibrated; input quality và model skill status; vị thế/equity/drawdown trước quyết định; candidate target và utility; action/reason; pending order; fill/fee/slippage; funding; vị thế và equity sau đó; target end và episode exit.

Một số trường đã có ở checkpoint, action/fill traces và model metadata nhưng chưa nằm trong một record thống nhất. Đây là yêu cầu để điều tra thuận tiện, không phải khẳng định trace hiện có đã chứa đủ mọi trường trên.

### 14.2 Các file cần mở

| Lớp cần kiểm tra | Source | Artifact nên đối chiếu |
| --- | --- | --- |
| Nguồn và clock | [source.py](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/source.py#L59-L116) | source-lineage.json, minutes-*.parquet |
| Feature và closed bars | [features.py](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/features.py#L26-L66) | feature-inventory.json, static.npy, seq-*.npy |
| Label, purge, embargo | [targets.py](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/targets.py#L22-L27) | labels.npz, fold-manifest.json |
| Fit/refit và OOF | [experiment.py](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/experiment.py#L36-L89) | fold*.json/.npz, model.json |
| Hiệu chỉnh | [calibration.py](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/calibration.py#L4-L11) | calibration.slope/offset/log_risk_offset |
| Chọn x và lý do action | [policy.py](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_actions_v2/policy.py#L22-L77) | actions, target_exposure, expected_utility |
| Expiry và order clock | [simulation.py](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_actions_v2/simulation.py#L102-L123) | decision_time, fill time, reason, trades |
| Tiền vốn và chi phí | [account.py](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_actions_v2/account.py#L88-L139) | fills, funding, equity và reconciliation |
| Inference độc lập | [serve.py](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/src/predict_engine/research_multiframe_v3/serve.py#L9-L14) | schema.json, preprocessing, example*.npz/json |

Nếu một điểm có mu=0 nhưng HOLD, kiểm tra current exposure, sigma, phí hai phía và cap; không bắt đầu bằng class FLAT. Nếu mu gần như bằng nhau cả fold, kiểm tra `model.json.calibration` và selected rounds trước khi thêm feature. Nếu net âm, tách gross, fee, slip, funding và duration trước khi kết luận lỗi kế toán.

### 14.3 Lệnh kiểm tra cục bộ

Các đường dẫn dưới là của workspace hiện tại. Python project đã có các thư viện đã dùng để train; dữ liệu và model native không nằm trong Git.

```powershell
$Repo = 'C:/Users/ADMIN/.codex/worktrees/historian-paper-check/trade-bot-source'
$Base = 'C:/Users/ADMIN/Documents/Codex/2026-12-05/referenced-chatgpt-conversation-this-is-an'
$Py = "$Repo/predictEngine/.venv/Scripts/python.exe"
$Models = "$Base/outputs/multiframe-model-v3"

# Dự đoán ba mẫu đã lưu, bằng model TCN fold cuối, trên CPU
& $Py -m predict_engine.research_multiframe_v3.serve `
  "$Models/models/tcn-fold09" "$Models/models/tcn-fold09/example.npz"

# Probe nhanh về nhãn endpoint và việc gia hạn HOLD
& $Py "$Base/outputs/prediction-action-diagnosis/code/policy_probe.py"
```

Những script diagnosis khác nằm cạnh `policy_probe.py`. `prediction_probe.py` dựng lại output thô từ model native; `action_comparison.py` và `combined_probe.py` chỉ replay cùng forecasts với các lựa chọn policy chẩn đoán. Chúng không retrain model. Các script giữ đường dẫn workspace cụ thể; muốn chạy ở máy khác phải sửa đường dẫn và cung cấp đúng artifact.

Với một run train mới, chuỗi module là `source` → `features` → `experiment` → `economics` → `report`; `serving_audit` và `bundle` tạo bằng chứng/gói phục vụ dự đoán. Tạo cache/output mới khi thay công thức, labels hoặc tham số; không ghi đè receipt frozen để biến run cũ thành run mới.

### 14.4 Bằng chứng kiểm tra đã có

- V2 và các simulation/runtime liên quan: 345 tests đã pass trong lượt kiểm tra ghi nhận trước đó.
- V3: sáu tests focused pass trong 42,93 giây, gồm future-mutation/closed-bar timing, endpoint/purge/missing label, fit/reload ba family và signed fill/funding integration.
- Mỗi trong 63 bundle được so offline với CPU reload trên ba mẫu của fold, tolerance tuyệt đối `2e−6`, tương đối `2e−5`.
- Một request dựng lại độc lập từ history thật được so với toàn bộ 404 static và ba sequence tensors; dữ liệu thiếu và predictions của bảy gói fold đầu cũng được đối chiếu.
- Hai seal và kết quả V2 gốc không đổi. Current source khớp 10 hash producer đã ghi ở freeze của V3.

Những checks này hỗ trợ những đường đã kiểm tra; không có một full audit mới toàn repository hoặc bằng chứng live end-to-end.

<a id="serving"></a>
## 15. Khả năng serve và trạng thái paper trading

Gói native gồm tree files hoặc TCN weights, schema/thứ tự input, preprocessing, calibration, sample requests và output đối chiếu. Loader CPU không cần đọc label tương lai hoặc bộ dataset train để suy luận từ request đã chuẩn bị.

| Gói mẫu fold1 | p50 ms | p95 ms | Native artifact MiB | Process RSS MiB |
| --- | --- | --- | --- | --- |
| xgboost-fold01-h60 | 0,853 | 1,283 | 0,35 | 255,86 |
| xgboost-fold01-h240 | 1,038 | 1,913 | 0,22 | 254,14 |
| xgboost-fold01-h1440 | 0,955 | 1,352 | 0,08 | 253,91 |
| lightgbm-fold01-h60 | 0,142 | 0,325 | 0,64 | 152,37 |
| lightgbm-fold01-h240 | 0,208 | 0,319 | 0,40 | 151,84 |
| lightgbm-fold01-h1440 | 0,214 | 0,387 | 0,16 | 151,55 |
| tcn-fold01 | 4,358 | 7,358 | 0,46 | 577,93 |

Đây là warm inference với request có sẵn trên máy đo. Dựng request từ history thật mất khoảng **0,86 giây** trong sample đã kiểm tra; chưa phải benchmark feed mạng, cold start, throughput hay p95 end-to-end của một service có tải.

TCN train chạy trên RTX4050 6GB với PyTorch CUDA; inference CPU đã thực thi. XGBoost train CUDA và lưu model nạp CPU; LightGBM train CPU. Môi trường đo: Python3.13.5, PyTorch2.11.0+cu128, XGBoost3.4.1, LightGBM4.7.0, NumPy2.5.3, PyArrow21.0.0, sklearn1.7.2.

**Serve được không đồng nghĩa đã tích hợp vào runtime chuẩn hoặc có alpha để paper trade.** Research loader là đường riêng; bundle admission/routing Phase6/7 và bộ paper/live order orchestration chưa được nâng cấp thành một hệ thống vận hành mới trong công việc này. Các gate cũ không được nới để gọi V3 là production-ready.

Bạn đã báo Historian được deploy và CI/CD crawl đã thiết lập. Báo cáo này xác nhận việc đọc được export và chạy nghiên cứu local; chưa xác minh service đang hoạt động, lịch crawl gần nhất, độ mới của dữ liệu hay luồng paper chạy liên tục trên môi trường deploy. Trạng thái vận hành đó vẫn cần đối chiếu với log/service thực tế.

Source/config/tests/ghi chú nằm trên GitHub. Native weights, caches và dữ liệu lớn vẫn ở local. Các model đang được lưu trong `outputs/multiframe-model-v3/models`; code loader portable và dependency versions nằm trong `serving-code`, hướng dẫn hiện có ở `serving.md`.

<a id="gioi-han"></a>
## 16. Giới hạn và công việc để sau

| Giới hạn | Ảnh hưởng đến cách đọc kết quả |
|---|---|
| Development đã được nghiên cứu nhiều lần | Không dùng best-case trong bảng như lợi nhuận ngoài mẫu đã xác nhận |
| Nhiều label/window chồng lấn, một seed V3 | Số rows không phải số mẫu độc lập; chưa có CI/độ ổn định seed chính thức |
| Thiếu learning curves từng head | Chưa kết luận được vì sao early stop quá sớm |
| Historical availability theo phút hoàn tất | Chưa chứng minh dữ liệu live thật tới kịp ở mốc đó |
| VWAP phút, fractional BTC | Không có hàng chờ, khớp một phần, lot/min-notional hoặc slippage theo size thật |
| Fee tier là giả định | Không dùng VIP/BNB/commission thực của tài khoản; chưa đo spread/market impact |
| Funding hồi cứu | Phù hợp hạch toán lịch sử theo giả định; không là predictor biết trước |
| Risk là proxy realized variation | Không tự suy ra tail probabilities, VaR hoặc expected variance chính xác |
| Một tài sản được giao dịch | Chưa là portfolio BTC/ETH/SOL với covariance/risk budget liên tài sản |
| Sizing/expiry và score-health semantics đang thử nghiệm | Chưa có một policy sửa mới nào qua kiểm định độc lập |
| Upstream dataset có thể bỏ row do outcome thiếu | Lượt hiện tại có đủ expected marks/forecasts; dữ liệu có gaps sau này cần tách universe feature khỏi completeness của label |
| Một số hardening/cache/reporting đã hoãn | Không coi các receipt hiện có là framework tổng quát cho mọi config thay đổi |

Các vấn đề incidental được giữ trong backlog theo yêu cầu; không dùng viết báo cáo này làm lý do mở lại vòng refactor/audit hạ tầng. Vấn đề return objective, calibration, model selection và signal validity là công việc chính vì có liên hệ trực tiếp với kết quả đã đo.

<a id="phu-luc"></a>
## 17. Phụ lục tham số, dữ liệu và nguồn tham chiếu

### 17.1 Cấu hình V3 đầy đủ

```json
{
  "dataset": "D:/AIproject/predict-engine/datasets/0aa3e6db161885506c93509b",
  "phase4": "D:/AIproject/predict-engine/experiments/62cc731ed40ac53f86d513ea",
  "historian": "D:/AIproject/historian/exports/198d7990-de7b-4866-b472-a33c206e8b01",
  "seal_sha256": "7958c8f4004fff549069302f838669d9f2695902914e90a2a0f58cec58938a99",
  "financial_end": "2026-07-31T17:00:00+00:00",
  "horizons": [
    60,
    240,
    1440
  ],
  "seed": 42,
  "threads": 4,
  "lightgbm": {
    "num_leaves": 63,
    "max_depth": 8,
    "min_data_in_leaf": 100,
    "learning_rate": 0.03,
    "lambda_l2": 10,
    "bagging_fraction": 0.8,
    "bagging_freq": 1,
    "feature_fraction": 0.8,
    "num_threads": 4,
    "max_bin": 127,
    "force_col_wise": true,
    "verbosity": -1,
    "seed": 42
  },
  "xgboost": {
    "tree_method": "hist",
    "device": "cuda",
    "max_depth": 6,
    "eta": 0.03,
    "min_child_weight": 30,
    "lambda": 10,
    "subsample": 0.8,
    "colsample_bytree": 0.8,
    "max_bin": 128,
    "nthread": 4,
    "seed": 42
  },
  "rounds": {
    "lightgbm": 600,
    "xgboost": 800,
    "risk": 140,
    "patience": 18
  },
  "tcn": {
    "channels": 32,
    "kernel": 3,
    "dilations": [
      1,
      2,
      4,
      8
    ],
    "dropout": 0.1,
    "lr": 0.001,
    "weight_decay": 0.01,
    "batch": 256,
    "epochs": 12,
    "patience": 3,
    "branches": [
      [
        1,
        96
      ],
      [
        15,
        96
      ],
      [
        240,
        42
      ]
    ]
  },
  "initial_cash": 1000,
  "fee": 0.0005,
  "slippage": 0.0001,
  "stress": 0.0003,
  "profiles": [
    {
      "name": "conservative",
      "risk_aversion": 80,
      "daily_vol_target": 0.01,
      "drawdown_stop": 0.05
    },
    {
      "name": "balanced",
      "risk_aversion": 20,
      "daily_vol_target": 0.02,
      "drawdown_stop": 0.1
    },
    {
      "name": "opportunistic",
      "risk_aversion": 5,
      "daily_vol_target": 0.04,
      "drawdown_stop": 0.2
    }
  ]
}
```

Các giá trị feature windows, symbols, branch layout và horizon cũng xuất hiện ở hằng trong source. Đây là một run research có định nghĩa cố định; không phải đổi tùy ý mọi field JSON là toàn pipeline đã hỗ trợ một thiết kế mới. Seed TCN hiện đặt 42 trong trainer; CPU inference loader đặt một thread.

### 17.2 Tệp số liệu kèm báo cáo

- [Evidence tổng hợp nhẹ](assets/predict-engine-2026-12-06/summary.json): kết quả 27 cấu hình, metric, calibration và selected training budgets.
- [Feature inventory đầy đủ](assets/predict-engine-2026-12-06/feature-inventory.json).
- [Raw/calibrated forecast metrics và các fold](assets/predict-engine-2026-12-06/forecast-metrics.json).
- [Risk metrics](assets/predict-engine-2026-12-06/risk-metrics.json).
- [Serving audit](assets/predict-engine-2026-12-06/serving-audit.json).

Ở bản local có thêm `evidence.json` tổng hợp chi tiết. Artifact gốc nằm ở bốn thư mục `outputs/local-capital-backtest`, `outputs/action-model-v2`, `outputs/multiframe-model-v3` và `outputs/prediction-action-diagnosis`. Những thư mục này chứa account results, traces và model files được nhắc trong báo cáo.

### 17.3 Danh tính dữ liệu

| Thành phần | Danh tính |
|---|---|
| Dataset | `0aa3e6db161885506c93509b` |
| Phase4 | `62cc731ed40ac53f86d513ea` |
| Candidate Phase5 cũ | `230e7ba05b273b73106f0220` |
| Historian export | `198d7990-de7b-4866-b472-a33c206e8b01` |
| Dataset parquet SHA256 | `8057d3d1fce26662484faed1206f5391a779165c55ea7bf0161f619d9000b978` |
| OOS seal SHA256 | `7958c8f4004fff549069302f838669d9f2695902914e90a2a0f58cec58938a99` |
| Source snapshot | `526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea` |

### 17.4 Thuật ngữ dùng trong báo cáo

| Từ | Nghĩa trong hệ thống này |
|---|---|
| Horizon | Độ dài tương lai của target, tính phút; không phải lookback |
| Lookback | Lịch sử được dùng để dựng feature |
| OOF | Dự đoán của model đã fit trước cửa sổ đang chấm |
| Fold | Một cặp train/validation theo thời gian |
| Purge | Bỏ các quyết định train sát cutoff để label không vượt cutoff |
| Embargo | Khoảng thời gian loại khỏi train theo protocol frozen |
| Raw | Output sau giải chuẩn hóa target, trước calibration |
| Calibration | Mapping fit từ dữ liệu quá khứ để điều chỉnh output |
| Edge | Lợi thế kỳ vọng so với alternatives sau costs/risk; không đồng nghĩa score lớn |
| Exposure | Signed notional/equity; x dương long, âm short |
| Fill | Một lần tăng/giảm/đảo quantity đã khớp giả lập |
| Episode/trade | Vòng đời một vị thế có hướng, có thể chứa nhiều fills |
| Drawdown | Mức giảm equity so với peak equity quan sát |
| Counterfactual | Giữ một số input và thay một cơ chế để điều tra; chưa phải policy được chọn |
| Oracle sanity | Kiểm tra cố tình dùng tương lai; không là chiến lược khả thi |

### 17.5 Nguồn để kiểm tra tiếp

Các source links trong báo cáo trỏ tới commit bất biến để đối chiếu công thức. Dữ kiện thực nghiệm lấy từ các artifact đã liệt kê, không suy ra từ tài liệu thư viện.

- [Báo cáo Phase5 cũ](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/docs/reports/phase-05-report.md).
- [Quy trình V3 và ghi nhận chẩn đoán](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/docs/reports/2026-12-06-multiframe-and-action-diagnosis.md).
- [Backlog hoãn của V2](https://github.com/PhamPhuck5/trade-bot/blob/526e9f8bde2863d2cb8259c623ad7d3b8d42d7ea/predictEngine/docs/research/action-model-v2-deferred.md).
- [Balanced accuracy sklearn](https://scikit-learn.org/1.7/modules/generated/sklearn.metrics.balanced_accuracy_score.html).
- [LightGBM parameters](https://lightgbm.readthedocs.io/en/stable/Parameters.html).
- [XGBoost GPU support và CPU interoperability](https://xgboost.readthedocs.io/en/stable/gpu/).
- [PyTorch SmoothL1Loss](https://docs.pytorch.org/docs/2.11/generated/torch.nn.SmoothL1Loss.html).
- [Bai, Kolter, Koltun 2018 về TCN](https://arxiv.org/abs/1803.01271).
- [Boyd và cộng sự 2017 về return, risk, transaction/holding costs](https://web.stanford.edu/~boyd/papers/cvx_portfolio.html).
