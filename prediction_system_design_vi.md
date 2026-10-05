# Thiết kế mẫu — Hệ thống dự đoán ML cho Algorithmic Trading

> Tài liệu này là bản rút gọn từ báo cáo `algorithmic_trading_prediction_master_merged(2).md`.
> Chỉ giữ các phần trực tiếp liên quan đến **prediction system**: target, feature, model, training/validation, signal fusion và contract đầu ra.
> Các phần cloud mapping, Kubernetes, CI/CD, security, cost/sizing, vendor và OMS/execution chi tiết được lược bỏ.

---

## 1. Mục tiêu thiết kế

Không xây một model duy nhất dự đoán giá rồi phát `BUY/SELL` trực tiếp.

Hệ thống được chia thành nhiều model chuyên biệt:

```text
Market Data
    ↓
Validation + Time Alignment
    ↓
Point-in-Time Feature Engine
    ↓
┌──────────────────────────────────────┐
│           Prediction Models          │
│                                      │
│  Direction      Expected Return      │
│  Ranking        Volatility / Risk    │
│  Market Regime  Anomaly Gate         │
└──────────────────┬───────────────────┘
                   ↓
        Calibration / Normalization
                   ↓
              Signal Fusion
                   ↓
           Prediction Envelope
                   ↓
          Portfolio / Risk Layer
                   ↓
                 OMS
```

Nguyên tắc cốt lõi:

```text
prediction ≠ signal ≠ position ≠ order
```

- **Prediction**: đầu ra thống kê của model.
- **Signal**: kết quả tổng hợp nhiều prediction và context.
- **Position**: exposure được portfolio/risk cho phép.
- **Order**: lệnh thực tế do OMS tạo ra.

Prediction layer không được tự quyết định position hoặc gửi order trực tiếp.

---

## 2. Nguyên tắc chọn model

### 2.1. ML-first, Deep Learning-selective

Với engineered/tabular market features, mặc định bắt đầu bằng Machine Learning truyền thống.

**Baseline bắt buộc**:

- Logistic Regression cho classification.
- Linear / Ridge / Elastic Net cho regression.

**Model production nên benchmark đầu tiên**:

- LightGBM.
- XGBoost.
- CatBoost.

Khuyến nghị thực tế:

```text
Baseline
   ↓
Logistic / Elastic Net
   ↓
LightGBM
   ↓
XGBoost / CatBoost challenger
   ↓
Chỉ thử Deep Learning khi có lý do dữ liệu rõ ràng
```

Không chọn champion chỉ theo tên thuật toán. Các model phải được benchmark trên:

- cùng target;
- cùng feature set;
- cùng time folds;
- cùng transaction-cost assumptions;
- cùng out-of-sample gates.

---

## 3. Các model trong Prediction Layer

### 3.1. Direction Classifier

**Câu hỏi:** Trong horizon `h`, giá/return có xu hướng tăng, giảm hay nằm trong vùng không đáng giao dịch?

Output khuyến nghị:

```text
P(up)
P(flat)
P(down)
```

Thay vì binary `UP/DOWN`, nên giữ class `FLAT` để thể hiện vùng biến động không đủ bù cost.

**Model đề xuất**:

1. Baseline: Logistic Regression.
2. Model chính: LightGBM multiclass/classifier.
3. Challenger: XGBoost / CatBoost.

Ví dụ:

```text
P(up)   = 0.64
P(flat) = 0.24
P(down) = 0.12
```

Không chuyển trực tiếp kết quả này thành `BUY`.

---

### 3.2. Expected Return Regressor

**Câu hỏi:** Forward return kỳ vọng trong horizon `h` là bao nhiêu?

Target cơ bản:

```text
future_return(t, h)
```

Tốt hơn là dự đoán excess/net return có tính đến benchmark và ước lượng cost.

**Model đề xuất**:

1. Baseline: Linear / Ridge / Elastic Net.
2. Model chính: LightGBM Regressor.
3. Challenger: XGBoost / CatBoost.

Loss nên benchmark:

- MAE;
- Huber;
- quantile/pinball khi dự đoán distribution hoặc downside.

Ví dụ:

```text
expected_return_15m = +0.0038
```

Output này là **signal strength**, không phải order.

---

### 3.3. Cross-sectional Ranking Model

**Câu hỏi:** Tại cùng timestamp, asset nào tốt hơn tương đối so với các asset khác?

Ví dụ:

```text
SOL  → rank 96/100
ETH  → rank 81/100
BTC  → rank 67/100
...
```

**Model đề xuất**:

1. Baseline: heuristic/simple score hoặc rank theo feature đơn giản.
2. Model chính: LightGBM Ranker / LambdaMART.
3. Challenger: XGBoost Ranker.

Ranking hữu ích khi hệ thống theo dõi một universe lớn và vốn chỉ đủ chọn một nhóm asset tốt nhất.

Khi validation, toàn bộ cross-section tại cùng timestamp phải nằm cùng một split để tránh leakage.

---

### 3.4. Volatility / Risk Forecast

**Câu hỏi:** Trong horizon tới, mức biến động/rủi ro dự kiến là bao nhiêu?

Có thể dự đoán:

- realized volatility tương lai;
- downside quantile;
- tail-risk proxy;
- adverse excursion.

**Model đề xuất**:

1. Statistical baseline.
2. LightGBM.
3. Challenger: XGBoost.

Ví dụ:

```text
expected_return = +0.40%
volatility_forecast = 0.30%
```

khác hoàn toàn với:

```text
expected_return = +0.40%
volatility_forecast = 4.00%
```

Risk forecast chủ yếu phục vụ gating và position sizing ở layer sau.

---

### 3.5. Market Regime Model

**Câu hỏi:** Thị trường hiện thuộc trạng thái nào?

Ví dụ:

```text
TREND_UP
TREND_DOWN
RANGE
HIGH_VOLATILITY
LOW_VOLATILITY
LIQUIDITY_STRESS
```

**Model đề xuất**:

1. Baseline: Logistic Regression hoặc rule/statistical regime.
2. Model chính: LightGBM.
3. Challenger: HMM/state-model nếu transition giữa các regime có ý nghĩa rõ.

Regime không nhất thiết tạo alpha trực tiếp. Nó có thể thay đổi trọng số hoặc confidence của signal.

Ví dụ:

```text
raw_signal = +0.70
regime = HIGH_VOLATILITY
regime_multiplier = 0.50
adjusted_signal = +0.35
```

---

### 3.6. Anomaly / Out-of-Distribution Gate

**Câu hỏi:** Dữ liệu và market state hiện tại có đủ đáng tin để model hoạt động không?

Nó dùng để phát hiện:

- bad tick;
- stale feature;
- spread/volume bất thường;
- missing data;
- observation quá xa training distribution.

**Khuyến nghị**:

```text
Deterministic rules
       +
Robust statistics
       +
Isolation Forest
```

Autoencoder chỉ nên thử sau nếu input raw/high-dimensional đủ phức tạp.

Anomaly layer nên hoạt động giống một **gate** hơn là một alpha model.

Ví dụ:

```text
anomaly_score = 0.91
quality = UNSAFE
→ chặn signal hoặc chuyển sang no-trade
```

---

## 4. Target và Labeling

### 4.1. Không target trực tiếp absolute price

Ưu tiên các target có ý nghĩa quyết định hơn:

```text
Expected forward/excess return
Direction probability
Cross-sectional rank
Volatility / downside risk
Market regime
Anomaly score
```

### 4.2. Cost-aware classification

Không nên label đơn giản:

```python
label = 1 if close[t+h] > close[t] else 0
```

Vì rất nhiều biến động nhỏ hơn transaction cost.

Thiết kế tốt hơn:

```text
r(t,h) = P(t+h) / P(t) - 1

UP   nếu r(t,h) >  cost(t) + margin
DOWN nếu r(t,h) < -(cost(t) + margin)
FLAT trong các trường hợp còn lại
```

`cost(t)` nên đại diện ít nhất cho:

- fee;
- spread proxy;
- expected slippage.

### 4.3. Multi-horizon

Nếu cần các horizon:

```text
5m
15m
60m
```

MVP nên train **model riêng theo task × horizon**:

```text
direction_5m
direction_15m
direction_60m

return_5m
return_15m
return_60m

risk_5m
risk_15m
risk_60m
```

Cách này dễ debug, explain, benchmark và rollback hơn multi-task model ngay từ đầu.

---

## 5. Feature Design

Prediction system nên đi từ **target → feature**, không phải tạo hàng trăm indicator trước rồi mới tìm bài toán để dự đoán.

### Feature families nên có

| Nhóm | Ví dụ |
|---|---|
| Price return | log return, excess return, momentum, reversal |
| Volatility | realized volatility, high-low range, rolling/EWMA volatility |
| Liquidity | spread, relative spread, volume, turnover |
| Microstructure | bid/ask imbalance, order-flow imbalance |
| Trend | khoảng cách tới EWMA/VWAP, slope |
| Cross-sectional | percentile momentum/volatility/volume |
| Market context | market/index return, breadth, synchronized context |
| Regime | volatility/liquidity/trend state |
| Calendar | time-of-day, day-of-week, event proximity |

Một feature nên có nhiều time scale thay vì tạo quá nhiều indicator cùng bản chất:

```text
return_1
return_5
return_15
return_60

vol_5
vol_20
vol_60

volume_ratio_5
volume_ratio_20

imbalance_1
imbalance_5
imbalance_20
```

Ưu tiên feature có rationale rõ và kiểm tra incremental value, không tạo hàng trăm technical indicators gần như đồng biến.

---

## 6. Point-in-Time Correctness

Đây là yêu cầu bắt buộc và quan trọng hơn việc tăng độ phức tạp của model.

Mỗi dữ liệu/feature quan trọng nên phân biệt:

```text
event_time
receive_time / ingest_time
available_at
sequence_no / event_id
schema_version
feature_set_version
source_snapshot_id
```

Quy tắc historical training:

```text
available_at <= prediction_time
```

Model chỉ được sử dụng dữ liệu thực sự đã có thể biết tại thời điểm dự đoán.

### Feature row mẫu

```text
instrument_id
feature_time
available_at
feature_set_version
f_*
source_snapshot_id
quality_flags
```

Feature set phục vụ training và live inference phải có định nghĩa nhất quán.

---

## 7. Training và Validation

### 7.1. Không dùng random KFold

Pipeline mẫu:

```text
Point-in-Time Dataset
        ↓
Time-based Train / Validation / Test
        ↓
Walk-forward Evaluation
        ↓
Purge / Gap / Embargo nếu label overlap
        ↓
Hyperparameter Search
        ↓
Locked Final Test
        ↓
Cost-aware Backtest
        ↓
Shadow / Paper
        ↓
Promote hoặc Reject
```

Ví dụ walk-forward:

```text
Fold 1
TRAIN ──────────────
                    GAP
                        VALID ────

Fold 2
TRAIN ─────────────────────
                            GAP
                                VALID ────

Fold 3
TRAIN ─────────────────────────────
                                    GAP
                                        VALID ────
```

Final test phải được khóa và không dùng lại để tune model.

---

## 8. Metrics và Model Selection

Không chọn model chỉ bằng accuracy/AUC.

| Nhiệm vụ | Metric model | Metric thực tế cần kiểm tra |
|---|---|---|
| Direction | log-loss, PR-AUC, Brier, calibration | conditional return, hit rate sau cost |
| Return regression | MAE, RMSE/Huber, rank correlation | return theo prediction bucket, net PnL |
| Ranking | rank correlation, NDCG/top-k | top-bottom spread, portfolio return |
| Volatility/risk | MAE, pinball loss, coverage | realized risk, tail loss, drawdown |
| Anomaly | precision/recall, false-positive rate | bad trade bị chặn vs good trade bị chặn |

Model production phải được đánh giá đồng thời theo:

1. predictive quality;
2. probability calibration;
3. stability qua nhiều time folds/regime;
4. economics sau fee/slippage;
5. turnover/drawdown;
6. latency/resource nếu chạy realtime.

### Calibration

Nếu model trả:

```text
P(up) ≈ 0.70
```

thì cần kiểm tra trong historical OOS rằng nhóm prediction quanh `0.70` thực tế có tỷ lệ positive tương ứng hay không.

Không dùng confidence để sizing nếu probability chưa được calibration hợp lý.

---

## 9. Signal Fusion

Không cần bắt đầu bằng stacking hoặc neural meta-model phức tạp.

### Giai đoạn đầu

Chuẩn hóa/calibrate các output rồi dùng weighted fusion:

```text
Direction ─┐
Return ────┤
Ranking ───┼─→ Calibration / Normalization
Regime ────┤              ↓
Risk ──────┤        Weighted Fusion
Anomaly ───┘              ↓
                        Signal
```

Ví dụ:

```text
S = wc * direction_score
  + wr * return_score
  + wk * ranking_score
```

sau đó điều chỉnh:

```text
S' = S * regime_weight * risk_weight
```

Anomaly gate có thể chặn hoàn toàn signal thay vì chỉ giảm trọng số.

### Giai đoạn sau

Nếu weighted fusion chưa đủ, thử **calibrated linear meta-model**.

Nếu dùng stacking:

- meta-model chỉ được train trên out-of-fold/out-of-time predictions;
- không train meta-model trên prediction in-sample của base models;
- chỉ giữ stacking nếu OOS improvement ổn định và đủ lớn.

---

## 10. Prediction Output Contract

Prediction service nên trả một object có đủ thông tin để layer sau kiểm tra freshness, confidence và version.

Ví dụ:

```json
{
  "instrument_id": "BTCUSDT",
  "as_of": "2026-09-20T07:30:00Z",
  "horizon": "15m",

  "expected_return": 0.0038,
  "p_up": 0.67,
  "p_flat": 0.21,
  "p_down": 0.12,

  "cross_section_rank": 0.93,
  "volatility_forecast": 0.0045,
  "regime": "HIGH_VOLATILITY",
  "anomaly_score": 0.08,

  "raw_signal": 0.71,
  "confidence": 0.74,

  "feature_timestamp": "2026-09-20T07:30:00Z",
  "feature_set_version": "market_v1",
  "model_bundle_version": "prediction_v12",
  "trace_id": "..."
}
```

Contract này vẫn chỉ là **prediction/signal envelope**.

Nó không chứa:

```text
order_quantity
leverage
limit_price
BUY/SELL order instruction
```

Các quyết định đó thuộc portfolio/risk/OMS.

---

## 11. Design mẫu cho MVP

### Model bundle

```text
Feature Vector
    │
    ├─→ Logistic baseline
    │
    ├─→ LightGBM Direction Classifier
    ├─→ LightGBM Expected Return Regressor
    ├─→ LightGBM Ranker
    ├─→ Statistical + LightGBM Volatility Model
    ├─→ Logistic / LightGBM Regime Model
    └─→ Rules + Isolation Forest Anomaly Gate
                    │
                    ↓
          Calibration / Normalization
                    ↓
              Weighted Fusion
                    ↓
             PredictionEnvelope
```

### Challenger set

```text
Direction / Return:
    XGBoost
    CatBoost

Ranking:
    XGBoost Ranker

Regime:
    HMM/state model

Fusion:
    calibrated linear meta-model
```

Mỗi challenger chỉ được thay champion khi thắng trên **out-of-time validation + cost-aware evaluation + stability**, không chỉ thắng một metric offline.

---

## 12. Khi nào mới chuyển sang Deep Learning

Không chọn LSTM/Transformer chỉ vì dữ liệu là time series.

Chỉ nâng cấp khi có ít nhất một lý do rõ:

### Raw sequential signal quan trọng

Thử:

```text
TCN / 1D-CNN
LSTM / GRU
```

### Long context

Thử:

```text
PatchTST
```

### Nhiều synchronized variables và cross-variable dependency

Thử:

```text
iTransformer
```

### Multi-horizon với nhiều covariate

Thử:

```text
Temporal Fusion Transformer
```

### Full L2/L3 order book

Thử:

```text
DeepLOB / CNN + LSTM / LOB Transformer
```

Deep Learning là **challenger**, không phải mặc định thay toàn bộ ML stack.

Chỉ promote nếu phần cải thiện OOS sau cost đủ lớn để bù thêm:

- complexity;
- GPU/compute;
- latency;
- khó debug;
- operational risk.

---

## 13. Các khuyến nghị chính

1. **Bắt đầu bằng multi-model ML, không phải một model end-to-end.**
2. **LightGBM là lựa chọn rất hợp lý cho champion ban đầu**, nhưng luôn benchmark XGBoost và CatBoost cùng điều kiện.
3. **Giữ Logistic Regression / Elastic Net làm baseline bắt buộc** để phát hiện pipeline/leakage bất thường và đo lift thực sự của model phức tạp.
4. **Model riêng cho từng task và horizon ở MVP**; chưa cần multi-task neural network.
5. **Label phải cost-aware** và nên có vùng `FLAT/HOLD` thay vì ép mọi observation thành UP/DOWN.
6. **Point-in-time correctness là yêu cầu cứng**: dữ liệu chưa `available_at` tại thời điểm `t` tuyệt đối không được xuất hiện trong feature của `t`.
7. **Không dùng random KFold**; dùng walk-forward và purge/gap/embargo khi labels overlap.
8. **Model selection phải nhìn cả predictive metric và economics sau cost**.
9. **Probability cần calibration** trước khi dùng làm confidence/sizing input.
10. **Fusion bắt đầu đơn giản**: weighted fusion → linear meta-model → stacking chỉ khi có bằng chứng OOS.
11. **Anomaly nên dùng rules + statistics + Isolation Forest trước**; không cần autoencoder ngay.
12. **Prediction không được trực tiếp trở thành order**; portfolio/risk/OMS là các boundary riêng.
13. **Chỉ dùng DL khi dữ liệu thực sự cần sequence representation** và challenger chứng minh được lift sau cost.

---

## 14. Thứ tự triển khai đề xuất

```text
Phase 1 — Data correctness
    event_time / available_at / feature version
    point-in-time dataset

Phase 2 — Baseline
    Logistic Regression
    Elastic Net / linear baseline

Phase 3 — Core models
    LightGBM Direction
    LightGBM Return
    LightGBM Ranker
    Volatility model
    Regime model
    Rules + Isolation Forest

Phase 4 — Validation
    walk-forward
    purge/gap/embargo
    calibration
    transaction cost / slippage
    locked OOS test

Phase 5 — Fusion
    normalization
    weighted fusion
    prediction envelope

Phase 6 — Challenger tournament
    XGBoost
    CatBoost
    alternative regime/risk models

Phase 7 — DL research nếu ML plateau
    TCN / PatchTST / iTransformer / TFT
    DeepLOB nếu có full order book
```

---

## 15. Design đích ngắn gọn

```text
                     ┌─ Direction: LightGBM
                     ├─ Return: LightGBM
Point-in-Time ───────┼─ Ranking: LightGBM Ranker
Feature Vector       ├─ Volatility: Statistical + LightGBM
                     ├─ Regime: Logistic / LightGBM
                     └─ Anomaly: Rules + Isolation Forest
                                  │
                                  ↓
                       Calibration / Normalization
                                  │
                                  ↓
                            Signal Fusion
                                  │
                                  ↓
                         PredictionEnvelope
                                  │
                                  ↓
                         Portfolio / Risk
                                  │
                                  ↓
                                OMS
```

Đây là kiến trúc nên dùng làm **baseline production design**. Mọi thành phần phức tạp hơn chỉ nên được thêm khi có bằng chứng out-of-sample rằng nó cải thiện kết quả sau transaction cost và không làm hệ thống khó kiểm soát quá mức.
