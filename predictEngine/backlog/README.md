# predictEngine Backlog

Các mục trong file này là quyết định mở hoặc extension có điều kiện. Chúng không được âm
thầm đưa vào MVP; mỗi mục chỉ được đóng khi có evidence hoặc quyết định kiến trúc rõ ràng.

## BL-001 — Cost model và threshold `UP/FLAT/DOWN`

**Trạng thái:** Mở.

Giả định nghiên cứu ban đầu là `10 bps` round-trip fee/slippage proxy cộng `5 bps` safety
margin. Đây không phải fee/cost production đã đo và không được dùng để biện minh live
profitability.

**Điều kiện đóng:** Thu được paper/live execution evidence theo market, order type, size và
liquidity; version hóa cost curve và chạy lại toàn bộ locked OOS/backtest gate.

## BL-002 — Lưu prediction trong Historian

**Trạng thái:** Đang cân nhắc; được dành riêng thành Phase 8.

Historian hiện tuyên bố không biết model cadence, labels hoặc trading strategy. Nếu mở rộng,
Historian chỉ nên lưu opaque/versioned prediction events và cung cấp persistence/query;
predictEngine vẫn sở hữu model semantics và inference lifecycle.

**Khuyến nghị hiện tại:** Bắt đầu với append-only store thuộc predictEngine. Chỉ chuyển hoặc
nhân bản sang Historian khi audit/replay/query use case chứng minh lợi ích lớn hơn coupling và
failure blast radius.

## BL-003 — Minimum viable data và fallback tiers

**Trạng thái:** Đã chốt kiến trúc; threshold số học và quyền trade cần benchmark.

Không dùng quy tắc “có gap thì không dự đoán”. Với mỗi `task × horizon`, bundle chứa một primary
model và một dedicated fallback model cùng versioned `ModelInputContract`. Primary nhận row pass
primary contract; fallback nhận contracted degradation đã support. Global `market_v1`
`quality_tier/gap_profile` chỉ là diagnostics và missing feature model không dùng không tự kích
hoạt fallback. Chỉ trả `NO_PREDICTION` khi row mất price/time anchor, model contracts không support
input condition hoặc anomaly/schema/artifact gate không an toàn. Fallback không được che inference
failure của primary model.

Fallback được train bằng natural gaps và deterministic degradation variants chỉ tác động
contracted input tại/trước decision time; không tạo synthetic market value/outcome. Mọi variant
dùng lại strict label từ outcome sạch và cùng base example phải nằm trong cùng fold. Chi tiết
contract và routing theo
`docs/specs/2026-09-21-gap-fallback-model-routing-design.md`.

**Điều kiện đóng:** Missingness benchmark định lượng được error/calibration theo từng model-relative
degradation condition và chốt global diagnostic tier thresholds, supported fallback conditions,
calibration riêng cho primary/fallback và quyền trade của Risk/OMS cho từng horizon.

## BL-004 — Horizon set và inference cadence production

**Trạng thái:** Kiến trúc multi-horizon đã chốt; danh sách production chưa khóa.

Config benchmark ban đầu dùng `5m`, `15m`, `60m`. Engine nhận trigger từ bên ngoài và không
tự polling. Mỗi task/horizon có artifact riêng ở MVP.

**Điều kiện đóng:** OOS + paper evidence xác định horizon/cadence nào tạo giá trị sau cost và
không gây turnover quá mức.

## BL-005 — GPU RTX 4050 Laptop 6 GB

**Trạng thái:** Tùy chọn, không nằm trên critical path.

Ưu tiên CPU cho baseline/LightGBM và production portability. Có thể benchmark XGBoost GPU,
HPO hoặc TCN/1D-CNN nhỏ; luôn giữ CPU fallback và ghi rõ CUDA/hardware trong experiment
lineage.

**Điều kiện đóng:** Benchmark cho thấy speed/lift đáng kể, setup tái tạo được và không làm
production artifact phụ thuộc bắt buộc vào laptop GPU.

## BL-006 — Transport cho live features

**Trạng thái:** Chưa cần chọn ở phase đầu.

Domain contract phải hỗ trợ in-process, REST hoặc event transport. Active model bundle công bố
input interface; do predictEngine không chủ động gọi subsystem khác, external orchestrator chịu
trách nhiệm transport/materialization và trigger engine nhưng không chọn feature schema/model role.

**Điều kiện đóng:** Có workload/latency benchmark và owner rõ cho orchestrator; chọn transport
nhỏ nhất đáp ứng yêu cầu.

## BL-007 — Upstream payload chưa đáp ứng đủ input contract đích

**Trạng thái:** External dependency cần theo dõi; không phải hạng mục triển khai Historian trong
predictEngine.

predictEngine công bố `ModelInputContract`/integration interface và normalize payload bất biến do
orchestrator cung cấp. Engine không sở hữu Historian endpoint, query/export flow, cursor, retry,
connection config hoặc direct DB query. Raw hay statistics đều hợp lệ nếu là observation thực,
đúng time semantics và đáp ứng contract của model đang train/chạy.

**Điều kiện đóng:** Upstream/orchestrator cung cấp được các series cần thiết theo contract đã chốt;
predictEngine pass conformance với payload thật và opaque snapshot/checksum lineage.

## BL-008 — Ranking, regime ML, NLP, order book và DL lớn

**Trạng thái:** Ngoài MVP.

Chỉ mở từng extension khi có universe/data/use case rõ và baseline hiện tại plateau. Mỗi
extension phải có plan, OOS gate và cost/latency budget riêng.

## BL-009 — Feature set `market_v2` và richer feature engineering

**Trạng thái:** Backlog sau khi `market_v1` có train/live parity và baseline ablation.

`market_v2` là feature-set version mới, không sửa nghĩa hoặc thêm cột âm thầm vào artifact
`market_v1`. Candidate scope:

- Multi-duration regime từ Historian `PT1H`, `P1D` và calendar buckets: volume/volatility
  regime, trend, drawdown, downside volatility, skew/kurtosis và flow persistence.
- Rolling/EMA/z-score, volume trend, trade-size distribution và các interaction như
  `return × ΔOI`, `funding × ΔOI`; chỉ promote feature qua ablation OOS.
- Candle-vs-trade divergence và cross-source disagreement với provenance rõ; không trộn field
  từ nhiều source thành một observation không thể audit.
- Instrument metadata point-in-time: tick-size theo bps, step-size tương đối, log min-notional,
  contract size và funding interval. Điều kiện bắt buộc là Historian cung cấp metadata
  observation/snapshot với `observed_at <= as_of`; không dùng metadata hiện tại cho lịch sử.
- Mark/index basis, BBO spread/imbalance, order-book và liquidation chỉ được mở sau khi
  Historian sở hữu feed/coverage contract tương ứng.
- Cross-asset breadth, beta/correlation, lead-lag và regime features khi universe/cadence đã
  ổn định; giới hạn cardinality để train/live latency còn đo được.

**Điều kiện đóng:** Có spec `market_v2`, point-in-time leakage tests, train/live parity, feature
ablation trên walk-forward OOS, latency/memory budget và artifact/dataset version mới. Feature
chỉ được promote khi có lift ổn định theo horizon/quality tier, không chỉ cải thiện in-sample.

### BL-009 research follow-up — Phase 3.6

Xem [market_v2 model-input candidates](2026-10-04-market-v2-model-input-candidates.md)
cho proposed formulas, độ khó, PIT/storage risks và owner PE-V2-01…10.
Đây là backlog thiết kế, không phải inputs đã implement; V1 dùng current market_v1
không phụ thuộc các mục mới. Upstream-only requests được liên kết tới backlog Historian.
Primary/fallback processing/model pipelines riêng là V1 execution work, không chuyển
vào backlog V2; packet chỉ chứa feature/source additions chưa implement.
