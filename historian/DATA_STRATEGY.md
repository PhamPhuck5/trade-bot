# Chiến lược thu thập market data cho Historian

> Tài liệu này giải thích rationale/domain. Khi khác với [`Taget.md`](./Taget.md), `Taget.md` thắng. Thiết kế chốt hiện chỉ giữ raw aggTrade nóng; archive history đi vào `market_statistics`. Historian không export raw aggTrade; consumer dùng trực tiếp Binance public archive khi cần raw history.

## Tóm tắt điều hành

Với MVP, tôi không khuyến nghị lưu mọi thứ theo cùng một mô hình. Sáu loại dữ liệu ban đầu có bản chất khác nhau:

| Dữ liệu | Bản chất | MVP nên ingest | Persist khuyến nghị |
|---|---|---|---|
| **Ticker / latest price** | state dẫn xuất từ trades | derive từ trade/candle | optional RAM cache; không có bảng latest riêng |
| **Trades** | event | WebSocket | raw aggTrade nóng 1–7 ngày; archive chỉ stream thành statistics, raw history do consumer lấy trực tiếp từ Binance |
| **OHLCV 1m** | aggregate state theo window | WS candle + REST reconcile | một row/candle đóng |
| **Funding rate** | event định kỳ + current estimate | REST history; tùy chọn WS mark-price | lưu settlement; estimate nếu cần |
| **Open interest** | state | REST polling 1–5 phút | sampled time-series |
| **Metadata** | slowly-changing state | REST lúc startup + định kỳ | current + append-only observation history |

Binance Spot cung cấp raw trade stream và `aggTrade`; futures có `aggTrade`, kline, mark-price, book ticker và order-book streams. Binance `aggTrade` futures hiện gom các market fills cùng price và taker side theo nhịp 100 ms; Spot `aggTrade` gom theo một taker order. Vì vậy phải lưu cả `source`, `stream_type` và semantics của feed, không nên giả định `"trade"` có nghĩa giống nhau giữa exchange.

Bybit V5 cung cấp REST/WS cho trades, kline, ticker, orderbook và derivatives data; REST ticker của derivatives hiện còn bao gồm OI, funding, mark/index price và best bid/ask. Coinbase Advanced Trade lại có semantics khác: `ticker` update theo match, `ticker_batch` tối đa mỗi 5 giây khi giá đổi, `market_trades` batch khoảng 250 ms và `level2` cung cấp snapshot + incremental updates. Đây là lý do nên có **adapter riêng cho từng exchange**, nhưng normalize về một canonical schema.

**MVP tối thiểu tôi đề xuất:**

```text
Trades           WS event stream
OHLCV 1m         WS closed candle + REST reconcile
Latest price     derive từ indexed trade/candle + optional RAM cache
Funding          REST settlement history
Open interest    REST poll 1m hoặc 5m
Metadata         REST startup + 1h/6h/daily refresh
```


Một nguyên tắc quan trọng là luôn giữ ít nhất hai timestamp:

```text
event_time    = exchange nói event xảy ra lúc nào
received_at   = collector của mình nhận lúc nào
```

Nhờ đó có thể đo:

```text
ingestion_lag = received_at - event_time
```

và tránh nhầm network delay với market timing.

### Khối lượng tương đối

Bảng dưới là **ước tính thiết kế**, giả sử 100 symbols và chưa tính index/WAL/database overhead; mục tiêu là so sánh cấp độ, không phải benchmark:

| Strategy | Tần suất giả định | Rows/messages mỗi ngày | Storage/complexity |
|---|---:|---:|---|
| OHLCV 1m | 1/min/symbol | 144k | rất thấp |
| OI 1m | 1/min/symbol | 144k | rất thấp |
| Ticker sample 5s | 1/5s/symbol | 1.73M | thấp |
| Ticker sample 1s | 1/s/symbol | 8.64M | trung bình |
| Trades, avg 5/s/symbol | event | 43.2M | trung bình–cao |
| BBO sample 1s | 1/s/symbol | 8.64M | trung bình |
| Book delta avg 10 msg/s/symbol | event | 86.4M messages | rất cao, payload biến thiên |


## Ticker / latest price

**Purpose/consumers.** Đây là state phục vụ dashboard, signal engine cần “giá hiện tại”, health checks, valuation và đôi khi execution logic. Nó không phải dataset lịch sử quan trọng nhất nếu bạn đã lưu trades, vì last price có thể được xác định từ trade mới nhất. Binance ticker stream chứa last price, last quantity, best bid/ask và rolling 24h statistics; Spot ticker hiện push theo nhịp 1 giây. Coinbase cho thấy một thiết kế khác: ticker có thể update mỗi match, còn ticker batch chỉ đưa latest price mỗi 5 giây khi thay đổi.

**Nguồn.** Có ba lựa chọn:

| Thiết kế | Source | Throughput | Fidelity | Complexity |
|---|---|---:|---|---|
| Derive latest | trade WS | không thêm stream | cao | thấp |
| Ticker WS | exchange ticker WS | thấp–vừa | exchange-native | thấp |
| REST polling | ticker REST | cố định | sample only | rất thấp |

**Khuyến nghị MVP:** derive `last_price` từ trades và dùng ticker WS/REST làm nguồn reconciliation. Không cần persist mỗi update ticker trừ khi strategy thực sự sử dụng rolling 24h fields.

Event/state model:

```text
Trade event
BTC 100,000
     ↓
current_state.last_price = 100,000

Trade event
BTC 100,001
     ↓
current_state.last_price = 100,001
```

**Sampling:** 1s cho monitoring hoặc strategy nhanh; 5–30s nếu chỉ dashboard; không lưu per-tick ticker nếu trades đã được lưu.

**Backfill/resync:** ticker không cần backfill lịch sử riêng. Sau reconnect, fetch current ticker hoặc chờ WS event mới; lịch sử last-price có thể lấy lại từ trade history. Binance cung cấp public historical files daily/monthly qua Data Collection, bao gồm historical market data dùng cho backfill.


## Trades

Đây là **nguồn event quan trọng nhất của MVP**. Consumers gồm feature engineering, OHLCV reconstruction, buy/sell pressure, VWAP, volume, trade-count features, backtesting và market microstructure sau này.

Binance Spot có raw trade stream, mỗi trade có trade ID, price, quantity, trade time và maker-side flag; Spot `aggTrade` aggregate theo một taker order. Binance futures `aggTrade` hiện aggregate market fills có cùng price và taking side mỗi 100 ms.

### Raw trade hay aggregated trade

| Option | Fidelity | Volume data | Dễ backfill | Dùng cho |
|---|---|---:|---|---|
| Raw trade | cao nhất | cao | tùy exchange | microstructure |
| Exchange `aggTrade` | cao | thấp hơn | tốt trên Binance | MVP/ML |
| 1s aggregate tự tạo | trung bình | rất thấp | dễ | strategy chậm |

**MVP:** nếu Binance-centric, `aggTrade` là lựa chọn rất hợp lý. Nếu nghiên cứu exact trade count/order-flow sau này, lưu raw trades nếu exchange cung cấp.


**Ordering:** giữ `event_time`, source `trade_id/aggregate_trade_id`, `received_at`. Đừng sort bằng `received_at`. Nếu exchange có ID tuần tự, dùng nó để phát hiện gap; semantics của ID phải nằm trong adapter exchange.

**Backfill:** Binance futures REST `aggTrades` hiện chỉ query trade history trong 48 giờ ở endpoint đó, trong khi changelog hiện cho biết `historicalTrades` futures đã giảm data availability từ 3 tháng xuống 1 tháng vào tháng 3/2026; do đó archive của chính bạn hoặc Binance public data là cần thiết nếu muốn recovery sâu.


## OHLCV một phút

OHLCV là **aggregate theo time window**, không phải một event nguyên thủy.

```text
Trades 10:00:00 ... 10:00:59
              ↓
         candle 10:00
    O / H / L / C / V
```

Binance WS kline cung cấp open/close/high/low/volume, trade count, taker-buy volume và flag `x` cho biết candle đã đóng; futures kline hiện push update của candle đang chạy mỗi 250 ms. Bybit dùng `confirm=true` để chỉ candle đã đóng.

Có ba design hợp lệ.

| Design | Nguồn truth | Cost | Consistency | Khuyến nghị |
|---|---|---:|---|---|
| Exchange candles | WS/REST kline | thấp | theo exchange | **MVP** |
| Derive từ trades | raw trades | trung bình | kiểm soát hoàn toàn | research |
| Dual | cả hai | cao hơn | reconciliation tốt | production |

### MVP

Subscribe candle WS nhưng **chỉ finalize/persist candle đóng**; candle đang mở có thể giữ in-memory/upsert nếu UI cần.

**Backfill:** REST kline theo `[startTime,endTime]`; after reconnect, query từ `last_closed_candle + 1m` đến hiện tại và `UPSERT`. Binance còn khuyên dùng historical data collection cho historical klines.

**Reconciliation:** mỗi 5–30 phút hoặc sau reconnect:

```text
local candle
      vs
exchange REST candle
```

Mismatch ở closed candle → overwrite theo nguồn truth đã chọn và raise metric.

### Derive từ trades

Điểm mạnh: cùng semantics ở mọi exchange. Điểm yếu: gap trong trade feed làm candle của bạn sai.


## Funding rate

Funding có **hai loại dữ liệu nên phân biệt**:

```text
current / estimated funding
        ≠
funding actually settled
```

Consumers gồm futures feature engineering, carry/basis strategy, regime detection, leverage sentiment và cost-of-holding.

Binance futures REST `/fapi/v1/fundingRate` trả historical settled funding với `symbol`, `fundingRate`, `fundingTime` và mark price liên quan. `/fapi/v1/fundingInfo` còn trả adjusted cap/floor và `fundingIntervalHours`; vì interval có thể được điều chỉnh, không nên hard-code “8 giờ”. Bybit cũng ghi rõ funding interval phụ thuộc symbol và nên đọc từ instruments info.

### Design nhẹ nhất

Poll/backfill **settled funding events** qua REST.


Pattern:

```text
startup
  ↓
fetch funding history since checkpoint
  ↓
persist
  ↓
schedule around next funding time
  ↓
REST reconcile again
```

Throughput cực thấp.

### Design giàu dữ liệu hơn

Binance Mark Price WS hiện push mỗi 1 hoặc 3 giây và cùng payload chứa:

```text
mark price
index price
funding rate
next funding time
```

nên chỉ một stream có thể tạo cả `mark/index state` và funding estimate history.


Không nhất thiết lưu mỗi 1s; sample 30s hoặc 1m thường đủ cho strategy không phải HFT.

**Backfill:** REST funding history hỗ trợ start/end time và pagination; Binance trả ascending khi chỉ định range.


**Trade-off:** funding settlement rất rẻ và có giá trị cao → nên MVP. Estimated funding history là optional.

## Open interest

OI là **state**, không phải event. Exchange thường cho biết “OI hiện tại là X”, chứ không đưa event:

```text
position A opened +10
position B closed -7
```

để bạn reconstruct chính xác mọi thay đổi.

Binance `/fapi/v1/openInterest` trả current OI của một symbol. Endpoint historical statistics `/futures/data/openInterestHist` hỗ trợ các bucket bắt đầu từ 5m và hiện chỉ giữ dữ liệu latest một tháng. Bybit `/v5/market/open-interest` cho phép historical query đến launch time của symbol, nhưng docs cảnh báo latency có thể tăng khi thị trường biến động cực mạnh.

Do đó đây là ứng viên điển hình cho **polling/sampling**.

### Các mức ingest

| Pattern | Interval | Rows/100 symbols/ngày | Dùng cho |
|---|---:|---:|---|
| Lightweight | 5m | 28,800 | swing / 15m+ |
| MVP cân bằng | 1m | 144,000 | 1m features |
| Fast | 10s | 864,000 | intraday nhanh |
| Very fast | 1s | 8.64M | chỉ khi chứng minh cần |

Tôi chọn **1 phút** cho MVP; nếu model target 15m–1h, 5 phút cũng rất hợp lý.


Từ đó model dùng feature:

```text
OI
ΔOI 1m
ΔOI 5m
ΔOI / OI
price return × ΔOI
funding × ΔOI
```

**Backfill:** mở current polling sớm rồi chạy historical OI song song; overlap được dedupe bằng timestamp/resolution và source priority. Sau outage, backfill exact gap nếu exchange còn giữ historical resolution đó. Cửa sổ lịch sử có giới hạn nghĩa là việc tự lưu OI có giá trị hơn ticker state.


## Metadata của symbol và exchange

Metadata là **slowly changing dimension** và rất quan trọng cho correctness hơn là cho ML.

Binance futures `exchangeInfo` cung cấp symbol, contract type, onboard/delivery date, status, base/quote/margin assets, tick size, quantity step size, minimum/maximum quantities và nhiều trading filters. Binance đặc biệt cảnh báo không dùng `pricePrecision` thay cho `tickSize`, hay `quantityPrecision` thay cho `stepSize`.

Bybit instruments info tương tự, và docs hiện cảnh báo linear instruments đã vượt default page size 500 nên phải paginate; một số quantity-limit fields còn được điều chỉnh định kỳ, vì vậy metadata không nên được coi là static forever.

Consumers:

```text
collectors
symbol discovery
order validator
position sizing
normalization
backtesting
data QA
exchange adapters
```


**Sampling:** worker phải schedule refresh ngay khi startup rồi chạy 1h/6h/daily tùy exchange, nhưng network fetch không được block ASGI startup; API dùng cached metadata hoặc báo data-degraded khi chưa có. Trước execution cũng nên đảm bảo metadata không quá stale.

**Backfill:** metadata hiện tại không giúp biết historical tick sizes/trading status tại ngày xưa. Vì vậy **version history nên bắt đầu lưu từ ngày đầu**, ngay cả khi chỉ mỗi lần có change.


## Giai đoạn sau: best bid/ask, order book, liquidation và mark/index price

Bốn feed này nên được triển khai sau MVP chủ yếu vì chúng hoặc có **data rate cao hơn**, hoặc có **semantics exchange-specific** và yêu cầu recovery tinh vi hơn. Riêng mark/index price khá rẻ và có thể kéo lên MVP nếu bot tập trung perpetual futures.

**Best bid/ask.** Đây là top-of-book state:

```json
{
  "venue": "binance",
  "symbol": "BTCUSDT",
  "time": "2026-09-06T10:00:00.123Z",
  "bidPrice": "100000.1",
  "bidQty": "1.82",
  "askPrice": "100000.2",
  "askQty": "0.94",
  "updateId": 400900217
}
```

Binance `<symbol>@bookTicker` push real-time khi best bid/ask price hoặc quantity thay đổi, với update ID, bid/ask price và quantity.


Hai chiến lược:

| BBO strategy | Volume | Information |
|---|---:|---|
| 1s sample | thấp | đủ spread/mid-price cơ bản |
| every update | cao | microstructure |
| derive từ local book | không thêm feed | cần orderbook engine |

MVP-plus nên sample 1s; HFT-grade giữ every update.

Backfill BBO tick-by-tick thường không đáng tin cậy bằng chính archive của bạn; reconnect thì fetch fresh state và tiếp tục. Monitor stale BBO, crossed book (`bid > ask` ngoài các market phases cho phép), spread, update-rate và lag.

**Order-book snapshot + delta.** Đây là feed đòi hỏi nghiêm ngặt nhất.

Snapshot không có một universal format. Bybit L2 snapshot biểu diễn mỗi level cơ bản bằng:

```json
{
  "b": [
    ["100000.0", "1.82"],
    ["99999.9", "2.40"]
  ],
  "a": [
    ["100000.1", "0.94"],
    ["100000.2", "3.10"]
  ]
}
```

tức `[price, quantity]`.

OKX minh họa rõ tại sao adapter phải exchange-specific: REST book level của họ có dạng đại ý:

```json
["41006.8", "0.60038921", "0", "1"]
```

trong đó có price, quantity và **number of orders at that price level**, ngoài một field legacy. OKX REST depth hỗ trợ tới 400 levels/side; WS `books` gửi initial full snapshot 400 levels rồi incremental changes 100 ms, còn một số L2 tick-by-tick channels có nhịp 10 ms và access conditions riêng.


**Liquidation stream.** Đây là event nhưng chất lượng feed khác nhau đáng kể giữa exchanges. Bybit `allLiquidation.{symbol}` hiện push tất cả liquidation events theo batch 500 ms với side, executed size và bankruptcy price.

Trong khi Binance futures liquidation stream hiện là **snapshot feed**: với mỗi symbol, chỉ latest liquidation order trong mỗi 1000 ms được push. Vì vậy Binance `forceOrder` **không thể được hiểu như complete tick-by-tick liquidation tape** nếu nhiều liquidations xảy ra cùng symbol trong một giây. Đây là một trade-off dữ liệu rất quan trọng khi train model đa-exchange.

JSON normalized:

```json
{
  "venue": "bybit",
  "symbol": "BTCUSDT",
  "time": "2026-09-06T10:00:00.123Z",
  "liquidatedSide": "long",
  "quantity": "2.4",
  "price": "99500",
  "sourceSemantics": "all_liquidations_500ms"
}
```


Với liquidation, **absence of events không đồng nghĩa feed chết**. Monitor WebSocket heartbeat/connection riêng, không alert `"0 liquidation events trong 5 phút"`.

Backfill có thể không tái tạo chính xác stream history tùy exchange; do đó raw archive của bạn có giá trị cao. Consumers thường aggregate:

```text
long liquidation volume / 1m
short liquidation volume / 1m
liquidation count
large liquidation count
liquidation / normal trade volume
```


**Mark price / index price.** Đây là state có throughput thấp hơn order book và về mặt kỹ thuật khá dễ. Với Binance futures, cùng Mark Price WS có thể cung cấp mark price, index price, current funding rate và next funding time mỗi 1s hoặc 3s.

JSON:

```json
{
  "venue": "binance",
  "symbol": "BTCUSDT",
  "time": "2026-09-06T10:00:00Z",
  "markPrice": "100020.3",
  "indexPrice": "100002.1",
  "fundingRate": "0.0001",
  "nextFundingTime": "2026-09-06T16:00:00Z"
}
```


Một sample 1s cho 100 symbols đã là 8.64 triệu rows/ngày; nếu model không cần resolution đó, 5s/10s/30s làm storage giảm tuyến tính. Mark/index thường thay đổi liên tục nhưng signal nghiên cứu hay quan tâm hơn đến:

```text
mark - index
(mark - index) / index
last - mark
Δbasis
basis volatility
```

nên sampling 5–30s là alternative rất đáng cân nhắc.

Backfill có chất lượng tốt hơn BBO: Binance có REST mark-price, mark-price kline và index-price kline endpoints; Bybit cũng có riêng mark-price và index-price kline APIs.


Tổng thể, đường tiến hóa hợp lý nhất cho pipeline này là:

```text
MVP
│
├── Trades             event, WS, durable
├── OHLCV 1m           closed-state, WS + REST reconcile
├── Funding settlement event, REST
├── OI                 sampled state, REST 1m/5m
├── Metadata           versioned state, REST
└── Latest price       derive/state, không cần lịch sử riêng
        │
        ▼
MVP+
│
├── Mark/index 5s–30s
└── Best bid/ask 1s
        │
        ▼
Market microstructure
│
├── liquidation events
└── order-book snapshot + delta
        │
        ▼
HFT-grade
```

## Tài liệu tham khảo chính thức cho MVP Binance

- Binance public data archive: https://github.com/binance/binance-public-data/blob/master/README.md
- Binance Spot API/streams: https://developers.binance.com/docs/binance-spot-api-docs
- Binance USD-M Futures API/streams: https://developers.binance.com/docs/derivatives/usds-margined-futures

Các nhận xét về exchange khác chỉ là rationale cho adapter boundary và không mở rộng scope MVP ngoài Binance Spot + USD-M.
