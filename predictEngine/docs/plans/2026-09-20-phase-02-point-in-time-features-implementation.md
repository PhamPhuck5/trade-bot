# Kế hoạch triển khai Phase 2 — Point-in-Time Features

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Xây một feature pipeline point-in-time dùng chung cho training và live, vẫn tạo feature row có quality metadata khi dữ liệu bị thiếu hoặc có gap.

**Architecture:** Dữ liệu đã chuẩn hóa từ Phase 1 được ingest vào `PointInTimeView`; view chỉ trả record thực sự khả dụng tại `as_of`. `MinuteBarBuilder` hợp nhất raw aggTrades, Historian `PT1M market_statistics` và closed candles thành minute bars, đồng thời bảo toàn trade statistics mà Historian đã tính. Các feature family là pure functions, sau đó `FeaturePipeline` hợp nhất values, missing masks, ages, coverage, source quality, phân loại global diagnostic `FULL`, `DEGRADED`, `MINIMAL` hoặc `UNAVAILABLE`, và gắn một `gap_profile` deterministic. Phase 3 giữ các diagnostics này; Phase 4–7 đánh giá lại theo `ModelInputContract` để tạo population và route, nên missing feature model không dùng không tự kích hoạt fallback.

**Tech Stack:** Python 3.13, Pydantic 2, standard-library `datetime`/`decimal`/`math`/`statistics`, pytest, Ruff, mypy strict.

**Spec:** `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md` — mục “Phase 2 — Point-in-time feature pipeline chịu được data gap” và `predictEngine/docs/specs/2026-09-21-gap-fallback-model-routing-design.md`. Phase 1 dependency: `predictEngine/docs/plans/2026-09-20-phase-01-data-inputs-implementation.md`. Historian semantics: `historian/Taget.md`, `historian/DATA_STRATEGY.md` và `historian/migrations/004_time_series.sql`.

## Global Constraints

- Phase 1 contracts và adapters phải được implement trước Phase 2.
- Training và live phải gọi cùng `FeaturePipeline.build()`; không có implementation feature riêng cho backtest.
- Mọi query feature có `as_of` timezone-aware UTC; record có availability sau `as_of` tuyệt đối không được dùng.
- Closed candle chỉ khả dụng sau `max(close_time, received_time)`.
- Funding/OI chỉ khả dụng sau `received_time`; last-known value phải đi cùng age và mask.
- `market_statistics` chỉ khả dụng khi `end_time <= as_of` và `source_cutoff <= as_of`; `computed_at` được giữ làm lineage, không thay thế event-time cutoff.
- Chỉ đọc `PT1M market_statistics` có `is_final=true` cho `market_v1`; `provisional` không được nâng thành final bằng logic phía predictEngine.
- Với cùng một minute, chọn đúng một source theo coverage/finality rồi dùng toàn bộ price/volume/trade-statistics từ source đó; không ghép các field của nhiều source để tránh một row có provenance mơ hồ.
- Archive aggTrade không có `received_time`, vì vậy availability của nó bằng `event_time`.
- Missing numeric feature dùng `math.nan` và `missing[name] = True`; không zero-fill một giá trị chưa quan sát.
- Zero chỉ được giữ khi input thực sự quan sát được bằng zero, ví dụ volume bằng zero.
- Gap không mặc định tạo `UNAVAILABLE`. Chỉ thiếu/stale price anchor mới làm row `UNAVAILABLE`.
- `FULL`, `DEGRADED`, `MINIMAL` là feature quality tier, chưa phải model routing implementation.
  `FULL` chỉ hợp lệ khi `gap_profile=none`; feature gap được support sẽ cap tier ở `DEGRADED`
  nhưng không tự biến row thành `UNAVAILABLE`.
- Tier/profile trên `FeatureRow` mô tả toàn bộ feature-set version. Chúng là diagnostics, không
  phải universal model eligibility: Phase 4–7 phải đánh giá lại row theo input contract của model;
  missing feature model không dùng không tự kích hoạt fallback.
- `gap_profile` phải được derive hoàn toàn từ masks/coverage/gap metadata, không dựa vào target,
  model output hoặc dữ liệu sau `as_of`.
- Không implement labels, cost model, model training, calibration, backtest hoặc prediction trong Phase 2.
- Không thêm pandas, Polars, NumPy, feature store hoặc online database; benchmark trước khi thêm dependency.
- Feature names và formulas phải version hóa trong `FeatureSetConfig.version`.
- `first_sequence`, `last_sequence`, checksum, import ID và gap ID chỉ là lineage/quality; tuyệt đối không đưa vào model feature.
- Metadata instrument như `tick_size`, `step_size`, precision, limits, `contract_size` và funding interval không được coi là static vĩnh viễn. Chỉ dùng chúng làm feature khi có snapshot point-in-time với `observed_at <= as_of`.

## Feature set `market_v1`

`market_v1` là một feature catalog/pipeline version đã implement, không phải danh sách feature bắt
buộc cho mọi model. Model được chọn subset cấu hình qua contract riêng; feature/model version sau
có thể thêm implementation và contract mới mà không mở rộng một global fixed mapping.

| Family | Feature names | Formula/semantics |
|---|---|---|
| Return | `return_1m`, `return_5m`, `return_15m`, `return_60m` | `log(last_close / close_at_or_before(as_of-window))` |
| Volatility | `vol_5m`, `vol_15m`, `vol_60m` | population stdev của adjacent 1m log returns trong window |
| Range | `range_1m` | `(high-low)/close` của minute bar cuối |
| Liquidity | `log_quote_volume_1m`, `volume_ratio_5m`, `vwap_distance_1m` | `log1p(quote_volume)`, last/mean, `(close-vwap)/vwap` |
| Flow | `imbalance_1m`, `imbalance_5m`, `imbalance_15m` | `(buy-sell)/(buy+sell)` trên window |
| Trade activity | `log_agg_event_count_1m`, `log_underlying_trade_count_1m`, `underlying_per_agg_event_1m`, `log_mean_agg_quantity_1m`, `log_mean_agg_notional_1m`, `quantity_range_ratio_1m`, `notional_range_ratio_1m` | Feature trực tiếp từ `features.trades` của Historian hoặc được reduce từ raw aggTrade theo cùng semantics; chi tiết ngay dưới bảng |
| Funding | `funding_rate`, `funding_age_seconds` | latest settled funding as-of |
| Open interest | `open_interest`, `oi_change_5m`, `oi_change_15m`, `oi_change_60m`, `oi_age_seconds` | latest OI và relative change |
| Context | `ctx_<symbol>_return_5m/15m/60m` | return của context instruments tại cùng `as_of` |
| Calendar | `tod_sin`, `tod_cos`, `dow_sin`, `dow_cos` | cyclic UTC time encodings |

Quy ước chính xác cho family `trade_activity`:

- `log_agg_event_count_1m = log1p(aggregate_event_count)`.
- `log_underlying_trade_count_1m = log1p(underlying_trade_count)`; missing nếu native trade IDs không cho phép Historian xác định count chính xác.
- `underlying_per_agg_event_1m = underlying_trade_count / aggregate_event_count`; missing nếu một trong hai count không khả dụng hoặc denominator bằng zero.
- `log_mean_agg_quantity_1m = log1p(mean_quantity)` và `log_mean_agg_notional_1m = log1p(mean_notional)`. Trong Historian, hai mean này là mean trên **aggregate event**, không phải native trade.
- `quantity_range_ratio_1m = (max_quantity-min_quantity)/mean_quantity` và `notional_range_ratio_1m = (max_notional-min_notional)/mean_notional`; missing nếu mean không khả dụng hoặc không dương.
- `first_sequence` và `last_sequence` được giữ để audit/order validation, không phải feature.

`trade_activity` là optional family trong `market_v1`: candle fallback không được giả lập aggregate-event statistics từ `trade_count`. Thiếu family này tạo `NaN + mask + coverage/source quality`, nhưng không tự động hạ core tier.

### Historian contract bắt buộc cho `market_v1`

- Payload `PT1M market_statistics` phải giữ `feature_schema_version`, `source_cutoff`, `is_final`, `features.trades` và `coverage.trades` qua adapter Phase 1 (`coverage` được normalize thành `native_coverage`).
- `features.trades` phải hỗ trợ toàn bộ schema v1 của Historian: OHLC/VWAP/volumes, taker-buy/sell base volume, aggregate/underlying counts, first/last sequence và min/max/mean quantity/notional. Field optional phải được giữ là `None`, không bị đổi thành zero.
- `coverage.trades` phải truyền được ít nhất `state`, `terminal`, `complete`, `source` và `known_gap_ids`. `verified + terminal + complete` mới được source quality `VERIFIED`; `provisional` không được chọn cho row final.
- Archive path phải reduce raw aggTrade bằng cùng semantics với `historian.statistics.trades.TradeAccumulator`, gồm native-ID range validation cho `underlying_trade_count`.
- Funding/OI tiếp tục dùng authoritative raw records của Phase 1 cho live/recent. Nếu adapter sau này đưa `features.funding` hoặc `features.open_interest` từ final statistics vào cùng batch, phải normalize về cùng sparse snapshot contract, không double-count và không forward-fill thành observation.
- Final statistics payload phải có fixture/conformance tests theo transport-neutral input contract.
  Cách Historian expose/query/export dữ liệu thuộc service/orchestrator và không phải dependency
  triển khai của predictEngine.

### Phạm vi “static” trong v1

`market_v1` không thêm symbol/exchange one-hot hoặc current instrument metadata. Identity field cố định thường không có giá trị khi train per-instrument, còn metadata như tick/step/limits có thể đổi theo thời gian và gây leakage nếu lấy trạng thái hiện tại cho dữ liệu quá khứ. Các feature metadata point-in-time và feature engineering giàu hơn được định nghĩa ở backlog `market_v2` (`BL-009`).

## Quality policy mặc định

- `FULL`: price anchor age `<=120s`, không có core gap, coverage của từng core family `>=0.95`.
- `DEGRADED`: price anchor age `<=300s`, minimum core-family coverage `>=0.60`.
- `MINIMAL`: price anchor age `<=300s`, nhưng core coverage dưới `0.60`; row vẫn chứa anchor và các feature còn tính được.
- `UNAVAILABLE`: không có price anchor hoặc anchor age `>300s`.
- Core families: `return`, `volatility`, `range`, `liquidity`, `flow`.
- Trade activity, funding, OI và context là optional đối với core anchor. Thiếu chúng cap global
  `market_v1` tier ở `DEGRADED`, nhưng model-relative assessment được phép bỏ qua family mà contract
  model không sử dụng.

## File Structure

```text
predictEngine/
├── src/predict_engine/features/
│   ├── __init__.py
│   ├── contracts.py        # Feature config, fragments, row, quality tier
│   ├── point_in_time.py    # Availability rules and indexed in-memory view
│   ├── minute_bars.py      # Normalize trades/statistics/candles to minute bars
│   ├── core.py             # Return/vol/range/liquidity/flow formulas
│   ├── trade_activity.py   # Historian trade-statistics features
│   ├── context.py          # Funding/OI/context/calendar formulas
│   ├── quality.py          # Tier classification and quality reasons
│   ├── pipeline.py         # Shared train/live orchestration
│   └── missingness.py      # Deterministic missing-data scenarios
├── tests/unit/features/
│   ├── test_contracts.py
│   ├── test_point_in_time.py
│   ├── test_minute_bars.py
│   ├── test_core.py
│   ├── test_trade_activity.py
│   ├── test_context.py
│   ├── test_quality_pipeline.py
│   └── test_missingness.py
└── tests/integration/
    └── test_feature_source_parity.py
```

## Review Focus

1. Record có series time cũ nhưng `received_time` sau `as_of` phải bị loại; test trong Task 2.
2. Open candle và market-statistics row có `source_cutoff > as_of` không được đi vào minute bars; test trong Task 3.
3. Trade statistics từ raw archive và Historian phải có cùng semantics; unknown `underlying_trade_count` phải là missing, không phải zero; test trong Tasks 3 và 5.
4. Thiếu trade activity/funding/OI/context phải sinh `NaN + mask + age/coverage/source quality`, không sinh zero và không làm crash; test trong Tasks 5–7.
5. Gap ở core window phải làm giảm coverage/tier nhưng vẫn trả feature row nếu price anchor còn hợp lệ; test trong Tasks 7–8.
6. Equivalent archive và Historian inputs phải tạo cùng feature vector; test integration trong Task 8.

---

### Task 1: Define feature contracts and versioned configuration

**Files:**
- Create: `predictEngine/src/predict_engine/features/contracts.py`
- Create: `predictEngine/tests/unit/features/test_contracts.py`

**Interfaces:**
- Consumes: `InstrumentKey`, `UtcDateTime` và `FrozenModel` từ `predict_engine.data.contracts`.
- Produces: `FeatureFamily`, `FeatureQualityTier`, `GapProfile`, `FeatureSetConfig`, `FeatureFragment`, `FeatureRow`.

- [ ] **Step 1: Write failing contract tests**

Create `predictEngine/tests/unit/features/test_contracts.py`:

```python
from datetime import UTC, datetime
from math import isnan

import pytest
from pydantic import ValidationError

from predict_engine.data import InstrumentKey, MarketType
from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureFragment,
    FeatureQualityTier,
    GapProfile,
    FeatureRow,
    FeatureSetConfig,
    FeatureSourceQuality,
)


def test_market_v1_config_has_sorted_positive_windows() -> None:
    config = FeatureSetConfig()
    assert config.version == "market_v1"
    assert config.return_windows_minutes == (1, 5, 15, 60)
    assert config.context_symbols == ("ETHUSDT", "SOLUSDT")


def test_config_rejects_duplicate_or_nonpositive_windows() -> None:
    with pytest.raises(ValidationError):
        FeatureSetConfig(return_windows_minutes=(1, 1, 5))
    with pytest.raises(ValidationError):
        FeatureSetConfig(volatility_windows_minutes=(0, 5))


def test_feature_row_preserves_nan_and_explicit_missing_mask() -> None:
    row = FeatureRow(
        instrument=InstrumentKey(
            exchange="binance",
            market_type=MarketType.USD_M_PERPETUAL,
            symbol="BTCUSDT",
        ),
        as_of=datetime(2026, 1, 1, tzinfo=UTC),
        feature_set_version="market_v1",
        values={"funding_rate": float("nan")},
        missing={"funding_rate": True},
        ages_seconds={"funding_rate": None},
        feature_coverage={"funding_rate": 0.0},
        feature_source_quality={"funding_rate": FeatureSourceQuality.MISSING},
        family_coverage={FeatureFamily.FUNDING: 0.0},
        quality_tier=FeatureQualityTier.DEGRADED,
        gap_profile=GapProfile.MISSING_FUNDING,
        quality_reasons=("funding_missing",),
        anchor_time=datetime(2026, 1, 1, tzinfo=UTC),
    )
    assert isnan(row.values["funding_rate"])
    assert row.missing["funding_rate"] is True
    with pytest.raises(ValidationError, match="full_quality_requires_no_gap_profile"):
        FeatureRow(
            **(
                row.model_dump()
                | {"quality_tier": FeatureQualityTier.FULL}
            )
        )


def test_fragment_requires_matching_keys() -> None:
    with pytest.raises(ValidationError):
        FeatureFragment(
            family=FeatureFamily.RETURN,
            values={"return_1m": 0.1},
            missing={},
            ages_seconds={"return_1m": 60.0},
            coverage={"return_1m": 1.0},
            source_quality={"return_1m": FeatureSourceQuality.OBSERVED},
        )


def test_fragment_rejects_nan_without_missing_mask() -> None:
    with pytest.raises(ValidationError):
        FeatureFragment(
            family=FeatureFamily.RETURN,
            values={"return_1m": float("nan")},
            missing={"return_1m": False},
            ages_seconds={"return_1m": None},
            coverage={"return_1m": 0.0},
            source_quality={"return_1m": FeatureSourceQuality.MISSING},
        )
```

- [ ] **Step 2: Run tests and confirm RED**

Run from `predictEngine/`:

```bash
uv run pytest tests/unit/features/test_contracts.py -v
```

Expected: FAIL because `predict_engine.features.contracts` does not exist.

- [ ] **Step 3: Implement contracts and config validation**

Create `predictEngine/src/predict_engine/features/contracts.py`:

```python
from __future__ import annotations

from enum import StrEnum
from math import isfinite, isnan

from pydantic import ConfigDict, Field, model_validator

from predict_engine.data.contracts import FrozenModel, InstrumentKey, UtcDateTime


class FeatureFamily(StrEnum):
    RETURN = "return"
    VOLATILITY = "volatility"
    RANGE = "range"
    LIQUIDITY = "liquidity"
    FLOW = "flow"
    TRADE_ACTIVITY = "trade_activity"
    FUNDING = "funding"
    OPEN_INTEREST = "open_interest"
    MARKET_CONTEXT = "market_context"
    CALENDAR = "calendar"


class FeatureSourceQuality(StrEnum):
    VERIFIED = "verified"
    OBSERVED = "observed"
    PROVISIONAL = "provisional"
    DERIVED = "derived"
    MISSING = "missing"


class FeatureQualityTier(StrEnum):
    FULL = "full"
    DEGRADED = "degraded"
    MINIMAL = "minimal"
    UNAVAILABLE = "unavailable"


class GapProfile(StrEnum):
    NONE = "none"
    MISSING_TRADE_ACTIVITY = "missing_trade_activity"
    MISSING_FUNDING = "missing_funding"
    MISSING_OPEN_INTEREST = "missing_open_interest"
    MISSING_MARKET_CONTEXT = "missing_market_context"
    PARTIAL_CORE_WINDOW = "partial_core_window"
    MULTI_FAMILY_GAP = "multi_family_gap"


class FeatureSetConfig(FrozenModel):
    version: str = Field(default="market_v1", min_length=1)
    return_windows_minutes: tuple[int, ...] = (1, 5, 15, 60)
    volatility_windows_minutes: tuple[int, ...] = (5, 15, 60)
    imbalance_windows_minutes: tuple[int, ...] = (1, 5, 15)
    oi_change_windows_minutes: tuple[int, ...] = (5, 15, 60)
    context_return_windows_minutes: tuple[int, ...] = (5, 15, 60)
    context_symbols: tuple[str, ...] = ("ETHUSDT", "SOLUSDT")
    full_anchor_age_seconds: int = 120
    maximum_anchor_age_seconds: int = 300
    full_core_coverage: float = 0.95
    degraded_core_coverage: float = 0.60

    @model_validator(mode="after")
    def validate_config(self) -> "FeatureSetConfig":
        window_sets = (
            self.return_windows_minutes,
            self.volatility_windows_minutes,
            self.imbalance_windows_minutes,
            self.oi_change_windows_minutes,
            self.context_return_windows_minutes,
        )
        if any(not values or any(value <= 0 for value in values) for values in window_sets):
            raise ValueError("feature_windows_must_be_positive")
        if any(tuple(sorted(set(values))) != values for values in window_sets):
            raise ValueError("feature_windows_must_be_unique_and_sorted")
        if len(set(self.context_symbols)) != len(self.context_symbols):
            raise ValueError("context_symbols_must_be_unique")
        if not 0 <= self.degraded_core_coverage <= self.full_core_coverage <= 1:
            raise ValueError("coverage_thresholds_invalid")
        if self.full_anchor_age_seconds > self.maximum_anchor_age_seconds:
            raise ValueError("anchor_age_thresholds_invalid")
        return self

    @property
    def maximum_lookback_minutes(self) -> int:
        return max(
            *self.return_windows_minutes,
            *self.volatility_windows_minutes,
            *self.imbalance_windows_minutes,
            *self.oi_change_windows_minutes,
            *self.context_return_windows_minutes,
        )


class FeatureFragment(FrozenModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=True)

    family: FeatureFamily
    values: dict[str, float]
    missing: dict[str, bool]
    ages_seconds: dict[str, float | None]
    coverage: dict[str, float]
    source_quality: dict[str, FeatureSourceQuality]

    @model_validator(mode="after")
    def keys_and_ranges_match(self) -> "FeatureFragment":
        keys = set(self.values)
        if (
            keys != set(self.missing)
            or keys != set(self.ages_seconds)
            or keys != set(self.coverage)
            or keys != set(self.source_quality)
        ):
            raise ValueError("feature_fragment_keys_must_match")
        if any(not 0 <= value <= 1 for value in self.coverage.values()):
            raise ValueError("feature_coverage_out_of_range")
        for name, value in self.values.items():
            if self.missing[name] != (self.source_quality[name] is FeatureSourceQuality.MISSING):
                raise ValueError("missing_mask_and_source_quality_disagree")
            if self.missing[name] and not isnan(value):
                raise ValueError("missing_feature_must_be_nan")
            if not self.missing[name] and not isfinite(value):
                raise ValueError("observed_feature_must_be_finite")
        return self


class FeatureRow(FrozenModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=True)

    instrument: InstrumentKey
    as_of: UtcDateTime
    feature_set_version: str
    values: dict[str, float]
    missing: dict[str, bool]
    ages_seconds: dict[str, float | None]
    feature_coverage: dict[str, float]
    feature_source_quality: dict[str, FeatureSourceQuality]
    family_coverage: dict[FeatureFamily, float]
    quality_tier: FeatureQualityTier
    gap_profile: GapProfile
    quality_reasons: tuple[str, ...]
    anchor_time: UtcDateTime | None

    @model_validator(mode="after")
    def validate_maps(self) -> "FeatureRow":
        keys = set(self.values)
        if keys != set(self.missing) or keys != set(self.ages_seconds):
            raise ValueError("feature_row_keys_must_match")
        if keys != set(self.feature_coverage) or keys != set(self.feature_source_quality):
            raise ValueError("feature_row_coverage_keys_must_match")
        if any(not 0 <= value <= 1 for value in self.feature_coverage.values()):
            raise ValueError("feature_coverage_out_of_range")
        for name, value in self.values.items():
            if self.missing[name] != (
                self.feature_source_quality[name] is FeatureSourceQuality.MISSING
            ):
                raise ValueError("missing_mask_and_source_quality_disagree")
            if self.missing[name] and not isnan(value):
                raise ValueError("missing_feature_must_be_nan")
            if not self.missing[name] and not isfinite(value):
                raise ValueError("observed_feature_must_be_finite")
        if self.quality_tier is FeatureQualityTier.FULL:
            if self.gap_profile is not GapProfile.NONE:
                raise ValueError("full_quality_requires_no_gap_profile")
        elif self.quality_tier in {
            FeatureQualityTier.DEGRADED,
            FeatureQualityTier.MINIMAL,
        } and self.gap_profile is GapProfile.NONE:
            raise ValueError("non_full_quality_requires_gap_profile")
        return self

    @property
    def columns(self) -> tuple[str, ...]:
        return tuple(sorted(self.values))

    def vector(self) -> tuple[float, ...]:
        return tuple(self.values[name] for name in self.columns)
```

- [ ] **Step 4: Run tests and static checks**

```bash
uv run pytest tests/unit/features/test_contracts.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit Task 1**

```bash
git add predictEngine/src/predict_engine/features/contracts.py predictEngine/tests/unit/features/test_contracts.py
git commit -m "feat(predict-engine): define versioned feature contracts"
```

### Task 2: Build the point-in-time indexed view

**Files:**
- Create: `predictEngine/src/predict_engine/features/point_in_time.py`
- Create: `predictEngine/tests/unit/features/test_point_in_time.py`

**Interfaces:**
- Consumes: Phase 1 `MarketDataBatch`, record union, `series_key()` and `SourceContractError`.
- Produces: `StoredRecord`, `PointInTimeView.ingest()`, `records_as_of()`, `gaps_overlapping()`, `available_at()` and `record_time()`.

- [ ] **Step 1: Write failing point-in-time tests**

Create `predictEngine/tests/unit/features/test_point_in_time.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from predict_engine.data import (
    AggTradeRecord,
    CandleRecord,
    CoverageState,
    DataGap,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketStatisticsRecord,
    MarketType,
)
from predict_engine.data.errors import SourceContractError
from predict_engine.features.point_in_time import PointInTimeView


BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def test_old_event_received_after_as_of_is_not_visible() -> None:
    event = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    trade = AggTradeRecord(
        event_time=event,
        native_aggregate_id=1,
        first_native_trade_id=1,
        last_native_trade_id=1,
        price=Decimal("100"),
        quantity=Decimal("1"),
        quote_quantity=Decimal("100"),
        buyer_is_maker=True,
        native_source="websocket",
        received_time=event + timedelta(seconds=10),
    )
    view = PointInTimeView()
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=DataKind.AGG_TRADE,
            instrument=BTC,
            records=(trade,),
            coverage=CoverageState.COMPLETE,
        )
    )

    assert view.records_as_of(BTC, DataKind.AGG_TRADE, event + timedelta(seconds=5)) == ()
    assert len(view.records_as_of(BTC, DataKind.AGG_TRADE, event + timedelta(seconds=10))) == 1


def test_open_candle_is_never_visible_and_gap_is_queryable() -> None:
    start = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    candle = CandleRecord(
        interval_seconds=60,
        open_time=start,
        close_time=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("101"),
        low=Decimal("99"),
        close=Decimal("100"),
        base_volume=Decimal("1"),
        quote_volume=Decimal("100"),
        trade_count=1,
        taker_buy_base_volume=Decimal("0.4"),
        taker_buy_quote_volume=Decimal("40"),
        is_closed=False,
        native_source="exchange_ws",
        received_time=start + timedelta(minutes=1),
    )
    gap = DataGap(start=start, end=start + timedelta(minutes=1), reason="ws_gap")
    view = PointInTimeView()
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=DataKind.CANDLE,
            instrument=BTC,
            records=(candle,),
            coverage=CoverageState.PARTIAL,
            gaps=(gap,),
        )
    )

    assert view.records_as_of(BTC, DataKind.CANDLE, start + timedelta(minutes=2)) == ()
    assert view.gaps_overlapping(BTC, start, start + timedelta(minutes=2)) == (gap,)
```

- [ ] **Step 2: Run tests and confirm RED**

```bash
uv run pytest tests/unit/features/test_point_in_time.py -v
```

Expected: FAIL because `predict_engine.features.point_in_time` does not exist.

- [ ] **Step 3: Implement availability and series-time rules**

Create `predictEngine/src/predict_engine/features/point_in_time.py`:

```python
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime

from predict_engine.data.contracts import (
    AggTradeRecord,
    CandleRecord,
    CoverageState,
    DataGap,
    DataKind,
    FundingRecord,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketRecord,
    MarketStatisticsRecord,
    OpenInterestRecord,
    UtcDateTime,
)
from predict_engine.data.errors import SourceContractError
from predict_engine.data.sources.base import series_key


@dataclass(frozen=True, slots=True)
class StoredRecord:
    instrument: InstrumentKey
    input_source: InputSource
    batch_coverage: CoverageState
    record: MarketRecord


def record_time(record: MarketRecord) -> datetime:
    if isinstance(record, AggTradeRecord):
        return record.event_time
    if isinstance(record, CandleRecord):
        return record.open_time
    if isinstance(record, FundingRecord):
        return record.funding_time
    if isinstance(record, OpenInterestRecord):
        return record.sample_time
    if isinstance(record, MarketStatisticsRecord):
        return record.start_time
    raise TypeError("unsupported_market_record")


def available_at(stored: StoredRecord) -> datetime:
    record = stored.record
    if isinstance(record, AggTradeRecord):
        return record.received_time or record.event_time
    if isinstance(record, CandleRecord):
        return max(record.close_time, record.received_time)
    if isinstance(record, FundingRecord | OpenInterestRecord):
        return record.received_time
    if isinstance(record, MarketStatisticsRecord):
        return max(record.end_time, record.source_cutoff)
    raise TypeError("unsupported_market_record")


def _key(instrument: InstrumentKey, kind: DataKind) -> tuple[str, str, str, DataKind]:
    return instrument.exchange, instrument.market_type, instrument.symbol, kind


class PointInTimeView:
    def __init__(self) -> None:
        self._records: dict[tuple[str, str, str, DataKind], list[StoredRecord]] = defaultdict(list)
        self._identities: set[tuple[object, ...]] = set()
        self._gaps: dict[
            tuple[str, str, str, DataKind], list[DataGap]
        ] = defaultdict(list)

    def ingest(self, batch: MarketDataBatch) -> None:
        key = _key(batch.instrument, batch.data_type)
        for record in batch.records:
            if isinstance(record, CandleRecord) and not record.is_closed:
                continue
            identity = (*key, *series_key(record))
            if identity in self._identities:
                raise SourceContractError("duplicate_feature_input")
            self._identities.add(identity)
            self._records[key].append(
                StoredRecord(batch.instrument, batch.input_source, batch.coverage, record)
            )
        self._records[key].sort(key=lambda item: series_key(item.record))
        self._gaps[key].extend(batch.gaps)
        self._gaps[key].sort(key=lambda gap: (gap.start, gap.end, gap.reason))

    def records_as_of(
        self,
        instrument: InstrumentKey,
        kind: DataKind,
        as_of: UtcDateTime,
    ) -> tuple[StoredRecord, ...]:
        return tuple(
            item
            for item in self._records.get(_key(instrument, kind), ())
            if record_time(item.record) <= as_of and available_at(item) <= as_of
        )

    def gaps_overlapping(
        self,
        instrument: InstrumentKey,
        start: UtcDateTime,
        end: UtcDateTime,
        kinds: frozenset[DataKind] | None = None,
    ) -> tuple[DataGap, ...]:
        selected_kinds = frozenset(DataKind) if kinds is None else kinds
        return tuple(
            gap
            for kind in selected_kinds
            for gap in self._gaps.get(_key(instrument, kind), ())
            if gap.start < end and gap.end > start
        )
```

- [ ] **Step 4: Add tests for future market-statistics cutoff and duplicate identity**

Append to `predictEngine/tests/unit/features/test_point_in_time.py`:

```python
def test_statistics_waits_for_source_cutoff() -> None:
    start = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    row = MarketStatisticsRecord(
        duration_code="PT1M",
        start_time=start,
        end_time=start + timedelta(minutes=1),
        feature_schema_version=1,
        source_cutoff=start + timedelta(minutes=2),
        computed_at=start + timedelta(minutes=3),
        is_final=True,
        features={"trades": {"close": "100"}},
        native_coverage={"trades": {"complete": True}},
    )
    batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.MARKET_STATISTICS,
        instrument=BTC,
        records=(row,),
        coverage=CoverageState.VERIFIED,
    )
    view = PointInTimeView()
    view.ingest(batch)

    assert view.records_as_of(
        BTC, DataKind.MARKET_STATISTICS, start + timedelta(minutes=1)
    ) == ()
    assert len(
        view.records_as_of(
            BTC, DataKind.MARKET_STATISTICS, start + timedelta(minutes=2)
        )
    ) == 1


def test_duplicate_identity_is_rejected() -> None:
    event = datetime(2026, 1, 1, tzinfo=UTC)
    trade = AggTradeRecord(
        event_time=event,
        native_aggregate_id=1,
        first_native_trade_id=1,
        last_native_trade_id=1,
        price=Decimal("100"),
        quantity=Decimal("1"),
        quote_quantity=Decimal("100"),
        buyer_is_maker=True,
        native_source="websocket",
        received_time=event,
    )
    batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=(trade,),
        coverage=CoverageState.COMPLETE,
    )
    view = PointInTimeView()
    view.ingest(batch)

    with pytest.raises(SourceContractError) as caught:
        view.ingest(batch)
    assert caught.value.code == "duplicate_feature_input"
```

- [ ] **Step 5: Run tests and static checks**

```bash
uv run pytest tests/unit/features/test_point_in_time.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 6: Commit Task 2**

```bash
git add predictEngine/src/predict_engine/features/point_in_time.py predictEngine/tests/unit/features/test_point_in_time.py
git commit -m "feat(predict-engine): add point-in-time market view"
```

### Task 3: Normalize source records into canonical minute bars

**Files:**
- Create: `predictEngine/src/predict_engine/features/minute_bars.py`
- Create: `predictEngine/tests/unit/features/test_minute_bars.py`

**Interfaces:**
- Consumes: `PointInTimeView`, Phase 1 record types, toàn bộ Historian `features.trades` schema v1 và `coverage.trades`.
- Produces: `MinuteBar` giữ cả OHLCV/flow và exact trade statistics; `MinuteBarBuilder.build(view, instrument, as_of, lookback_minutes)`.

- [ ] **Step 1: Write failing normalization tests**

Create `predictEngine/tests/unit/features/test_minute_bars.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from predict_engine.data import (
    AggTradeRecord,
    CandleRecord,
    CoverageState,
    DataGap,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketStatisticsRecord,
    MarketType,
)
from predict_engine.features.minute_bars import MinuteBarBuilder
from predict_engine.features.point_in_time import PointInTimeView


BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def ingest(
    view: PointInTimeView,
    kind: DataKind,
    records,
    *,
    coverage: CoverageState = CoverageState.COMPLETE,
    gaps: tuple[DataGap, ...] = (),
) -> None:
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=kind,
            instrument=BTC,
            records=tuple(records),
            coverage=coverage,
            gaps=gaps,
        )
    )


def trade(start: datetime, trade_id: int, price: str, quantity: str, maker: bool):
    event_time = start + timedelta(seconds=trade_id)
    price_value = Decimal(price)
    quantity_value = Decimal(quantity)
    return AggTradeRecord(
        event_time=event_time,
        native_aggregate_id=trade_id,
        first_native_trade_id=trade_id,
        last_native_trade_id=trade_id,
        price=price_value,
        quantity=quantity_value,
        quote_quantity=price_value * quantity_value,
        buyer_is_maker=maker,
        native_source="websocket",
        received_time=event_time,
    )


def candle(start: datetime, close: str, *, is_closed: bool = True) -> CandleRecord:
    return CandleRecord(
        interval_seconds=60,
        open_time=start,
        close_time=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("102"),
        low=Decimal("98"),
        close=Decimal(close),
        base_volume=Decimal("3"),
        quote_volume=Decimal("300"),
        trade_count=2,
        taker_buy_base_volume=Decimal("2"),
        taker_buy_quote_volume=Decimal("200"),
        is_closed=is_closed,
        native_source="exchange_rest",
        received_time=start + timedelta(minutes=1),
    )


def statistics(start: datetime, close: str, *, final: bool = True, cutoff_minutes: int = 1):
    return MarketStatisticsRecord(
        duration_code="PT1M",
        start_time=start,
        end_time=start + timedelta(minutes=1),
        feature_schema_version=1,
        source_cutoff=start + timedelta(minutes=cutoff_minutes),
        computed_at=start + timedelta(minutes=max(cutoff_minutes, 1)),
        is_final=final,
        features={
            "trades": {
                "open": "100",
                "high": "102",
                "low": "98",
                "close": close,
                "vwap": "100.5",
                "base_volume": "3",
                "quote_volume": "301.5",
                "taker_buy_base_volume": "2",
                "taker_sell_base_volume": "1",
                "aggregate_event_count": 2,
                "underlying_trade_count": 3,
                "first_sequence": 10,
                "last_sequence": 11,
                "min_quantity": "1",
                "max_quantity": "2",
                "mean_quantity": "1.5",
                "min_notional": "100",
                "max_notional": "201.5",
                "mean_notional": "150.75",
            }
        },
        native_coverage={
            "trades": {
                "state": "verified",
                "terminal": True,
                "complete": True,
                "source": "binance_archive",
                "known_gap_ids": [],
            }
        },
    )


def test_aggregates_trades_into_one_minute_bar() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(
        view,
        DataKind.AGG_TRADE,
        (trade(start, 1, "100", "1", True), trade(start, 2, "102", "2", False)),
    )

    bars = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)

    assert len(bars) == 1
    assert (bars[0].open, bars[0].high, bars[0].low, bars[0].close) == (
        Decimal("100"),
        Decimal("102"),
        Decimal("100"),
        Decimal("102"),
    )
    assert bars[0].base_volume == Decimal("3")
    assert bars[0].quote_volume == Decimal("304")
    assert bars[0].vwap == Decimal("304") / Decimal("3")
    assert bars[0].aggregate_event_count == 2
    assert bars[0].underlying_trade_count == 2
    assert bars[0].mean_quantity == Decimal("1.5")
    assert bars[0].mean_notional == Decimal("152")
    assert bars[0].coverage_ratio == 1.0


def test_final_pt1m_statistics_beats_candle_for_same_minute() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(view, DataKind.CANDLE, (candle(start, "99"),))
    ingest(view, DataKind.MARKET_STATISTICS, (statistics(start, "101"),))

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.close == Decimal("101")
    assert bar.source == "market_statistics"
    assert bar.aggregate_event_count == 2
    assert bar.underlying_trade_count == 3
    assert bar.first_sequence == 10


def test_future_statistics_and_open_candle_are_excluded() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(view, DataKind.CANDLE, (candle(start, "99", is_closed=False),))
    ingest(
        view,
        DataKind.MARKET_STATISTICS,
        (statistics(start, "101", final=False, cutoff_minutes=2),),
    )

    bars = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)

    assert bars == ()


def test_known_gap_reduces_coverage_without_deleting_observation() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    gap = DataGap(start=start, end=start + timedelta(minutes=1), reason="known_gap")
    view = PointInTimeView()
    ingest(view, DataKind.CANDLE, (candle(start, "100"),), gaps=(gap,))

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.close == Decimal("100")
    assert bar.coverage_ratio <= 0.5


def test_partial_trade_minute_is_not_exposed_as_closed_bar() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    view = PointInTimeView()
    ingest(view, DataKind.AGG_TRADE, (trade(start, 1, "100", "1", True),))

    bars = MinuteBarBuilder().build(view, BTC, start + timedelta(seconds=30), 1)

    assert bars == ()


def test_statistics_keeps_unknown_underlying_count_as_none() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    row = statistics(start, "101").model_copy(
        update={
            "features": {
                **statistics(start, "101").features,
                "trades": {
                    **statistics(start, "101").features["trades"],
                    "underlying_trade_count": None,
                },
            }
        }
    )
    view = PointInTimeView()
    ingest(view, DataKind.MARKET_STATISTICS, (row,))

    bar = MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1)[0]

    assert bar.aggregate_event_count == 2
    assert bar.underlying_trade_count is None


def test_provisional_statistics_is_not_used_as_final_bar() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    row = statistics(start, "101").model_copy(
        update={
            "native_coverage": {
                "trades": {
                    "state": "provisional",
                    "terminal": False,
                    "complete": False,
                    "source": "live_recent",
                    "known_gap_ids": [],
                }
            }
        }
    )
    view = PointInTimeView()
    ingest(view, DataKind.MARKET_STATISTICS, (row,))

    assert MinuteBarBuilder().build(view, BTC, start + timedelta(minutes=1), 1) == ()
```

- [ ] **Step 2: Run tests and confirm RED**

```bash
uv run pytest tests/unit/features/test_minute_bars.py -v
```

Expected: FAIL because `predict_engine.features.minute_bars` does not exist.

- [ ] **Step 3: Implement minute-bar contract and source normalization**

Create `predictEngine/src/predict_engine/features/minute_bars.py`:

```python
from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal, cast

from pydantic import Field

from predict_engine.data.contracts import (
    AggTradeRecord,
    CandleRecord,
    CoverageState,
    DataKind,
    FrozenModel,
    InstrumentKey,
    MarketDecimal,
    MarketStatisticsRecord,
    UtcDateTime,
)
from predict_engine.features.point_in_time import PointInTimeView, StoredRecord
from predict_engine.features.contracts import FeatureSourceQuality


class MinuteBar(FrozenModel):
    start: UtcDateTime
    end: UtcDateTime
    open: MarketDecimal = Field(gt=0)
    high: MarketDecimal = Field(gt=0)
    low: MarketDecimal = Field(gt=0)
    close: MarketDecimal = Field(gt=0)
    vwap: MarketDecimal | None = Field(default=None, gt=0)
    base_volume: MarketDecimal = Field(ge=0)
    quote_volume: MarketDecimal | None = Field(default=None, ge=0)
    taker_buy_base_volume: MarketDecimal | None = Field(default=None, ge=0)
    taker_sell_base_volume: MarketDecimal | None = Field(default=None, ge=0)
    aggregate_event_count: int | None = Field(default=None, ge=0)
    underlying_trade_count: int | None = Field(default=None, ge=0)
    first_sequence: int | None = Field(default=None, ge=0)
    last_sequence: int | None = Field(default=None, ge=0)
    min_quantity: MarketDecimal | None = Field(default=None, ge=0)
    max_quantity: MarketDecimal | None = Field(default=None, ge=0)
    mean_quantity: MarketDecimal | None = Field(default=None, ge=0)
    min_notional: MarketDecimal | None = Field(default=None, ge=0)
    max_notional: MarketDecimal | None = Field(default=None, ge=0)
    mean_notional: MarketDecimal | None = Field(default=None, ge=0)
    coverage_ratio: float = Field(ge=0, le=1)
    source_quality: FeatureSourceQuality = FeatureSourceQuality.OBSERVED
    source: Literal["market_statistics", "agg_trade", "candle"]


def _minute(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(second=0, microsecond=0)


def _coverage(state: CoverageState) -> float:
    return {
        CoverageState.COMPLETE: 1.0,
        CoverageState.VERIFIED: 1.0,
        CoverageState.SPARSE: 0.75,
        CoverageState.PARTIAL: 0.5,
        CoverageState.PROVISIONAL: 0.5,
        CoverageState.MISSING: 0.0,
        CoverageState.UNAVAILABLE: 0.0,
    }[state]


def _source_quality(state: CoverageState) -> FeatureSourceQuality:
    if state is CoverageState.VERIFIED:
        return FeatureSourceQuality.VERIFIED
    if state is CoverageState.PROVISIONAL:
        return FeatureSourceQuality.PROVISIONAL
    if state in {CoverageState.MISSING, CoverageState.UNAVAILABLE}:
        return FeatureSourceQuality.MISSING
    return FeatureSourceQuality.OBSERVED


def _underlying_trade_count(trades: list[AggTradeRecord]) -> int | None:
    ranges = []
    for trade in trades:
        first = trade.first_native_trade_id
        last = trade.last_native_trade_id
        if first is None or last is None or first > last:
            return None
        ranges.append(((trade.event_time, trade.native_aggregate_id), first, last))
    total = 0
    previous_end: int | None = None
    for _, first, last in sorted(ranges):
        if previous_end is not None and first <= previous_end:
            return None
        total += last - first + 1
        previous_end = last
    return total


def _decimal(values: dict[str, object], name: str) -> Decimal | None:
    value = values.get(name)
    return None if value is None else Decimal(str(value))


class MinuteBarBuilder:
    def build(
        self,
        view: PointInTimeView,
        instrument: InstrumentKey,
        as_of: UtcDateTime,
        lookback_minutes: int,
    ) -> tuple[MinuteBar, ...]:
        start = _minute(as_of) - timedelta(minutes=lookback_minutes)
        candidates: dict[datetime, list[MinuteBar]] = defaultdict(list)
        self._add_statistics(candidates, view, instrument, start, as_of)
        self._add_trades(candidates, view, instrument, start, as_of)
        self._add_candles(candidates, view, instrument, start, as_of)
        bar_kinds = frozenset(
            {DataKind.AGG_TRADE, DataKind.CANDLE, DataKind.MARKET_STATISTICS}
        )
        gaps = view.gaps_overlapping(instrument, start, as_of, bar_kinds)
        selected: list[MinuteBar] = []
        priority = {"market_statistics": 3, "agg_trade": 2, "candle": 1}
        quality_rank = {
            FeatureSourceQuality.MISSING: 0,
            FeatureSourceQuality.PROVISIONAL: 1,
            FeatureSourceQuality.DERIVED: 2,
            FeatureSourceQuality.OBSERVED: 3,
            FeatureSourceQuality.VERIFIED: 4,
        }
        for bucket, options in candidates.items():
            bar = max(
                options,
                key=lambda item: (
                    item.coverage_ratio,
                    quality_rank[item.source_quality],
                    priority[item.source],
                ),
            )
            if any(gap.start < bar.end and gap.end > bar.start for gap in gaps):
                bar = bar.model_copy(update={"coverage_ratio": min(bar.coverage_ratio, 0.5)})
            selected.append(bar)
        return tuple(sorted(selected, key=lambda item: item.start))

    def _add_trades(
        self,
        target: dict[datetime, list[MinuteBar]],
        view: PointInTimeView,
        instrument: InstrumentKey,
        start: datetime,
        as_of: datetime,
    ) -> None:
        grouped: dict[datetime, list[StoredRecord]] = defaultdict(list)
        for stored in view.records_as_of(instrument, DataKind.AGG_TRADE, as_of):
            record = cast(AggTradeRecord, stored.record)
            if start <= record.event_time < as_of:
                grouped[_minute(record.event_time)].append(stored)
        for bucket, rows in grouped.items():
            if bucket + timedelta(minutes=1) > as_of:
                continue
            trades = sorted(
                (cast(AggTradeRecord, row.record) for row in rows),
                key=lambda row: (row.event_time, row.native_aggregate_id),
            )
            base = sum((row.quantity for row in trades), Decimal(0))
            quote = sum((row.quote_quantity for row in trades), Decimal(0))
            buy = sum((row.quantity for row in trades if not row.buyer_is_maker), Decimal(0))
            sell = base - buy
            quantities = [row.quantity for row in trades]
            notionals = [row.quote_quantity for row in trades]
            count = len(trades)
            batch_state = min(
                (row.batch_coverage for row in rows),
                key=_coverage,
            )
            target[bucket].append(
                MinuteBar(
                    start=bucket,
                    end=bucket + timedelta(minutes=1),
                    open=trades[0].price,
                    high=max(row.price for row in trades),
                    low=min(row.price for row in trades),
                    close=trades[-1].price,
                    vwap=quote / base,
                    base_volume=base,
                    quote_volume=quote,
                    taker_buy_base_volume=buy,
                    taker_sell_base_volume=sell,
                    aggregate_event_count=count,
                    underlying_trade_count=_underlying_trade_count(trades),
                    first_sequence=trades[0].native_aggregate_id,
                    last_sequence=trades[-1].native_aggregate_id,
                    min_quantity=min(quantities),
                    max_quantity=max(quantities),
                    mean_quantity=base / count,
                    min_notional=min(notionals),
                    max_notional=max(notionals),
                    mean_notional=quote / count,
                    coverage_ratio=min(_coverage(row.batch_coverage) for row in rows),
                    source_quality=_source_quality(batch_state),
                    source="agg_trade",
                )
            )

    def _add_candles(
        self,
        target: dict[datetime, list[MinuteBar]],
        view: PointInTimeView,
        instrument: InstrumentKey,
        start: datetime,
        as_of: datetime,
    ) -> None:
        for stored in view.records_as_of(instrument, DataKind.CANDLE, as_of):
            row = cast(CandleRecord, stored.record)
            if row.interval_seconds != 60 or not start <= row.open_time < as_of:
                continue
            sell = None
            if row.taker_buy_base_volume is not None:
                sell = row.base_volume - row.taker_buy_base_volume
            target[row.open_time].append(
                MinuteBar(
                    start=row.open_time,
                    end=row.close_time,
                    open=row.open,
                    high=row.high,
                    low=row.low,
                    close=row.close,
                    vwap=None,
                    base_volume=row.base_volume,
                    quote_volume=row.quote_volume,
                    taker_buy_base_volume=row.taker_buy_base_volume,
                    taker_sell_base_volume=sell,
                    aggregate_event_count=None,
                    underlying_trade_count=None,
                    first_sequence=None,
                    last_sequence=None,
                    min_quantity=None,
                    max_quantity=None,
                    mean_quantity=None,
                    min_notional=None,
                    max_notional=None,
                    mean_notional=None,
                    coverage_ratio=_coverage(stored.batch_coverage),
                    source_quality=_source_quality(stored.batch_coverage),
                    source="candle",
                )
            )

    def _add_statistics(
        self,
        target: dict[datetime, list[MinuteBar]],
        view: PointInTimeView,
        instrument: InstrumentKey,
        start: datetime,
        as_of: datetime,
    ) -> None:
        for stored in view.records_as_of(instrument, DataKind.MARKET_STATISTICS, as_of):
            row = cast(MarketStatisticsRecord, stored.record)
            if row.duration_code != "PT1M" or not row.is_final or not start <= row.start_time < as_of:
                continue
            values = row.features.get("trades")
            if not isinstance(values, dict):
                continue
            coverage = row.native_coverage.get("trades", {})
            if not isinstance(coverage, dict):
                continue
            state = coverage.get("state")
            terminal = coverage.get("terminal") is True
            complete = coverage.get("complete") is True
            if coverage.get("known_gap_ids"):
                complete = False
            if state == "provisional" or not terminal:
                continue
            quality = (
                FeatureSourceQuality.VERIFIED
                if state == "verified" and complete
                else FeatureSourceQuality.OBSERVED
            )
            target[row.start_time].append(
                MinuteBar(
                    start=row.start_time,
                    end=row.end_time,
                    open=Decimal(str(values["open"])),
                    high=Decimal(str(values["high"])),
                    low=Decimal(str(values["low"])),
                    close=Decimal(str(values["close"])),
                    vwap=Decimal(str(values["vwap"])) if values.get("vwap") is not None else None,
                    base_volume=Decimal(str(values["base_volume"])),
                    quote_volume=(
                        Decimal(str(values["quote_volume"]))
                        if values.get("quote_volume") is not None
                        else None
                    ),
                    taker_buy_base_volume=(
                        Decimal(str(values["taker_buy_base_volume"]))
                        if values.get("taker_buy_base_volume") is not None
                        else None
                    ),
                    taker_sell_base_volume=(
                        Decimal(str(values["taker_sell_base_volume"]))
                        if values.get("taker_sell_base_volume") is not None
                        else None
                    ),
                    aggregate_event_count=(
                        int(values["aggregate_event_count"])
                        if values.get("aggregate_event_count") is not None
                        else None
                    ),
                    underlying_trade_count=(
                        int(values["underlying_trade_count"])
                        if values.get("underlying_trade_count") is not None
                        else None
                    ),
                    first_sequence=(
                        int(values["first_sequence"])
                        if values.get("first_sequence") is not None
                        else None
                    ),
                    last_sequence=(
                        int(values["last_sequence"])
                        if values.get("last_sequence") is not None
                        else None
                    ),
                    min_quantity=_decimal(values, "min_quantity"),
                    max_quantity=_decimal(values, "max_quantity"),
                    mean_quantity=_decimal(values, "mean_quantity"),
                    min_notional=_decimal(values, "min_notional"),
                    max_notional=_decimal(values, "max_notional"),
                    mean_notional=_decimal(values, "mean_notional"),
                    coverage_ratio=1.0 if complete else 0.5,
                    source_quality=quality,
                    source="market_statistics",
                )
            )
```

- [ ] **Step 4: Run tests and static checks**

```bash
uv run pytest tests/unit/features/test_minute_bars.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit Task 3**

```bash
git add predictEngine/src/predict_engine/features/minute_bars.py predictEngine/tests/unit/features/test_minute_bars.py
git commit -m "feat(predict-engine): normalize point-in-time minute bars"
```

### Task 4: Implement core price, risk, liquidity and flow features

**Files:**
- Create: `predictEngine/src/predict_engine/features/core.py`
- Create: `predictEngine/tests/unit/features/test_core.py`

**Interfaces:**
- Consumes: ordered `tuple[MinuteBar, ...]`, `as_of` and `FeatureSetConfig`.
- Produces: `build_core_fragments() -> tuple[FeatureFragment, ...]` for five core families.

- [ ] **Step 1: Write numeric formula tests**

Create `predictEngine/tests/unit/features/test_core.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan, log, log1p

import pytest

from predict_engine.features.contracts import FeatureFamily, FeatureSetConfig
from predict_engine.features.core import build_core_fragments
from predict_engine.features.minute_bars import MinuteBar


def bar(
    start: datetime,
    close: str,
    *,
    high: str = "103",
    low: str = "100",
    quote_volume: str = "306",
    vwap: str = "101.5",
    buy: str | None = "2",
    sell: str | None = "1",
) -> MinuteBar:
    return MinuteBar(
        start=start,
        end=start + timedelta(minutes=1),
        open=Decimal(close),
        high=Decimal(high),
        low=Decimal(low),
        close=Decimal(close),
        vwap=Decimal(vwap),
        base_volume=Decimal("3"),
        quote_volume=Decimal(quote_volume),
        taker_buy_base_volume=None if buy is None else Decimal(buy),
        taker_sell_base_volume=None if sell is None else Decimal(sell),
        coverage_ratio=1.0,
        source="agg_trade",
    )


def by_family(bars: tuple[MinuteBar, ...], as_of: datetime):
    return {
        fragment.family: fragment
        for fragment in build_core_fragments(bars, as_of, FeatureSetConfig())
    }


def test_core_formulas_use_only_closed_minute_bars() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    bars = (
        bar(start, "100"),
        bar(start + timedelta(minutes=1), "101"),
        bar(start + timedelta(minutes=2), "102"),
    )

    fragments = by_family(bars, start + timedelta(minutes=3))

    assert fragments[FeatureFamily.RETURN].values["return_1m"] == pytest.approx(
        log(102 / 101)
    )
    assert fragments[FeatureFamily.RANGE].values["range_1m"] == pytest.approx(
        (103 - 100) / 102
    )
    assert fragments[FeatureFamily.LIQUIDITY].values[
        "log_quote_volume_1m"
    ] == pytest.approx(log1p(306))
    assert fragments[FeatureFamily.LIQUIDITY].values[
        "vwap_distance_1m"
    ] == pytest.approx((102 - 101.5) / 101.5)
    assert fragments[FeatureFamily.FLOW].values["imbalance_1m"] == pytest.approx(
        (2 - 1) / 3
    )


def test_gap_masks_windowed_return_but_observed_zero_flow_stays_zero() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    bars = (
        bar(start, "100"),
        bar(
            start + timedelta(minutes=5),
            "105",
            buy="0",
            sell="0",
        ),
    )

    fragments = by_family(bars, start + timedelta(minutes=6))
    returns = fragments[FeatureFamily.RETURN]
    flow = fragments[FeatureFamily.FLOW]

    assert isnan(returns.values["return_5m"])
    assert returns.missing["return_5m"] is True
    assert returns.coverage["return_5m"] < 1.0
    assert flow.values["imbalance_1m"] == 0.0
    assert flow.missing["imbalance_1m"] is False
```

- [ ] **Step 2: Run tests and confirm RED**

```bash
uv run pytest tests/unit/features/test_core.py -v
```

Expected: FAIL because `predict_engine.features.core` does not exist.

- [ ] **Step 3: Implement exact core formulas**

Create `predictEngine/src/predict_engine/features/core.py` with these public functions:

```python
from datetime import datetime, timedelta
from decimal import Decimal
from math import log, log1p
from statistics import pstdev
from typing import cast

from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureFragment,
    FeatureSetConfig,
    FeatureSourceQuality,
)
from predict_engine.features.minute_bars import MinuteBar


def _fragment(
    family: FeatureFamily,
    items: dict[str, tuple[float | None, float | None, float]],
) -> FeatureFragment:
    return FeatureFragment(
        family=family,
        values={
            name: float("nan") if value is None else value
            for name, (value, _, _) in items.items()
        },
        missing={name: value is None for name, (value, _, _) in items.items()},
        ages_seconds={name: age for name, (_, age, _) in items.items()},
        coverage={name: coverage for name, (_, _, coverage) in items.items()},
        source_quality={
            name: (
                FeatureSourceQuality.MISSING
                if value is None
                else FeatureSourceQuality.OBSERVED
            )
            for name, (value, _, _) in items.items()
        },
    )


def _bar_at_or_before(bars: tuple[MinuteBar, ...], cutoff: datetime) -> MinuteBar | None:
    return next((bar for bar in reversed(bars) if bar.end <= cutoff), None)


def _observed_coverage(bars: tuple[MinuteBar, ...], start: datetime, end: datetime) -> float:
    expected = max(1, int((end - start).total_seconds() // 60))
    observed = sum(bar.coverage_ratio for bar in bars if start <= bar.start and bar.end <= end)
    return min(1.0, observed / expected)


def build_core_fragments(
    bars: tuple[MinuteBar, ...],
    as_of: datetime,
    config: FeatureSetConfig,
) -> tuple[FeatureFragment, ...]:
    return (
        _returns(bars, as_of, config),
        _volatility(bars, as_of, config),
        _range(bars, as_of),
        _liquidity(bars, as_of),
        _flow(bars, as_of, config),
    )


def _returns(
    bars: tuple[MinuteBar, ...],
    as_of: datetime,
    config: FeatureSetConfig,
) -> FeatureFragment:
    latest = _bar_at_or_before(bars, as_of)
    items: dict[str, tuple[float | None, float | None, float]] = {}
    for window in config.return_windows_minutes:
        name = f"return_{window}m"
        start = as_of - timedelta(minutes=window)
        prior = _bar_at_or_before(bars, start)
        coverage = _observed_coverage(bars, start, as_of)
        value = None
        if latest is not None and prior is not None and coverage == 1.0:
            value = log(float(latest.close / prior.close))
        age = None if latest is None else (as_of - latest.end).total_seconds()
        items[name] = value, age, coverage
    return _fragment(FeatureFamily.RETURN, items)


def _volatility(
    bars: tuple[MinuteBar, ...],
    as_of: datetime,
    config: FeatureSetConfig,
) -> FeatureFragment:
    items: dict[str, tuple[float | None, float | None, float]] = {}
    latest = _bar_at_or_before(bars, as_of)
    for window in config.volatility_windows_minutes:
        name = f"vol_{window}m"
        start = as_of - timedelta(minutes=window)
        selected = [bar for bar in bars if start <= bar.start and bar.end <= as_of]
        returns = [
            log(float(current.close / previous.close))
            for previous, current in zip(selected, selected[1:], strict=False)
            if previous.end == current.start
        ]
        coverage = _observed_coverage(bars, start, as_of)
        value = pstdev(returns) if len(returns) >= 2 else None
        age = None if latest is None else (as_of - latest.end).total_seconds()
        items[name] = value, age, coverage
    return _fragment(FeatureFamily.VOLATILITY, items)


def _range(bars: tuple[MinuteBar, ...], as_of: datetime) -> FeatureFragment:
    latest = _bar_at_or_before(bars, as_of)
    if latest is None:
        item = None, None, 0.0
    else:
        item = (
            float((latest.high - latest.low) / latest.close),
            (as_of - latest.end).total_seconds(),
            latest.coverage_ratio,
        )
    return _fragment(FeatureFamily.RANGE, {"range_1m": item})


def _liquidity(bars: tuple[MinuteBar, ...], as_of: datetime) -> FeatureFragment:
    latest = _bar_at_or_before(bars, as_of)
    if latest is None:
        return _fragment(
            FeatureFamily.LIQUIDITY,
            {
                "log_quote_volume_1m": (None, None, 0.0),
                "volume_ratio_5m": (None, None, 0.0),
                "vwap_distance_1m": (None, None, 0.0),
            },
        )
    age = (as_of - latest.end).total_seconds()
    start = as_of - timedelta(minutes=5)
    selected = [bar for bar in bars if start <= bar.start and bar.end <= as_of]
    mean_volume = (
        None
        if not selected
        else sum(float(bar.base_volume) for bar in selected) / len(selected)
    )
    ratio = (
        None
        if mean_volume is None or mean_volume == 0
        else float(latest.base_volume) / mean_volume
    )
    log_quote_volume = (
        None
        if latest.quote_volume is None
        else log1p(float(latest.quote_volume))
    )
    vwap_distance = (
        None
        if latest.vwap is None
        else float((latest.close - latest.vwap) / latest.vwap)
    )
    return _fragment(
        FeatureFamily.LIQUIDITY,
        {
            "log_quote_volume_1m": (
                log_quote_volume,
                age,
                0.0 if latest.quote_volume is None else latest.coverage_ratio,
            ),
            "volume_ratio_5m": (ratio, age, _observed_coverage(bars, start, as_of)),
            "vwap_distance_1m": (
                vwap_distance,
                age,
                0.0 if latest.vwap is None else latest.coverage_ratio,
            ),
        },
    )


def _flow(
    bars: tuple[MinuteBar, ...],
    as_of: datetime,
    config: FeatureSetConfig,
) -> FeatureFragment:
    latest = _bar_at_or_before(bars, as_of)
    age = None if latest is None else (as_of - latest.end).total_seconds()
    items: dict[str, tuple[float | None, float | None, float]] = {}
    for window in config.imbalance_windows_minutes:
        start = as_of - timedelta(minutes=window)
        selected = [
            bar
            for bar in bars
            if start <= bar.start
            and bar.end <= as_of
            and bar.taker_buy_base_volume is not None
            and bar.taker_sell_base_volume is not None
        ]
        buy = sum(
            float(cast(Decimal, bar.taker_buy_base_volume)) for bar in selected
        )
        sell = sum(
            float(cast(Decimal, bar.taker_sell_base_volume)) for bar in selected
        )
        total = buy + sell
        value = None if not selected else (0.0 if total == 0 else (buy - sell) / total)
        expected = max(1, int((as_of - start).total_seconds() // 60))
        coverage = min(
            1.0,
            sum(bar.coverage_ratio for bar in selected) / expected,
        )
        items[f"imbalance_{window}m"] = (
            value,
            age,
            coverage,
        )
    return _fragment(FeatureFamily.FLOW, items)
```

- [ ] **Step 4: Run tests and static checks**

```bash
uv run pytest tests/unit/features/test_core.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit Task 4**

```bash
git add predictEngine/src/predict_engine/features/core.py predictEngine/tests/unit/features/test_core.py
git commit -m "feat(predict-engine): compute core market features"
```

### Task 5: Implement Historian-native trade activity features

**Files:**
- Create: `predictEngine/src/predict_engine/features/trade_activity.py`
- Create: `predictEngine/tests/unit/features/test_trade_activity.py`

**Interfaces:**
- Consumes: canonical `MinuteBar` từ Task 3; không đọc raw Historian JSON lần thứ hai.
- Produces: `build_trade_activity_fragment(bars, as_of) -> FeatureFragment`.

- [ ] **Step 1: Write failing trade-activity tests**

Create `predictEngine/tests/unit/features/test_trade_activity.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan, log1p

import pytest

from predict_engine.features.contracts import FeatureSourceQuality
from predict_engine.features.minute_bars import MinuteBar
from predict_engine.features.trade_activity import build_trade_activity_fragment


def bar(start: datetime, *, underlying: int | None = 6) -> MinuteBar:
    return MinuteBar(
        start=start,
        end=start + timedelta(minutes=1),
        open=Decimal("100"),
        high=Decimal("102"),
        low=Decimal("99"),
        close=Decimal("101"),
        vwap=Decimal("100.5"),
        base_volume=Decimal("4"),
        quote_volume=Decimal("402"),
        taker_buy_base_volume=Decimal("3"),
        taker_sell_base_volume=Decimal("1"),
        aggregate_event_count=4,
        underlying_trade_count=underlying,
        first_sequence=100,
        last_sequence=103,
        min_quantity=Decimal("0.25"),
        max_quantity=Decimal("2.25"),
        mean_quantity=Decimal("1"),
        min_notional=Decimal("25"),
        max_notional=Decimal("225"),
        mean_notional=Decimal("100.5"),
        coverage_ratio=1.0,
        source_quality=FeatureSourceQuality.VERIFIED,
        source="market_statistics",
    )


def test_builds_market_v1_trade_activity_from_historian_statistics() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)

    fragment = build_trade_activity_fragment((bar(start),), start + timedelta(minutes=1))

    assert fragment.values["log_agg_event_count_1m"] == pytest.approx(log1p(4))
    assert fragment.values["log_underlying_trade_count_1m"] == pytest.approx(log1p(6))
    assert fragment.values["underlying_per_agg_event_1m"] == pytest.approx(1.5)
    assert fragment.values["quantity_range_ratio_1m"] == pytest.approx(2.0)
    assert fragment.values["notional_range_ratio_1m"] == pytest.approx(200 / 100.5)
    assert set(fragment.values).isdisjoint({"first_sequence", "last_sequence"})
    assert all(
        quality is FeatureSourceQuality.VERIFIED
        for quality in fragment.source_quality.values()
    )


def test_unknown_underlying_count_is_missing_not_zero() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)

    fragment = build_trade_activity_fragment(
        (bar(start, underlying=None),), start + timedelta(minutes=1)
    )

    for name in ("log_underlying_trade_count_1m", "underlying_per_agg_event_1m"):
        assert isnan(fragment.values[name])
        assert fragment.missing[name] is True
        assert fragment.coverage[name] == 0.0
        assert fragment.source_quality[name] is FeatureSourceQuality.MISSING


def test_candle_fallback_does_not_fabricate_trade_statistics() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    candle = bar(start).model_copy(
        update={
            "aggregate_event_count": None,
            "underlying_trade_count": None,
            "min_quantity": None,
            "max_quantity": None,
            "mean_quantity": None,
            "min_notional": None,
            "max_notional": None,
            "mean_notional": None,
            "source_quality": FeatureSourceQuality.OBSERVED,
            "source": "candle",
        }
    )

    fragment = build_trade_activity_fragment((candle,), start + timedelta(minutes=1))

    assert all(fragment.missing.values())
    assert all(value == 0.0 for value in fragment.coverage.values())
```

- [ ] **Step 2: Run tests and confirm RED**

```bash
uv run pytest tests/unit/features/test_trade_activity.py -v
```

Expected: FAIL because `predict_engine.features.trade_activity` does not exist.

- [ ] **Step 3: Implement exact formulas and missing semantics**

Create `predictEngine/src/predict_engine/features/trade_activity.py`:

```python
from datetime import datetime
from decimal import Decimal
from math import log1p

from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureFragment,
    FeatureSourceQuality,
)
from predict_engine.features.minute_bars import MinuteBar


NAMES = (
    "log_agg_event_count_1m",
    "log_underlying_trade_count_1m",
    "underlying_per_agg_event_1m",
    "log_mean_agg_quantity_1m",
    "log_mean_agg_notional_1m",
    "quantity_range_ratio_1m",
    "notional_range_ratio_1m",
)


def _ratio(low: Decimal | None, high: Decimal | None, mean: Decimal | None) -> float | None:
    if low is None or high is None or mean is None or mean <= 0:
        return None
    return float((high - low) / mean)


def build_trade_activity_fragment(
    bars: tuple[MinuteBar, ...],
    as_of: datetime,
) -> FeatureFragment:
    latest = next((bar for bar in reversed(bars) if bar.end <= as_of), None)
    age = None if latest is None else (as_of - latest.end).total_seconds()
    values: dict[str, float | None] = {name: None for name in NAMES}
    if latest is not None:
        aggregate = latest.aggregate_event_count
        underlying = latest.underlying_trade_count
        values = {
            "log_agg_event_count_1m": (
                None if aggregate is None else log1p(aggregate)
            ),
            "log_underlying_trade_count_1m": (
                None if underlying is None else log1p(underlying)
            ),
            "underlying_per_agg_event_1m": (
                None
                if underlying is None or aggregate is None or aggregate == 0
                else underlying / aggregate
            ),
            "log_mean_agg_quantity_1m": (
                None
                if latest.mean_quantity is None
                else log1p(float(latest.mean_quantity))
            ),
            "log_mean_agg_notional_1m": (
                None
                if latest.mean_notional is None
                else log1p(float(latest.mean_notional))
            ),
            "quantity_range_ratio_1m": _ratio(
                latest.min_quantity, latest.max_quantity, latest.mean_quantity
            ),
            "notional_range_ratio_1m": _ratio(
                latest.min_notional, latest.max_notional, latest.mean_notional
            ),
        }
    return FeatureFragment(
        family=FeatureFamily.TRADE_ACTIVITY,
        values={name: float("nan") if value is None else value for name, value in values.items()},
        missing={name: value is None for name, value in values.items()},
        ages_seconds={name: age for name in values},
        coverage={
            name: 0.0 if value is None or latest is None else latest.coverage_ratio
            for name, value in values.items()
        },
        source_quality={
            name: (
                FeatureSourceQuality.MISSING
                if value is None or latest is None
                else latest.source_quality
            )
            for name, value in values.items()
        },
    )
```

- [ ] **Step 4: Run tests and static checks**

```bash
uv run pytest tests/unit/features/test_minute_bars.py tests/unit/features/test_trade_activity.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit Task 5**

```bash
git add predictEngine/src/predict_engine/features/trade_activity.py predictEngine/tests/unit/features/test_trade_activity.py
git commit -m "feat(predict-engine): add historian trade activity features"
```

### Task 6: Implement funding, open-interest, context and calendar features

**Files:**
- Create: `predictEngine/src/predict_engine/features/context.py`
- Create: `predictEngine/tests/unit/features/test_context.py`

**Interfaces:**
- Consumes: `PointInTimeView`, `MinuteBarBuilder`, target instrument, context symbols, `as_of`, config.
- Produces: `build_context_fragments() -> tuple[FeatureFragment, ...]`.

- [ ] **Step 1: Write failing sparse/context tests**

Create `predictEngine/tests/unit/features/test_context.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan

import pytest

from predict_engine.data import (
    CoverageState,
    DataKind,
    FundingRecord,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
    OpenInterestRecord,
)
from predict_engine.features.context import (
    build_calendar_fragment,
    build_funding_fragment,
    build_market_context_fragment,
    build_open_interest_fragment,
)
from predict_engine.features.minute_bars import MinuteBarBuilder
from predict_engine.features.point_in_time import PointInTimeView


BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def ingest(view, kind, records):
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=kind,
            instrument=BTC,
            records=tuple(records),
            coverage=CoverageState.SPARSE,
        )
    )


def test_latest_funding_and_oi_keep_age_and_relative_change() -> None:
    as_of = datetime(2026, 1, 2, tzinfo=UTC)
    view = PointInTimeView()
    funding_time = as_of - timedelta(hours=8)
    ingest(
        view,
        DataKind.FUNDING,
        (
            FundingRecord(
                funding_time=funding_time,
                funding_rate=Decimal("0.0001"),
                mark_price=None,
                index_price=None,
                funding_interval_minutes=480,
                native_source="funding_rate_rest",
                received_time=funding_time,
            ),
        ),
    )
    ingest(
        view,
        DataKind.OPEN_INTEREST,
        (
            OpenInterestRecord(
                resolution_seconds=300,
                sample_time=as_of - timedelta(minutes=5),
                open_interest=Decimal("100"),
                open_interest_value=None,
                native_source="historical_rest",
                received_time=as_of - timedelta(minutes=5),
            ),
            OpenInterestRecord(
                resolution_seconds=300,
                sample_time=as_of,
                open_interest=Decimal("110"),
                open_interest_value=None,
                native_source="current_poll",
                received_time=as_of,
            ),
        ),
    )

    funding = build_funding_fragment(view, BTC, as_of)
    oi = build_open_interest_fragment(view, BTC, as_of, (5, 15, 60))

    assert funding.values["funding_rate"] == pytest.approx(0.0001)
    assert funding.values["funding_age_seconds"] == pytest.approx(28_800)
    assert oi.values["oi_change_5m"] == pytest.approx(0.10)


def test_missing_sparse_inputs_are_nan_not_zero() -> None:
    as_of = datetime(2026, 1, 2, tzinfo=UTC)
    view = PointInTimeView()

    funding = build_funding_fragment(view, BTC, as_of)
    oi = build_open_interest_fragment(view, BTC, as_of, (5,))

    assert isnan(funding.values["funding_rate"])
    assert funding.missing["funding_rate"] is True
    assert funding.ages_seconds["funding_rate"] is None
    assert funding.coverage["funding_rate"] == 0.0
    assert isnan(oi.values["open_interest"])


def test_missing_eth_context_returns_nan_without_exception() -> None:
    as_of = datetime(2026, 1, 2, tzinfo=UTC)
    fragment = build_market_context_fragment(
        PointInTimeView(),
        MinuteBarBuilder(),
        BTC,
        as_of,
        ("ETHUSDT",),
        (5,),
    )
    assert isnan(fragment.values["ctx_ETHUSDT_return_5m"])
    assert fragment.missing["ctx_ETHUSDT_return_5m"] is True


def test_calendar_features_use_utc_cyclic_encoding() -> None:
    fragment = build_calendar_fragment(datetime(2026, 1, 5, tzinfo=UTC))
    assert fragment.values["tod_sin"] == pytest.approx(0.0)
    assert fragment.values["tod_cos"] == pytest.approx(1.0)
```

- [ ] **Step 2: Run tests and confirm RED**

```bash
uv run pytest tests/unit/features/test_context.py -v
```

Expected: FAIL because `predict_engine.features.context` does not exist.

- [ ] **Step 3: Implement sparse and context feature builders**

Create `predictEngine/src/predict_engine/features/context.py`:

```python
from datetime import datetime, timedelta
from math import cos, log, pi, sin
from typing import cast

from predict_engine.data import (
    CoverageState,
    DataKind,
    FundingRecord,
    InstrumentKey,
    OpenInterestRecord,
)
from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureFragment,
    FeatureSetConfig,
    FeatureSourceQuality,
)
from predict_engine.features.minute_bars import MinuteBarBuilder
from predict_engine.features.point_in_time import PointInTimeView, StoredRecord


def _fragment(
    family: FeatureFamily,
    items: dict[str, tuple[float | None, float | None, float]],
    *,
    observed_quality: FeatureSourceQuality = FeatureSourceQuality.OBSERVED,
) -> FeatureFragment:
    return FeatureFragment(
        family=family,
        values={
            name: float("nan") if value is None else value
            for name, (value, _, _) in items.items()
        },
        missing={name: value is None for name, (value, _, _) in items.items()},
        ages_seconds={name: age for name, (_, age, _) in items.items()},
        coverage={name: coverage for name, (_, _, coverage) in items.items()},
        source_quality={
            name: FeatureSourceQuality.MISSING if value is None else observed_quality
            for name, (value, _, _) in items.items()
        },
    )


def _coverage(stored: StoredRecord) -> float:
    return {
        CoverageState.COMPLETE: 1.0,
        CoverageState.VERIFIED: 1.0,
        CoverageState.SPARSE: 0.75,
        CoverageState.PARTIAL: 0.5,
        CoverageState.PROVISIONAL: 0.5,
        CoverageState.MISSING: 0.0,
        CoverageState.UNAVAILABLE: 0.0,
    }[stored.batch_coverage]


def build_context_fragments(
    view: PointInTimeView,
    minute_builder: MinuteBarBuilder,
    target: InstrumentKey,
    as_of: datetime,
    config: FeatureSetConfig,
) -> tuple[FeatureFragment, ...]:
    return (
        build_funding_fragment(view, target, as_of),
        build_open_interest_fragment(
            view, target, as_of, config.oi_change_windows_minutes
        ),
        build_market_context_fragment(
            view,
            minute_builder,
            target,
            as_of,
            config.context_symbols,
            config.context_return_windows_minutes,
        ),
        build_calendar_fragment(as_of),
    )


def build_funding_fragment(
    view: PointInTimeView,
    target: InstrumentKey,
    as_of: datetime,
) -> FeatureFragment:
    records = view.records_as_of(target, DataKind.FUNDING, as_of)
    if not records:
        return _fragment(
            FeatureFamily.FUNDING,
            {
                "funding_rate": (None, None, 0.0),
                "funding_age_seconds": (None, None, 0.0),
            },
        )
    stored = records[-1]
    row = cast(FundingRecord, stored.record)
    age = (as_of - row.funding_time).total_seconds()
    coverage = _coverage(stored)
    return _fragment(
        FeatureFamily.FUNDING,
        {
            "funding_rate": (float(row.funding_rate), age, coverage),
            "funding_age_seconds": (age, age, coverage),
        },
    )


def build_open_interest_fragment(
    view: PointInTimeView,
    target: InstrumentKey,
    as_of: datetime,
    windows: tuple[int, ...],
) -> FeatureFragment:
    records = view.records_as_of(target, DataKind.OPEN_INTEREST, as_of)
    if not records:
        items = {
            "open_interest": (None, None, 0.0),
            "oi_age_seconds": (None, None, 0.0),
        }
        items.update({f"oi_change_{window}m": (None, None, 0.0) for window in windows})
        return _fragment(FeatureFamily.OPEN_INTEREST, items)
    latest_stored = max(
        records,
        key=lambda stored: (
            cast(OpenInterestRecord, stored.record).sample_time,
            -cast(OpenInterestRecord, stored.record).resolution_seconds,
        ),
    )
    latest = cast(OpenInterestRecord, latest_stored.record)
    age = (as_of - latest.sample_time).total_seconds()
    coverage = _coverage(latest_stored)
    items: dict[str, tuple[float | None, float | None, float]] = {
        "open_interest": (float(latest.open_interest), age, coverage),
        "oi_age_seconds": (age, age, coverage),
    }
    for window in windows:
        cutoff = as_of - timedelta(minutes=window)
        prior_stored = next(
            (
                stored
                for stored in reversed(records)
                if cast(OpenInterestRecord, stored.record).resolution_seconds
                == latest.resolution_seconds
                and cast(OpenInterestRecord, stored.record).sample_time <= cutoff
            ),
            None,
        )
        value = None
        prior_coverage = 0.0
        if prior_stored is not None:
            prior = cast(OpenInterestRecord, prior_stored.record)
            prior_coverage = min(coverage, _coverage(prior_stored))
            if prior.open_interest != 0:
                value = float(latest.open_interest / prior.open_interest - 1)
        items[f"oi_change_{window}m"] = (value, age, prior_coverage)
    return _fragment(FeatureFamily.OPEN_INTEREST, items)


def build_market_context_fragment(
    view: PointInTimeView,
    minute_builder: MinuteBarBuilder,
    target: InstrumentKey,
    as_of: datetime,
    symbols: tuple[str, ...],
    windows: tuple[int, ...],
) -> FeatureFragment:
    items: dict[str, tuple[float | None, float | None, float]] = {}
    for symbol in symbols:
        instrument = target.model_copy(update={"symbol": symbol})
        bars = minute_builder.build(view, instrument, as_of, max(windows) + 1)
        latest = bars[-1] if bars else None
        for window in windows:
            name = f"ctx_{symbol}_return_{window}m"
            cutoff = as_of - timedelta(minutes=window)
            prior = next((bar for bar in reversed(bars) if bar.end <= cutoff), None)
            value = None
            coverage = 0.0
            age = None
            if latest is not None:
                age = (as_of - latest.end).total_seconds()
            if latest is not None and prior is not None:
                value = log(float(latest.close / prior.close))
                observed = [bar for bar in bars if cutoff <= bar.start and bar.end <= as_of]
                coverage = min(1.0, sum(bar.coverage_ratio for bar in observed) / window)
            items[name] = value, age, coverage
    return _fragment(FeatureFamily.MARKET_CONTEXT, items)


def build_calendar_fragment(as_of: datetime) -> FeatureFragment:
    minute_of_day = as_of.hour * 60 + as_of.minute
    tod_angle = 2 * pi * minute_of_day / 1440
    dow_angle = 2 * pi * as_of.weekday() / 7
    return _fragment(
        FeatureFamily.CALENDAR,
        {
            "tod_sin": (sin(tod_angle), 0.0, 1.0),
            "tod_cos": (cos(tod_angle), 0.0, 1.0),
            "dow_sin": (sin(dow_angle), 0.0, 1.0),
            "dow_cos": (cos(dow_angle), 0.0, 1.0),
        },
        observed_quality=FeatureSourceQuality.DERIVED,
    )
```

- [ ] **Step 4: Run tests and static checks**

```bash
uv run pytest tests/unit/features/test_context.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit Task 6**

```bash
git add predictEngine/src/predict_engine/features/context.py predictEngine/tests/unit/features/test_context.py
git commit -m "feat(predict-engine): compute sparse and context features"
```

### Task 7: Assemble feature rows, classify quality tiers và derive gap profiles

**Files:**
- Create: `predictEngine/src/predict_engine/features/quality.py`
- Create: `predictEngine/src/predict_engine/features/pipeline.py`
- Create: `predictEngine/tests/unit/features/test_quality_pipeline.py`

**Interfaces:**
- Consumes: fragments from Tasks 4–6, minute bars from Task 3 and gaps from Task 2.
- Produces: `classify_gap_profile()`, `classify_quality()` and `FeaturePipeline.build(view, instrument, as_of) -> FeatureRow`.

- [ ] **Step 1: Write failing tier tests**

Create `predictEngine/tests/unit/features/test_quality_pipeline.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan, log1p

import pytest

from predict_engine.data import (
    AggTradeRecord,
    CoverageState,
    DataGap,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.features.contracts import (
    FeatureQualityTier,
    FeatureSetConfig,
    GapProfile,
)
from predict_engine.features.pipeline import FeaturePipeline
from predict_engine.features.point_in_time import PointInTimeView
from predict_engine.features.quality import (
    CORE_FAMILIES,
    classify_gap_profile,
    classify_quality,
)


BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def trade_batch(
    start: datetime,
    count: int,
    *,
    coverage: CoverageState = CoverageState.COMPLETE,
    gaps: tuple[DataGap, ...] = (),
) -> MarketDataBatch:
    rows = []
    for index in range(count):
        event_time = start + timedelta(minutes=index, seconds=1)
        price = Decimal(100 + index)
        rows.append(
            AggTradeRecord(
                event_time=event_time,
                native_aggregate_id=index,
                first_native_trade_id=index,
                last_native_trade_id=index,
                price=price,
                quantity=Decimal("1"),
                quote_quantity=price,
                buyer_is_maker=index % 2 == 0,
                native_source="websocket",
                received_time=event_time,
            )
        )
    return MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=tuple(rows),
        coverage=coverage,
        gaps=gaps,
    )


@pytest.mark.parametrize(
    ("anchor_age", "core_coverage", "has_gap", "gap_profile", "expected"),
    [
        (60.0, 1.0, False, GapProfile.NONE, FeatureQualityTier.FULL),
        (60.0, 1.0, True, GapProfile.PARTIAL_CORE_WINDOW, FeatureQualityTier.DEGRADED),
        (60.0, 1.0, False, GapProfile.MISSING_FUNDING, FeatureQualityTier.DEGRADED),
        (180.0, 0.70, False, GapProfile.PARTIAL_CORE_WINDOW, FeatureQualityTier.DEGRADED),
        (180.0, 0.20, False, GapProfile.PARTIAL_CORE_WINDOW, FeatureQualityTier.MINIMAL),
        (301.0, 1.0, False, GapProfile.NONE, FeatureQualityTier.UNAVAILABLE),
        (None, 1.0, False, GapProfile.NONE, FeatureQualityTier.UNAVAILABLE),
    ],
)
def test_quality_policy(anchor_age, core_coverage, has_gap, gap_profile, expected):
    tier, reasons = classify_quality(
        anchor_age_seconds=anchor_age,
        core_family_coverage={family: core_coverage for family in CORE_FAMILIES},
        has_core_gap=has_gap,
        gap_profile=gap_profile,
        config=FeatureSetConfig(),
    )
    assert tier is expected
    assert reasons


def test_old_but_usable_anchor_has_partial_core_gap_profile() -> None:
    profile = classify_gap_profile(
        family_coverage={family: 1.0 for family in CORE_FAMILIES},
        has_core_gap=False,
        anchor_age_seconds=180.0,
        config=FeatureSetConfig(),
    )
    assert profile is GapProfile.PARTIAL_CORE_WINDOW


def test_pipeline_marks_missing_optional_families_as_degraded_gap_profile() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = start + timedelta(minutes=61)
    view = PointInTimeView()
    view.ingest(trade_batch(start, 61))

    row = FeaturePipeline().build(view, BTC, as_of)

    assert row.quality_tier is FeatureQualityTier.DEGRADED
    assert row.gap_profile is GapProfile.MULTI_FAMILY_GAP
    assert row.values["log_agg_event_count_1m"] == pytest.approx(log1p(1))
    assert row.missing["log_agg_event_count_1m"] is False
    assert isnan(row.values["funding_rate"])
    assert row.missing["funding_rate"] is True
    assert isnan(row.values["open_interest"])
    assert row.missing["ctx_ETHUSDT_return_5m"] is True


def test_gap_profile_is_deterministic_for_same_point_in_time_input() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = start + timedelta(minutes=61)
    view = PointInTimeView()
    view.ingest(trade_batch(start, 61))
    view.ingest(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=DataKind.FUNDING,
            instrument=BTC,
            records=(),
            coverage=CoverageState.MISSING,
            gaps=(
                DataGap(
                    start=start,
                    end=as_of,
                    reason="funding_outage",
                ),
            ),
        )
    )

    first = FeaturePipeline().build(view, BTC, as_of)
    second = FeaturePipeline().build(view, BTC, as_of)

    assert first.gap_profile is second.gap_profile
    assert first.quality_tier is FeatureQualityTier.DEGRADED
    assert first.gap_profile is GapProfile.MULTI_FAMILY_GAP


def test_pipeline_returns_minimal_row_when_core_gap_exists_but_anchor_is_fresh() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = start + timedelta(minutes=2)
    gap = DataGap(start=start, end=start + timedelta(minutes=1), reason="known_gap")
    view = PointInTimeView()
    view.ingest(
        trade_batch(
            start,
            2,
            coverage=CoverageState.PARTIAL,
            gaps=(gap,),
        )
    )

    row = FeaturePipeline().build(view, BTC, as_of)

    assert row.quality_tier is FeatureQualityTier.MINIMAL
    assert row.anchor_time == as_of
    assert isnan(row.values["return_60m"])
    assert row.missing["return_60m"] is True
```

- [ ] **Step 2: Run tests and confirm RED**

```bash
uv run pytest tests/unit/features/test_quality_pipeline.py -v
```

Expected: FAIL because quality/pipeline modules do not exist.

- [ ] **Step 3: Implement the quality policy**

Create `predictEngine/src/predict_engine/features/quality.py`:

```python
from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureQualityTier,
    FeatureSetConfig,
    GapProfile,
)


CORE_FAMILIES = (
    FeatureFamily.RETURN,
    FeatureFamily.VOLATILITY,
    FeatureFamily.RANGE,
    FeatureFamily.LIQUIDITY,
    FeatureFamily.FLOW,
)

OPTIONAL_GAP_FAMILIES = {
    FeatureFamily.TRADE_ACTIVITY: GapProfile.MISSING_TRADE_ACTIVITY,
    FeatureFamily.FUNDING: GapProfile.MISSING_FUNDING,
    FeatureFamily.OPEN_INTEREST: GapProfile.MISSING_OPEN_INTEREST,
    FeatureFamily.MARKET_CONTEXT: GapProfile.MISSING_MARKET_CONTEXT,
}


def classify_gap_profile(
    *,
    family_coverage: dict[FeatureFamily, float],
    has_core_gap: bool,
    anchor_age_seconds: float | None,
    config: FeatureSetConfig,
) -> GapProfile:
    core_incomplete = (
        anchor_age_seconds is None
        or anchor_age_seconds > config.full_anchor_age_seconds
        or has_core_gap
        or any(
            family_coverage.get(family, 0.0) < config.full_core_coverage
            for family in CORE_FAMILIES
        )
    )
    optional_gaps = tuple(
        profile
        for family, profile in OPTIONAL_GAP_FAMILIES.items()
        if family_coverage.get(family, 0.0) < 1.0
    )
    if (core_incomplete and optional_gaps) or len(optional_gaps) > 1:
        return GapProfile.MULTI_FAMILY_GAP
    if core_incomplete:
        return GapProfile.PARTIAL_CORE_WINDOW
    if optional_gaps:
        return optional_gaps[0]
    return GapProfile.NONE


def classify_quality(
    *,
    anchor_age_seconds: float | None,
    core_family_coverage: dict[FeatureFamily, float],
    has_core_gap: bool,
    gap_profile: GapProfile,
    config: FeatureSetConfig,
) -> tuple[FeatureQualityTier, tuple[str, ...]]:
    if anchor_age_seconds is None:
        return FeatureQualityTier.UNAVAILABLE, ("price_anchor_missing",)
    if anchor_age_seconds > config.maximum_anchor_age_seconds:
        return FeatureQualityTier.UNAVAILABLE, ("price_anchor_stale",)
    minimum = min(core_family_coverage.get(family, 0.0) for family in CORE_FAMILIES)
    reasons: list[str] = []
    if has_core_gap:
        reasons.append("core_gap_present")
    if minimum < config.full_core_coverage:
        reasons.append("core_coverage_below_full")
    if gap_profile is not GapProfile.NONE:
        reasons.append(f"gap_profile:{gap_profile}")
    if (
        anchor_age_seconds <= config.full_anchor_age_seconds
        and minimum >= config.full_core_coverage
        and not has_core_gap
        and gap_profile is GapProfile.NONE
    ):
        return FeatureQualityTier.FULL, ("full_quality",)
    if minimum >= config.degraded_core_coverage:
        return FeatureQualityTier.DEGRADED, tuple(reasons or ("anchor_older_than_full",))
    return FeatureQualityTier.MINIMAL, tuple(reasons or ("core_coverage_minimal",))
```

- [ ] **Step 4: Implement shared pipeline assembly**

Create `predictEngine/src/predict_engine/features/pipeline.py`:

```python
from datetime import datetime, timedelta

from predict_engine.data import DataKind, InstrumentKey
from predict_engine.features.context import build_context_fragments
from predict_engine.features.contracts import FeatureRow, FeatureSetConfig, FeatureSourceQuality
from predict_engine.features.core import build_core_fragments
from predict_engine.features.minute_bars import MinuteBarBuilder
from predict_engine.features.point_in_time import PointInTimeView
from predict_engine.features.quality import (
    CORE_FAMILIES,
    classify_gap_profile,
    classify_quality,
)
from predict_engine.features.trade_activity import build_trade_activity_fragment


class FeaturePipeline:
    def __init__(self, config: FeatureSetConfig | None = None) -> None:
        self.config = config or FeatureSetConfig()
        self.minute_builder = MinuteBarBuilder()

    def build(
        self,
        view: PointInTimeView,
        instrument: InstrumentKey,
        as_of: datetime,
    ) -> FeatureRow:
        bars = self.minute_builder.build(
            view,
            instrument,
            as_of,
            self.config.maximum_lookback_minutes + 1,
        )
        fragments = (
            *build_core_fragments(bars, as_of, self.config),
            build_trade_activity_fragment(bars, as_of),
        )
        fragments += build_context_fragments(
            view,
            self.minute_builder,
            instrument,
            as_of,
            self.config,
        )
        anchor = bars[-1] if bars else None
        anchor_age = None if anchor is None else (as_of - anchor.end).total_seconds()
        start = as_of - timedelta(minutes=self.config.maximum_lookback_minutes)
        core_data_kinds = frozenset(
            {DataKind.AGG_TRADE, DataKind.CANDLE, DataKind.MARKET_STATISTICS}
        )
        has_gap = bool(
            view.gaps_overlapping(instrument, start, as_of, core_data_kinds)
        )
        family_coverage = {
            fragment.family: min(fragment.coverage.values(), default=0.0)
            for fragment in fragments
        }
        gap_profile = classify_gap_profile(
            family_coverage=family_coverage,
            has_core_gap=has_gap,
            anchor_age_seconds=anchor_age,
            config=self.config,
        )
        tier, reasons = classify_quality(
            anchor_age_seconds=anchor_age,
            core_family_coverage={
                family: family_coverage.get(family, 0.0) for family in CORE_FAMILIES
            },
            has_core_gap=has_gap,
            gap_profile=gap_profile,
            config=self.config,
        )
        values: dict[str, float] = {}
        missing: dict[str, bool] = {}
        ages: dict[str, float | None] = {}
        coverage: dict[str, float] = {}
        source_quality: dict[str, FeatureSourceQuality] = {}
        for fragment in fragments:
            overlap = set(values).intersection(fragment.values)
            if overlap:
                raise ValueError(f"duplicate_feature_names:{sorted(overlap)}")
            values.update(fragment.values)
            missing.update(fragment.missing)
            ages.update(fragment.ages_seconds)
            coverage.update(fragment.coverage)
            source_quality.update(fragment.source_quality)
        return FeatureRow(
            instrument=instrument,
            as_of=as_of,
            feature_set_version=self.config.version,
            values=dict(sorted(values.items())),
            missing=dict(sorted(missing.items())),
            ages_seconds=dict(sorted(ages.items())),
            feature_coverage=dict(sorted(coverage.items())),
            feature_source_quality=dict(sorted(source_quality.items())),
            family_coverage=family_coverage,
            quality_tier=tier,
            gap_profile=gap_profile,
            quality_reasons=reasons,
            anchor_time=None if anchor is None else anchor.end,
        )
```

- [ ] **Step 5: Run all feature tests and static checks**

```bash
uv run pytest tests/unit/features -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 6: Commit Task 7**

```bash
git add predictEngine/src/predict_engine/features/quality.py predictEngine/src/predict_engine/features/pipeline.py predictEngine/tests/unit/features/test_quality_pipeline.py
git commit -m "feat(predict-engine): classify feature quality tiers"
```

### Task 8: Add deterministic missingness scenarios and train/live parity tests

**Files:**
- Create: `predictEngine/src/predict_engine/features/missingness.py`
- Create: `predictEngine/tests/unit/features/test_missingness.py`
- Create: `predictEngine/tests/integration/test_feature_source_parity.py`

**Interfaces:**
- Consumes: Phase 1 batches/adapters and Phase 2 `FeaturePipeline`.
- Produces: `MissingnessScenario`, `apply_missingness()` and source-parity evidence.

- [ ] **Step 1: Write failing missingness tests**

Create `predictEngine/tests/unit/features/test_missingness.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan

from predict_engine.data import (
    AggTradeRecord,
    CoverageState,
    DataKind,
    FundingRecord,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.features.contracts import FeatureQualityTier, GapProfile
from predict_engine.features.missingness import MissingnessScenario, apply_missingness
from predict_engine.features.pipeline import FeaturePipeline
from predict_engine.features.point_in_time import PointInTimeView


BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def trade(event_time: datetime, trade_id: int) -> AggTradeRecord:
    return AggTradeRecord(
        event_time=event_time,
        native_aggregate_id=trade_id,
        first_native_trade_id=trade_id,
        last_native_trade_id=trade_id,
        price=Decimal(100 + trade_id),
        quantity=Decimal("1"),
        quote_quantity=Decimal(100 + trade_id),
        buyer_is_maker=True,
        native_source="websocket",
        received_time=event_time,
    )


def test_scenario_removes_only_selected_records_and_adds_gap() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=tuple(trade(start + timedelta(minutes=i), i) for i in range(3)),
        coverage=CoverageState.COMPLETE,
    )
    scenario = MissingnessScenario(
        scenario_id="one_minute_gap",
        expected_gap_profile=GapProfile.PARTIAL_CORE_WINDOW,
        start=start + timedelta(minutes=1),
        end=start + timedelta(minutes=2),
        data_types=frozenset({DataKind.AGG_TRADE}),
    )

    output = apply_missingness((batch,), scenario)[0]

    assert [row.native_aggregate_id for row in output.records] == [0, 2]
    assert output.coverage is CoverageState.PARTIAL
    assert output.gaps[-1].reason == "simulated:one_minute_gap"


def test_scenario_can_drop_optional_family_without_removing_price_anchor() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    price_batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=(trade(start + timedelta(seconds=1), 1),),
        coverage=CoverageState.COMPLETE,
    )
    funding = FundingRecord(
        funding_time=start,
        funding_rate=Decimal("0.0001"),
        mark_price=None,
        index_price=None,
        funding_interval_minutes=480,
        native_source="funding_rate_rest",
        received_time=start,
    )
    funding_batch = MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.FUNDING,
        instrument=BTC,
        records=(funding,),
        coverage=CoverageState.SPARSE,
    )
    scenario = MissingnessScenario(
        scenario_id="funding_outage",
        expected_gap_profile=GapProfile.MISSING_FUNDING,
        start=start,
        end=start + timedelta(minutes=1),
        data_types=frozenset({DataKind.FUNDING}),
    )
    view = PointInTimeView()
    for batch in apply_missingness((price_batch, funding_batch), scenario):
        view.ingest(batch)

    row = FeaturePipeline().build(view, BTC, start + timedelta(minutes=1))

    assert row.quality_tier is not FeatureQualityTier.UNAVAILABLE
    assert isnan(row.values["funding_rate"])
    assert row.missing["funding_rate"] is True
```

- [ ] **Step 2: Implement deterministic missingness injection**

Create `predictEngine/src/predict_engine/features/missingness.py`:

```python
from collections.abc import Iterable

from pydantic import Field

from predict_engine.data import CoverageState, DataGap, DataKind, MarketDataBatch
from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.features.contracts import GapProfile
from predict_engine.features.point_in_time import record_time


class MissingnessScenario(FrozenModel):
    scenario_id: str = Field(min_length=1)
    expected_gap_profile: GapProfile
    start: UtcDateTime
    end: UtcDateTime
    data_types: frozenset[DataKind]
    symbols: frozenset[str] = frozenset()


def apply_missingness(
    batches: Iterable[MarketDataBatch],
    scenario: MissingnessScenario,
) -> tuple[MarketDataBatch, ...]:
    output: list[MarketDataBatch] = []
    for batch in batches:
        selected_symbol = not scenario.symbols or batch.instrument.symbol in scenario.symbols
        selected_kind = batch.data_type in scenario.data_types
        if not selected_symbol or not selected_kind:
            output.append(batch)
            continue
        kept = tuple(
            record
            for record in batch.records
            if not scenario.start <= record_time(record) < scenario.end
        )
        if len(kept) == len(batch.records):
            output.append(batch)
            continue
        gap = DataGap(
            start=scenario.start,
            end=scenario.end,
            reason=f"simulated:{scenario.scenario_id}",
        )
        output.append(
            batch.model_copy(
                update={
                    "records": kept,
                    "coverage": CoverageState.PARTIAL if kept else CoverageState.MISSING,
                    "gaps": (*batch.gaps, gap),
                }
            )
        )
    return tuple(output)
```

- [ ] **Step 3: Write archive/Historian feature parity integration test**

Create `predictEngine/tests/integration/test_feature_source_parity.py`:

```python
from datetime import UTC, datetime, timedelta
from math import isnan, log1p
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from predict_engine.data import CoverageState, MarketType
from predict_engine.data.sources import ArchiveFileSource, ArchiveSpec, HistorianServiceSource
from predict_engine.features.contracts import FeatureSourceQuality
from predict_engine.features.pipeline import FeaturePipeline
from predict_engine.features.point_in_time import PointInTimeView


def test_equivalent_archive_and_historian_statistics_create_same_feature_vector(
    tmp_path: Path,
) -> None:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    archive_path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    rows: list[str] = []
    service_rows: list[dict[str, object]] = []
    for index in range(61):
        event_time = start + timedelta(minutes=index, seconds=1)
        micros = int(event_time.timestamp() * 1_000_000)
        price = str(100 + index)
        maker = index % 2 == 0
        rows.append(f"{index},{price},1,{index},{index},{micros},{str(maker).lower()},true")
        buy = "0" if maker else "1"
        sell = "1" if maker else "0"
        service_rows.append(
            {
                "duration_code": "PT1M",
                "start_time": event_time.replace(second=0).isoformat(),
                "end_time": (event_time.replace(second=0) + timedelta(minutes=1)).isoformat(),
                "feature_schema_version": 1,
                "source_cutoff": event_time.isoformat(),
                "computed_at": (event_time + timedelta(seconds=1)).isoformat(),
                "is_final": True,
                "features": {
                    "trades": {
                        "open": price,
                        "high": price,
                        "low": price,
                        "close": price,
                        "vwap": price,
                        "base_volume": "1",
                        "quote_volume": price,
                        "taker_buy_base_volume": buy,
                        "taker_sell_base_volume": sell,
                        "aggregate_event_count": 1,
                        "underlying_trade_count": 1,
                        "first_sequence": index,
                        "last_sequence": index,
                        "min_quantity": "1",
                        "max_quantity": "1",
                        "mean_quantity": "1",
                        "min_notional": price,
                        "max_notional": price,
                        "mean_notional": price,
                    }
                },
                "coverage": {
                    "trades": {
                        "state": "verified",
                        "terminal": True,
                        "complete": True,
                        "source": "binance_archive",
                        "known_gap_ids": [],
                    }
                },
            }
        )
    with ZipFile(archive_path, "w", ZIP_DEFLATED) as archive:
        archive.writestr(
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "\n".join(rows) + "\n",
        )

    archive_batches = ArchiveFileSource().iter_batches(
        ArchiveSpec(
            path=archive_path,
            exchange="binance",
            market_type=MarketType.SPOT,
            symbol="BTCUSDT",
            period_start=start,
            period_end=start + timedelta(days=1),
            coverage=CoverageState.COMPLETE,
        )
    )
    historian_batches = HistorianServiceSource().iter_batches(
        {
            "data_type": "market_statistics",
            "instrument": {
                "exchange": "binance",
                "market_type": "spot",
                "symbol": "BTCUSDT",
            },
            "rows": service_rows,
            "coverage": "complete",
            "gaps": [],
            "source_cutoff": (start + timedelta(minutes=60, seconds=1)).isoformat(),
            "next_cursor": None,
        }
    )
    archive_view = PointInTimeView()
    historian_view = PointInTimeView()
    for batch in archive_batches:
        archive_view.ingest(batch)
        instrument = batch.instrument
    for batch in historian_batches:
        historian_view.ingest(batch)

    as_of = start + timedelta(minutes=61)
    archive_row = FeaturePipeline().build(archive_view, instrument, as_of)
    historian_row = FeaturePipeline().build(historian_view, instrument, as_of)

    assert archive_row.columns == historian_row.columns
    assert archive_row.missing == historian_row.missing
    assert archive_row.feature_coverage == historian_row.feature_coverage
    assert archive_row.values["log_agg_event_count_1m"] == pytest.approx(log1p(1))
    assert (
        archive_row.feature_source_quality["log_agg_event_count_1m"]
        is FeatureSourceQuality.OBSERVED
    )
    assert (
        historian_row.feature_source_quality["log_agg_event_count_1m"]
        is FeatureSourceQuality.VERIFIED
    )
    for name in archive_row.columns:
        left = archive_row.values[name]
        right = historian_row.values[name]
        if isnan(left):
            assert isnan(right)
        else:
            assert left == pytest.approx(right)
```

- [ ] **Step 4: Run missingness and parity tests**

```bash
uv run pytest tests/unit/features/test_missingness.py tests/integration/test_feature_source_parity.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit Task 8**

```bash
git add predictEngine/src/predict_engine/features/missingness.py predictEngine/tests/unit/features/test_missingness.py predictEngine/tests/integration/test_feature_source_parity.py
git commit -m "test(predict-engine): verify missingness and feature parity"
```

### Task 9: Publish Phase 2 API and operational documentation

**Files:**
- Create: `predictEngine/src/predict_engine/features/__init__.py`
- Modify: `predictEngine/README.md`
- Create: `predictEngine/tests/unit/features/test_public_api.py`

**Interfaces:**
- Consumes: all Phase 2 contracts and pipeline.
- Produces: stable imports for Phase 3 dataset/label code and documented quality semantics.

- [ ] **Step 1: Write failing public API test**

Create `predictEngine/tests/unit/features/test_public_api.py`:

```python
from predict_engine.features import (
    FeaturePipeline,
    FeatureQualityTier,
    FeatureRow,
    FeatureSetConfig,
    FeatureSourceQuality,
    GapProfile,
    MissingnessScenario,
    PointInTimeView,
)


def test_phase_two_public_api_is_importable() -> None:
    assert FeaturePipeline.__name__ == "FeaturePipeline"
    assert FeatureQualityTier.FULL.value == "full"
    assert FeatureRow.__name__ == "FeatureRow"
    assert FeatureSetConfig().version == "market_v1"
    assert FeatureSourceQuality.VERIFIED.value == "verified"
    assert GapProfile.NONE.value == "none"
    assert MissingnessScenario.__name__ == "MissingnessScenario"
    assert PointInTimeView.__name__ == "PointInTimeView"
```

- [ ] **Step 2: Run test and confirm RED**

```bash
uv run pytest tests/unit/features/test_public_api.py -v
```

Expected: FAIL because `predict_engine.features` does not export the API.

- [ ] **Step 3: Add explicit feature exports**

Create `predictEngine/src/predict_engine/features/__init__.py`:

```python
from predict_engine.features.contracts import (
    FeatureQualityTier,
    FeatureRow,
    FeatureSetConfig,
    FeatureSourceQuality,
    GapProfile,
)
from predict_engine.features.missingness import MissingnessScenario, apply_missingness
from predict_engine.features.pipeline import FeaturePipeline
from predict_engine.features.point_in_time import PointInTimeView

__all__ = [
    "FeaturePipeline",
    "FeatureQualityTier",
    "FeatureRow",
    "FeatureSetConfig",
    "FeatureSourceQuality",
    "GapProfile",
    "MissingnessScenario",
    "PointInTimeView",
    "apply_missingness",
]
```

- [ ] **Step 4: Document formulas and quality behavior**

Append to `predictEngine/README.md`:

````markdown
## Point-in-time features

`FeaturePipeline` dùng chung cho training và live. Caller ingest các `MarketDataBatch` vào
`PointInTimeView`, sau đó yêu cầu feature row tại một UTC `as_of`.

```python
from predict_engine.features import FeaturePipeline, PointInTimeView

view = PointInTimeView()
for batch in batches:
    view.ingest(batch)

row = FeaturePipeline().build(view, instrument, as_of)
```

Mỗi feature có value, missing mask, age, coverage và source quality. Missing value là `NaN`,
không phải zero. `market_v1` đọc trực tiếp trade statistics chuẩn hóa từ Historian khi có final
`PT1M market_statistics`; raw archive aggTrade được reduce theo cùng semantics.
Quality tier gồm `FULL`, `DEGRADED`, `MINIMAL`, `UNAVAILABLE`; `FULL` chỉ đi với
`gap_profile=none`. Thiếu trade activity, funding, OI hoặc context cap row ở `DEGRADED` nhưng
không chặn việc tạo feature row; thiếu/stale price anchor mới tạo `UNAVAILABLE`. `gap_profile`
được derive deterministic từ coverage/gap metadata để diagnostics. Phase 4–7 chiếu per-feature
values/masks/ages/coverage lên `ModelInputContract`; global profile không tự chọn fallback.
````

- [ ] **Step 5: Run complete Phase 2 verification**

```bash
uv run pytest -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`; no Phase 1 or Phase 2 test is skipped.

- [ ] **Step 6: Commit Task 9**

```bash
git add predictEngine/src/predict_engine/features/__init__.py predictEngine/README.md predictEngine/tests/unit/features/test_public_api.py
git commit -m "docs(predict-engine): publish phase two feature API"
```

## Phase 2 Acceptance Checklist

- [ ] Feature queries enforce point-in-time availability for all five Phase 1 record kinds.
- [ ] Closed candles and final statistics cannot leak future data across `as_of`.
- [ ] Archive trades, Historian trades and Historian statistics normalize into minute bars.
- [ ] Historian `features.trades` schema v1 được bảo toàn đầy đủ; provisional/non-terminal statistics không đi vào final feature row.
- [ ] `market_v1` formulas and feature names are locked by numeric tests.
- [ ] Trade activity từ raw archive và final Historian statistics có cùng values/masks/coverage; sequence fields không nằm trong model vector.
- [ ] Missing values are `NaN` with explicit mask, age, coverage and source quality; no blanket zero-fill.
- [ ] Funding/OI follow last-known-as-of semantics with age.
- [ ] Context instruments align at the same `as_of` without blocking the target instrument.
- [ ] Core gaps reduce quality but retain `DEGRADED`/`MINIMAL` rows when anchor is valid.
- [ ] Optional model-feature gaps cap quality ở `DEGRADED`; `FULL` luôn có `gap_profile=none`.
- [ ] Gap profile deterministic bao phủ single-family, partial-core và multi-family gaps.
- [ ] Missingness scenarios có stable `scenario_id`, expected profile và được recorded as gaps.
- [ ] Missingness scenarios chỉ ẩn/làm suy giảm input observation thật; không tạo synthetic price,
  return, volume, funding, OI hoặc outcome và không mô phỏng vận hành Historian/exchange.
- [ ] Equivalent archive and Historian inputs produce matching feature vectors.
- [ ] Instrument metadata thay đổi chậm không được dùng trong `market_v1` nếu chưa có snapshot `observed_at <= as_of`; scope này nằm ở `BL-009`.
- [ ] Full suite, Ruff and mypy strict pass from `predictEngine/`.
