# Kế hoạch triển khai Phase 3 — Multi-Horizon Labels và Dataset

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Sinh direction, forward-return và realized-risk target cho danh sách horizon cấu hình, tạo original/natural-gap/simulated-gap feature variants dùng chung strict label, rồi đóng gói thành dataset Parquet có version, checksum và temporal leakage boundary rõ ràng.

**Architecture:** Phase 3 nhận `FeatureRow` point-in-time từ Phase 2 và một chuỗi `MinuteBar` đã hoàn tất để quan sát outcome; label code không tự gọi Historian, archive, database hoặc network. Mỗi `instrument × decision_time × horizon` có một `base_example_id` và đúng một strict target bundle; original, natural-gap và deterministic simulated-gap feature variants chỉ thay đổi dữ liệu tại/trước decision time rồi dùng lại target đó. Dataset writer xuất artifact bất biến cùng variant/scenario lineage; split helper giữ toàn bộ variants của một base example trong cùng fold và áp dụng purge/gap/embargo theo lookahead lớn nhất.

**Tech Stack:** Python 3.13, Pydantic 2, PyArrow/Parquet, standard-library `datetime`/`decimal`/`hashlib`/`json`/`math`, pytest, Ruff, mypy strict.

**Spec:** `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md` — mục “Phase 3 — Label, cost model và dataset multi-horizon” và `predictEngine/docs/specs/2026-09-21-gap-fallback-model-routing-design.md`. Dependencies: `predictEngine/docs/plans/2026-09-20-phase-01-data-inputs-implementation.md`, `predictEngine/docs/plans/2026-09-20-phase-02-point-in-time-features-implementation.md`. Quy tắc target tham chiếu `prediction_system_design_vi.md` — mục 4 và 6; cost assumption tham chiếu `predictEngine/backlog/README.md` — `BL-001`.

## Global Constraints

- Phase 1 và Phase 2 phải được triển khai, test pass trước Phase 3.
- Horizon là tuple cấu hình, mặc định benchmark `(5, 15, 60)` phút; không hard-code logic cho riêng ba mốc này.
- Dataset ở dạng long-format: một row cho mỗi `instrument × decision_time × horizon × feature_variant`; Phase 4–5 chọn primary/fallback rows rồi train model riêng theo `task × horizon`.
- `decision_time` chính là `FeatureRow.as_of`; feature tuyệt đối không được recompute bằng dữ liệu outcome.
- Execution proxy mặc định `next_minute_vwap_v1`: entry lấy VWAP của bar `[as_of, as_of+1m)`, exit lấy VWAP của bar `[as_of+h, as_of+h+1m)`.
- Không fallback âm thầm từ VWAP sang close. Muốn dùng close phải chọn explicit proxy `next_minute_close_v1`, tạo label-set version và artifact mới.
- Forward return là `exit_price / entry_price - 1`; realized risk là `sqrt(sum(log(p_i/p_{i-1})^2))`, không annualize.
- Direction có đúng ba class `UP`, `FLAT`, `DOWN`; threshold mặc định bằng `10 bps` round-trip research cost cộng `5 bps` safety margin.
- Cost trên chỉ là research assumption `research_cost_v1`, không phải fee/slippage production. Thay cost hoặc margin phải đổi version và dataset ID.
- Outcome window phải đủ `h+1` minute bars liên tục, mỗi bar đạt coverage yêu cầu và có execution price. Thiếu ground truth thì bỏ example kèm reason; không tạo label giả.
- Quy tắc bỏ training example thiếu outcome không thay đổi policy live: live prediction vẫn có thể
  chạy khi primary hoặc fallback `ModelInputContract` tương ứng pass; global
  `DEGRADED`/`MINIMAL` chỉ là diagnostics.
- Gap simulation chỉ được sửa/drop feature input có availability `<= decision_time`; không được sửa outcome bars, execution proxy hoặc target. Mỗi simulated variant phải có stable `missingness_scenario_id`.
- Simulated row phải được dựng bằng `apply_missingness()` trên input batches rồi chạy lại chính
  `FeaturePipeline`; không patch trực tiếp vài feature values sau khi pipeline chạy vì sẽ làm lệch
  masks, ages, coverage, source quality và gap profile.
- Phase 3 giữ original/natural/simulated lineage và global feature health nhưng không quyết định
  model role cuối cùng. Phase 4–5 materialize primary/fallback populations theo input contract của
  từng candidate; `UNAVAILABLE` do mất price/time anchor không train model.
- Tất cả variants của cùng `base_example_id` phải vào cùng fold. Split theo variant hoặc để cùng base xuất hiện ở train và validation là leakage.
- Effective lookahead bằng `max(horizons) + 1 minute execution window`; purge/gap/embargo mặc định đều derive từ giá trị này.
- Không random split, không model training, HPO, calibration, backtest, signal, position hoặc order logic trong Phase 3.
- Engine vẫn input-driven; Phase 3 không thêm HTTP/MCP client, scheduler, polling hoặc direct Historian DB query.
- Dataset artifacts thuộc `predictEngine`; không ghi prediction hoặc label vào Historian.
- Artifact đã publish là immutable; config/version khác tạo directory ID khác, không overwrite artifact cũ.

## Label set `label_v1`

| Target | Tên cột | Định nghĩa |
|---|---|---|
| Direction | `target_direction` | `UP` nếu forward return `> cost+margin`, `DOWN` nếu `< -(cost+margin)`, còn lại `FLAT` |
| Forward return | `target_forward_return` | `exit_price / entry_price - 1` |
| Realized risk | `target_realized_risk` | căn bậc hai tổng squared adjacent log returns trong outcome window |

Boundary bằng đúng threshold thuộc `FLAT`. Cả ba target dùng cùng entry/exit proxy để task/horizon so sánh được.

## Dataset information bàn giao cho Phase 4–5

| Information | Phase 3 persist | Phase 4–5 sử dụng |
|---|---|---|
| Observation lineage | original/natural/simulated, scenario ID | Tách evidence quan sát và augmentation |
| Feature health | values, masks, ages, coverage, source quality, global tier/profile | Derive model-relative eligibility từ candidate contract |
| Strict outcome | target bundle theo horizon hoặc stable omission reason | Dùng chung cho mọi eligible variant của base example |
| Loại bỏ | `UNAVAILABLE` do mất anchor hoặc base example thiếu strict outcome | Không train model, giữ omission reason |

Phase 3 chỉ đóng gói lineage và per-feature health để các phase sau tạo view theo contract; nó
không tự cân sample weight, chọn predictor hay train model. Phase 4 phải kiểm soát việc một base
example có nhiều simulated variants làm lệch trọng số. Một natural/global gap ở feature model
không dùng vẫn có thể eligible cho primary của model đó.

## File Structure

```text
predictEngine/
├── pyproject.toml
├── src/predict_engine/
│   ├── labels/
│   │   ├── __init__.py
│   │   ├── contracts.py       # Horizon, proxy, cost và target contracts
│   │   ├── outcomes.py        # Strict future outcome window lookup
│   │   └── targets.py         # Direction/return/risk formulas
│   └── datasets/
│       ├── __init__.py
│       ├── contracts.py       # Base example, feature variant, omission và build-result contracts
│       ├── builder.py         # FeatureVariant × horizon assembly, strict-label reuse
│       ├── splits.py          # Purge/gap/embargo boundary enforcement
│       └── artifacts.py       # Parquet + manifest + checksum publication
└── tests/
    ├── __init__.py
    ├── support/
    │   ├── __init__.py
    │   └── phase3.py
    ├── unit/labels/
    │   ├── test_contracts.py
    │   ├── test_outcomes.py
    │   └── test_targets.py
    ├── unit/datasets/
    │   ├── test_builder.py
    │   ├── test_splits.py
    │   └── test_artifacts.py
    └── integration/
        └── test_phase_three_dataset.py
```

## Review Focus

1. Tail rows không đủ future bars phải bị omit với stable reason, không reuse last price; test trong Task 2 và Task 4.
2. Future price thay đổi được phép đổi label nhưng không được đổi feature vector tại cùng `as_of`; test integration trong Task 7.
3. Threshold boundary `±15 bps` phải là `FLAT`, tránh class dao động do toán tử so sánh; test trong Task 3.
4. Horizon lớn nhất hoặc execution proxy thay đổi phải đổi leakage boundary và dataset ID; test trong Task 5–6.
5. `NaN` feature phải được ghi thành Parquet null cùng missing mask, không biến thành zero; test trong Task 6.
6. Gap simulation không được chạm outcome; mọi variants cùng base phải có target bằng nhau, cùng fold và giữ source-quality/scenario lineage; test trong Task 4–6.

---

### Task 1: Định nghĩa label, horizon, execution-proxy và cost contracts

**Files:**
- Modify: `predictEngine/pyproject.toml`
- Create: `predictEngine/src/predict_engine/labels/contracts.py`
- Create: `predictEngine/tests/unit/labels/test_contracts.py`

**Interfaces:**
- Consumes: `FrozenModel`, `MarketDecimal`, `UtcDateTime` từ Phase 1.
- Produces: `DirectionLabel`, `ExecutionProxy`, `LabelConfig`, `CostModelConfig`, `OutcomeWindow`, `TargetBundle`.

- [ ] **Step 1: Viết failing contract tests**

Create `predictEngine/tests/unit/labels/test_contracts.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError

from predict_engine.labels.contracts import (
    CostModelConfig,
    DirectionLabel,
    ExecutionProxy,
    LabelConfig,
    OutcomeWindow,
)


def test_default_label_and_cost_versions_are_explicit() -> None:
    labels = LabelConfig()
    costs = CostModelConfig()

    assert labels.version == "label_v1"
    assert labels.decision_policy_version == "feature_as_of_v1"
    assert labels.horizons_minutes == (5, 15, 60)
    assert labels.execution_proxy is ExecutionProxy.NEXT_MINUTE_VWAP_V1
    assert labels.effective_lookahead_minutes == 61
    assert costs.version == "research_cost_v1"
    assert costs.direction_threshold_return == Decimal("0.0015")


@pytest.mark.parametrize("horizons", [(), (0, 5), (5, 5), (15, 5)])
def test_horizons_must_be_nonempty_positive_unique_and_sorted(horizons) -> None:
    with pytest.raises(ValidationError):
        LabelConfig(horizons_minutes=horizons)


def test_outcome_window_requires_h_plus_one_prices() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(ValidationError):
        OutcomeWindow(
            decision_time=start,
            horizon_minutes=2,
            label_end_time=start + timedelta(minutes=3),
            prices=(Decimal("100"), Decimal("101")),
            entry_price=Decimal("100"),
            exit_price=Decimal("101"),
            proxy=ExecutionProxy.NEXT_MINUTE_VWAP_V1,
        )


def test_direction_enum_has_exactly_three_classes() -> None:
    assert tuple(DirectionLabel) == (
        DirectionLabel.UP,
        DirectionLabel.FLAT,
        DirectionLabel.DOWN,
    )
```

- [ ] **Step 2: Chạy test để xác nhận RED**

Run from `predictEngine/`:

```bash
uv run pytest tests/unit/labels/test_contracts.py -v
```

Expected: FAIL vì `predict_engine.labels.contracts` chưa tồn tại.

- [ ] **Step 3: Thêm PyArrow dependency và lockfile**

Modify dependency list in `predictEngine/pyproject.toml`:

```toml
dependencies = [
    "pyarrow>=21,<22",
    "pydantic>=2.11,<3",
]
```

Run:

```bash
uv lock
```

Expected: `uv.lock` được cập nhật và dependency resolution thành công.

- [ ] **Step 4: Implement label contracts**

Create `predictEngine/src/predict_engine/labels/contracts.py`:

```python
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from enum import StrEnum

from pydantic import Field, model_validator

from predict_engine.data.contracts import (
    FrozenModel,
    MarketDecimal,
    UtcDateTime,
)


class DirectionLabel(StrEnum):
    UP = "up"
    FLAT = "flat"
    DOWN = "down"


class ExecutionProxy(StrEnum):
    NEXT_MINUTE_VWAP_V1 = "next_minute_vwap_v1"
    NEXT_MINUTE_CLOSE_V1 = "next_minute_close_v1"


class LabelConfig(FrozenModel):
    version: str = Field(default="label_v1", min_length=1)
    decision_policy_version: str = Field(default="feature_as_of_v1", min_length=1)
    horizons_minutes: tuple[int, ...] = (5, 15, 60)
    execution_proxy: ExecutionProxy = ExecutionProxy.NEXT_MINUTE_VWAP_V1
    execution_window_minutes: int = Field(default=1, ge=1, le=1)
    minimum_outcome_coverage: float = Field(default=1.0, ge=0, le=1)

    @model_validator(mode="after")
    def validate_horizons(self) -> "LabelConfig":
        values = self.horizons_minutes
        if not values or any(value <= 0 for value in values):
            raise ValueError("horizons_must_be_positive")
        if tuple(sorted(set(values))) != values:
            raise ValueError("horizons_must_be_unique_and_sorted")
        return self

    @property
    def effective_lookahead_minutes(self) -> int:
        return max(self.horizons_minutes) + self.execution_window_minutes


class CostModelConfig(FrozenModel):
    version: str = Field(default="research_cost_v1", min_length=1)
    round_trip_cost_bps: MarketDecimal = Field(default=Decimal("10"), ge=0)
    safety_margin_bps: MarketDecimal = Field(default=Decimal("5"), ge=0)

    @property
    def direction_threshold_return(self) -> Decimal:
        return (self.round_trip_cost_bps + self.safety_margin_bps) / Decimal(10_000)


class OutcomeWindow(FrozenModel):
    decision_time: UtcDateTime
    horizon_minutes: int = Field(gt=0)
    label_end_time: UtcDateTime
    prices: tuple[MarketDecimal, ...]
    entry_price: MarketDecimal = Field(gt=0)
    exit_price: MarketDecimal = Field(gt=0)
    proxy: ExecutionProxy

    @model_validator(mode="after")
    def validate_price_count(self) -> "OutcomeWindow":
        if len(self.prices) != self.horizon_minutes + 1:
            raise ValueError("outcome_window_price_count_invalid")
        if any(price <= 0 for price in self.prices):
            raise ValueError("outcome_window_prices_must_be_positive")
        if self.prices[0] != self.entry_price or self.prices[-1] != self.exit_price:
            raise ValueError("outcome_window_boundary_price_mismatch")
        expected_end = self.decision_time + timedelta(
            minutes=self.horizon_minutes + 1
        )
        if self.label_end_time != expected_end:
            raise ValueError("outcome_window_end_time_invalid")
        return self


class TargetBundle(FrozenModel):
    horizon_minutes: int = Field(gt=0)
    direction: DirectionLabel
    forward_return: float
    realized_risk: float = Field(ge=0)
    direction_threshold_return: float = Field(ge=0)
    entry_price: MarketDecimal = Field(gt=0)
    exit_price: MarketDecimal = Field(gt=0)
    label_end_time: UtcDateTime
    proxy: ExecutionProxy
```

- [ ] **Step 5: Chạy tests và static checks**

```bash
uv run pytest tests/unit/labels/test_contracts.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: tất cả command exit `0`.

- [ ] **Step 6: Commit Task 1**

```bash
git add predictEngine/pyproject.toml predictEngine/uv.lock predictEngine/src/predict_engine/labels/contracts.py predictEngine/tests/unit/labels/test_contracts.py
git commit -m "feat(predict-engine): define multi-horizon label contracts"
```

### Task 2: Xây strict future-outcome lookup

**Files:**
- Create: `predictEngine/src/predict_engine/labels/outcomes.py`
- Create: `predictEngine/tests/unit/labels/test_outcomes.py`

**Interfaces:**
- Consumes: `InstrumentKey`, Phase 2 `MinuteBar`, `LabelConfig`.
- Produces: `OutcomeUnavailable`, `OutcomeSeries.window(decision_time, horizon_minutes, config) -> OutcomeWindow`.

- [ ] **Step 1: Viết failing outcome-window tests**

Create `predictEngine/tests/unit/labels/test_outcomes.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from predict_engine.data import InstrumentKey, MarketType
from predict_engine.features.minute_bars import MinuteBar
from predict_engine.labels.contracts import ExecutionProxy, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries, OutcomeUnavailable


BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def bar(start: datetime, price: int, coverage: float = 1.0) -> MinuteBar:
    value = Decimal(price)
    return MinuteBar(
        start=start,
        end=start + timedelta(minutes=1),
        open=value,
        high=value,
        low=value,
        close=value,
        vwap=value,
        base_volume=Decimal("1"),
        quote_volume=value,
        taker_buy_base_volume=Decimal("0.5"),
        taker_sell_base_volume=Decimal("0.5"),
        coverage_ratio=coverage,
        source="agg_trade",
    )


def test_window_uses_bars_starting_at_decision_and_horizon() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    series = OutcomeSeries(
        BTC,
        tuple(bar(decision + timedelta(minutes=i), 100 + i) for i in range(3)),
    )

    window = series.window(decision, 2, LabelConfig(horizons_minutes=(2,)))

    assert window.prices == (Decimal("100"), Decimal("101"), Decimal("102"))
    assert window.entry_price == Decimal("100")
    assert window.exit_price == Decimal("102")
    assert window.label_end_time == decision + timedelta(minutes=3)


@pytest.mark.parametrize(
    ("rows", "expected_code"),
    [
        ((0, 2), "outcome_bar_missing"),
        ((0, 1), "outcome_tail_incomplete"),
    ],
)
def test_missing_middle_or_tail_bar_is_rejected(rows, expected_code) -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    series = OutcomeSeries(
        BTC,
        tuple(bar(decision + timedelta(minutes=i), 100 + i) for i in rows),
    )

    with pytest.raises(OutcomeUnavailable, match=expected_code):
        series.window(decision, 2, LabelConfig(horizons_minutes=(2,)))


def test_partial_coverage_and_missing_vwap_are_not_silently_filled() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    partial = bar(decision + timedelta(minutes=1), 101, coverage=0.5)
    no_vwap = bar(decision + timedelta(minutes=1), 101).model_copy(update={"vwap": None})

    cases = (
        (partial, "outcome_coverage_insufficient"),
        (no_vwap, "execution_price_missing"),
    )
    for middle, code in cases:
        series = OutcomeSeries(
            BTC,
            (bar(decision, 100), middle, bar(decision + timedelta(minutes=2), 102)),
        )
        with pytest.raises(OutcomeUnavailable, match=code):
            series.window(decision, 2, LabelConfig(horizons_minutes=(2,)))


def test_close_proxy_is_explicit_not_vwap_fallback() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    rows = tuple(
        bar(decision + timedelta(minutes=i), 100 + i).model_copy(update={"vwap": None})
        for i in range(3)
    )
    config = LabelConfig(
        horizons_minutes=(2,),
        execution_proxy=ExecutionProxy.NEXT_MINUTE_CLOSE_V1,
    )

    assert OutcomeSeries(BTC, rows).window(decision, 2, config).exit_price == Decimal("102")
```

- [ ] **Step 2: Chạy test để xác nhận RED**

```bash
uv run pytest tests/unit/labels/test_outcomes.py -v
```

Expected: FAIL vì `predict_engine.labels.outcomes` chưa tồn tại.

- [ ] **Step 3: Implement strict outcome lookup**

Create `predictEngine/src/predict_engine/labels/outcomes.py`:

```python
from datetime import datetime, timedelta
from decimal import Decimal

from predict_engine.data import InstrumentKey
from predict_engine.features.minute_bars import MinuteBar
from predict_engine.labels.contracts import (
    ExecutionProxy,
    LabelConfig,
    OutcomeWindow,
)


class OutcomeUnavailable(ValueError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class OutcomeSeries:
    def __init__(self, instrument: InstrumentKey, bars: tuple[MinuteBar, ...]) -> None:
        self.instrument = instrument
        starts = [bar.start for bar in bars]
        if starts != sorted(starts) or len(starts) != len(set(starts)):
            raise ValueError("outcome_bars_must_be_strictly_ordered")
        if any(bar.end - bar.start != timedelta(minutes=1) for bar in bars):
            raise ValueError("outcome_bars_must_be_one_minute")
        self._bars = {bar.start: bar for bar in bars}
        self._last_start = starts[-1] if starts else None

    def window(
        self,
        decision_time: datetime,
        horizon_minutes: int,
        config: LabelConfig,
    ) -> OutcomeWindow:
        expected_starts = tuple(
            decision_time + timedelta(minutes=offset)
            for offset in range(horizon_minutes + 1)
        )
        if self._last_start is None or self._last_start < expected_starts[-1]:
            raise OutcomeUnavailable("outcome_tail_incomplete")
        bars: list[MinuteBar] = []
        for start in expected_starts:
            bar = self._bars.get(start)
            if bar is None:
                raise OutcomeUnavailable("outcome_bar_missing")
            if bar.coverage_ratio < config.minimum_outcome_coverage:
                raise OutcomeUnavailable("outcome_coverage_insufficient")
            bars.append(bar)
        prices = tuple(self._price(bar, config.execution_proxy) for bar in bars)
        return OutcomeWindow(
            decision_time=decision_time,
            horizon_minutes=horizon_minutes,
            label_end_time=bars[-1].end,
            prices=prices,
            entry_price=prices[0],
            exit_price=prices[-1],
            proxy=config.execution_proxy,
        )

    @staticmethod
    def _price(bar: MinuteBar, proxy: ExecutionProxy) -> Decimal:
        if proxy is ExecutionProxy.NEXT_MINUTE_CLOSE_V1:
            return bar.close
        if bar.vwap is None:
            raise OutcomeUnavailable("execution_price_missing")
        return bar.vwap
```

- [ ] **Step 4: Chạy tests và static checks**

```bash
uv run pytest tests/unit/labels/test_outcomes.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: tất cả command exit `0`.

- [ ] **Step 5: Commit Task 2**

```bash
git add predictEngine/src/predict_engine/labels/outcomes.py predictEngine/tests/unit/labels/test_outcomes.py
git commit -m "feat(predict-engine): resolve strict future outcome windows"
```

### Task 3: Sinh direction, forward-return và realized-risk targets

**Files:**
- Create: `predictEngine/src/predict_engine/labels/targets.py`
- Create: `predictEngine/tests/unit/labels/test_targets.py`

**Interfaces:**
- Consumes: `OutcomeWindow`, `CostModelConfig`.
- Produces: `generate_targets(window, costs) -> TargetBundle`.

- [ ] **Step 1: Viết failing formula và threshold-boundary tests**

Create `predictEngine/tests/unit/labels/test_targets.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import log, sqrt

import pytest

from predict_engine.labels.contracts import (
    CostModelConfig,
    DirectionLabel,
    ExecutionProxy,
    OutcomeWindow,
)
from predict_engine.labels.targets import generate_targets


def window(prices: tuple[str, ...]) -> OutcomeWindow:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    values = tuple(Decimal(price) for price in prices)
    return OutcomeWindow(
        decision_time=decision,
        horizon_minutes=len(values) - 1,
        label_end_time=decision + timedelta(minutes=len(values)),
        prices=values,
        entry_price=values[0],
        exit_price=values[-1],
        proxy=ExecutionProxy.NEXT_MINUTE_VWAP_V1,
    )


def test_return_and_realized_risk_formulas() -> None:
    result = generate_targets(window(("100", "101", "102")), CostModelConfig())

    expected_risk = sqrt(log(101 / 100) ** 2 + log(102 / 101) ** 2)
    assert result.forward_return == pytest.approx(0.02)
    assert result.realized_risk == pytest.approx(expected_risk)
    assert result.direction is DirectionLabel.UP


@pytest.mark.parametrize(
    ("exit_price", "expected"),
    [
        ("100.15", DirectionLabel.FLAT),
        ("99.85", DirectionLabel.FLAT),
        ("100.1501", DirectionLabel.UP),
        ("99.8499", DirectionLabel.DOWN),
    ],
)
def test_direction_threshold_is_strict_and_symmetric(exit_price, expected) -> None:
    result = generate_targets(window(("100", exit_price)), CostModelConfig())
    assert result.direction is expected


def test_cost_version_change_can_change_direction() -> None:
    outcome = window(("100", "100.2"))

    cheap = generate_targets(outcome, CostModelConfig())
    expensive = generate_targets(
        outcome,
        CostModelConfig(
            version="research_cost_v2",
            round_trip_cost_bps=Decimal("20"),
            safety_margin_bps=Decimal("5"),
        ),
    )

    assert cheap.direction is DirectionLabel.UP
    assert expensive.direction is DirectionLabel.FLAT
```

- [ ] **Step 2: Chạy test để xác nhận RED**

```bash
uv run pytest tests/unit/labels/test_targets.py -v
```

Expected: FAIL vì `generate_targets` chưa tồn tại.

- [ ] **Step 3: Implement target formulas**

Create `predictEngine/src/predict_engine/labels/targets.py`:

```python
from math import log, sqrt

from predict_engine.labels.contracts import (
    CostModelConfig,
    DirectionLabel,
    OutcomeWindow,
    TargetBundle,
)


def generate_targets(
    window: OutcomeWindow,
    costs: CostModelConfig,
) -> TargetBundle:
    forward_decimal = window.exit_price / window.entry_price - 1
    threshold_decimal = costs.direction_threshold_return
    if forward_decimal > threshold_decimal:
        direction = DirectionLabel.UP
    elif forward_decimal < -threshold_decimal:
        direction = DirectionLabel.DOWN
    else:
        direction = DirectionLabel.FLAT
    forward_return = float(forward_decimal)
    threshold = float(threshold_decimal)
    adjacent_returns = (
        log(float(current / previous))
        for previous, current in zip(window.prices, window.prices[1:], strict=False)
    )
    realized_risk = sqrt(sum(value * value for value in adjacent_returns))
    return TargetBundle(
        horizon_minutes=window.horizon_minutes,
        direction=direction,
        forward_return=forward_return,
        realized_risk=realized_risk,
        direction_threshold_return=threshold,
        entry_price=window.entry_price,
        exit_price=window.exit_price,
        label_end_time=window.label_end_time,
        proxy=window.proxy,
    )
```

- [ ] **Step 4: Chạy tests và static checks**

```bash
uv run pytest tests/unit/labels/test_targets.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: tất cả command exit `0`.

- [ ] **Step 5: Commit Task 3**

```bash
git add predictEngine/src/predict_engine/labels/targets.py predictEngine/tests/unit/labels/test_targets.py
git commit -m "feat(predict-engine): generate cost-aware multi-task targets"
```

### Task 4: Ghép feature variants với một strict label cho mỗi base example

**Files:**
- Create: `predictEngine/src/predict_engine/datasets/contracts.py`
- Create: `predictEngine/src/predict_engine/datasets/builder.py`
- Create: `predictEngine/tests/__init__.py`
- Create: `predictEngine/tests/support/__init__.py`
- Create: `predictEngine/tests/support/phase3.py`
- Create: `predictEngine/tests/unit/datasets/test_builder.py`

**Interfaces:**
- Consumes: Phase 2 `FeatureRow`/`GapProfile`, `OutcomeSeries`, `LabelConfig`, `CostModelConfig`.
- Produces: `FeatureVariant`, stable base/variant IDs, `DatasetExample`, `OmittedExample`, `DatasetBuildResult`, `DatasetBuilder.build()`.

- [ ] **Step 1: Tạo shared Phase 3 test fixtures**

Create empty `predictEngine/tests/__init__.py` and
`predictEngine/tests/support/__init__.py`, then create
`predictEngine/tests/support/phase3.py`:

```python
from datetime import datetime, timedelta
from decimal import Decimal

from predict_engine.data import InstrumentKey, MarketType
from predict_engine.datasets.contracts import FeatureVariant, FeatureVariantKind
from predict_engine.features.contracts import (
    FeatureFamily,
    FeatureQualityTier,
    FeatureRow,
    FeatureSourceQuality,
    GapProfile,
)
from predict_engine.features.minute_bars import MinuteBar


BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def feature_row(
    as_of: datetime,
    tier: FeatureQualityTier = FeatureQualityTier.FULL,
    gap_profile: GapProfile = GapProfile.NONE,
) -> FeatureRow:
    return FeatureRow(
        instrument=BTC,
        as_of=as_of,
        feature_set_version="market_v1",
        values={"return_1m": 0.01},
        missing={"return_1m": False},
        ages_seconds={"return_1m": 0.0},
        feature_coverage={"return_1m": 1.0},
        feature_source_quality={"return_1m": FeatureSourceQuality.OBSERVED},
        family_coverage={FeatureFamily.RETURN: 1.0},
        quality_tier=tier,
        gap_profile=gap_profile,
        quality_reasons=("full_quality",),
        anchor_time=as_of,
    )


def observed_variant(
    as_of: datetime,
    tier: FeatureQualityTier = FeatureQualityTier.FULL,
    gap_profile: GapProfile = GapProfile.NONE,
) -> FeatureVariant:
    feature = feature_row(as_of, tier, gap_profile)
    kind = (
        FeatureVariantKind.ORIGINAL
        if gap_profile is GapProfile.NONE
        else FeatureVariantKind.NATURAL_GAP
    )
    return FeatureVariant(
        feature=feature,
        variant_id="original" if kind is FeatureVariantKind.ORIGINAL else f"natural:{gap_profile}",
        kind=kind,
    )


def bars(start: datetime, count: int) -> tuple[MinuteBar, ...]:
    output = []
    for offset in range(count):
        value = Decimal(100 + offset)
        bar_start = start + timedelta(minutes=offset)
        output.append(
            MinuteBar(
                start=bar_start,
                end=bar_start + timedelta(minutes=1),
                open=value,
                high=value,
                low=value,
                close=value,
                vwap=value,
                base_volume=Decimal("1"),
                quote_volume=value,
                taker_buy_base_volume=Decimal("0.5"),
                taker_sell_base_volume=Decimal("0.5"),
                coverage_ratio=1.0,
                source="agg_trade",
            )
        )
    return tuple(output)
```

- [ ] **Step 2: Viết failing builder tests**

Create `predictEngine/tests/unit/datasets/test_builder.py`:

```python
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.contracts import FeatureVariant, FeatureVariantKind
from predict_engine.features.contracts import FeatureQualityTier, GapProfile
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries
from tests.support.phase3 import BTC, bars, feature_row, observed_variant


def test_original_variant_requires_full_row_without_gap() -> None:
    with pytest.raises(
        ValidationError, match="feature_variant_kind_disagrees_with_quality"
    ):
        FeatureVariant(
            feature=feature_row(
                datetime(2026, 1, 1, tzinfo=UTC),
                FeatureQualityTier.DEGRADED,
                GapProfile.MISSING_FUNDING,
            ),
            variant_id="bad-original",
            kind=FeatureVariantKind.ORIGINAL,
        )


def test_builder_emits_one_example_per_configured_horizon() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    config = LabelConfig(horizons_minutes=(2, 4))
    series = OutcomeSeries(BTC, bars(decision, 5))

    result = DatasetBuilder(config, CostModelConfig()).build(
        (observed_variant(decision),),
        {instrument_key(BTC): series},
    )

    assert [row.targets.horizon_minutes for row in result.examples] == [2, 4]
    assert result.omissions == ()


def test_incomplete_outcome_omits_every_variant_without_fabricating_label() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    config = LabelConfig(horizons_minutes=(2, 4))
    series = OutcomeSeries(BTC, bars(decision, 2))

    result = DatasetBuilder(config, CostModelConfig()).build(
        (
            observed_variant(decision),
            observed_variant(
                decision,
                FeatureQualityTier.UNAVAILABLE,
                GapProfile.PARTIAL_CORE_WINDOW,
            ),
        ),
        {instrument_key(BTC): series},
    )

    assert result.examples == ()
    assert len(result.omissions) == 4
    assert {(item.horizon_minutes, item.reason) for item in result.omissions} == {
        (2, "outcome_tail_incomplete"),
        (4, "outcome_tail_incomplete"),
    }


def test_duplicate_feature_variant_identity_is_rejected() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    builder = DatasetBuilder(LabelConfig(horizons_minutes=(2,)), CostModelConfig())

    try:
        builder.build(
            (observed_variant(decision), observed_variant(decision)),
            {instrument_key(BTC): OutcomeSeries(BTC, bars(decision, 3))},
        )
    except ValueError as error:
        assert str(error) == "duplicate_feature_variant"
    else:
        raise AssertionError("duplicate feature variant was accepted")


def test_outcome_mapping_cannot_point_to_another_instrument() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    eth = BTC.model_copy(update={"symbol": "ETHUSDT"})
    builder = DatasetBuilder(LabelConfig(horizons_minutes=(2,)), CostModelConfig())

    try:
        builder.build(
            (observed_variant(decision),),
            {instrument_key(BTC): OutcomeSeries(eth, bars(decision, 3))},
        )
    except ValueError as error:
        assert str(error) == "outcome_series_key_mismatch"
    else:
        raise AssertionError("cross-instrument outcome series was accepted")


def test_non_minute_decision_time_is_omitted_with_stable_reason() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    feature = observed_variant(start + timedelta(seconds=30))

    result = DatasetBuilder(
        LabelConfig(horizons_minutes=(2,)),
        CostModelConfig(),
    ).build(
        (feature,),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(start, 3))},
    )

    assert result.examples == ()
    assert result.omissions[0].reason == "decision_time_not_minute_aligned"


def test_original_and_simulated_gap_reuse_identical_strict_label() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    original = observed_variant(decision)
    simulated_feature = feature_row(
        decision,
        FeatureQualityTier.DEGRADED,
        GapProfile.MISSING_FUNDING,
    )
    simulated = FeatureVariant(
        feature=simulated_feature,
        variant_id="sim:funding_outage_v1",
        kind=FeatureVariantKind.SIMULATED_GAP,
        missingness_scenario_id="funding_outage_v1",
    )

    result = DatasetBuilder(
        LabelConfig(horizons_minutes=(2,)), CostModelConfig()
    ).build(
        (original, simulated),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(decision, 3))},
    )

    assert len(result.examples) == 2
    assert {item.base_example_id for item in result.examples} == {
        result.examples[0].base_example_id
    }
    assert result.examples[0].targets == result.examples[1].targets
```

- [ ] **Step 3: Chạy test để xác nhận RED**

```bash
uv run pytest tests/unit/datasets/test_builder.py -v
```

Expected: FAIL vì dataset contracts/builder chưa tồn tại.

- [ ] **Step 4: Implement dataset contracts**

Create `predictEngine/src/predict_engine/datasets/contracts.py`:

```python
from enum import StrEnum

from pydantic import Field, model_validator

from predict_engine.data.contracts import FrozenModel, InstrumentKey, UtcDateTime
from predict_engine.features.contracts import FeatureQualityTier, FeatureRow, GapProfile
from predict_engine.labels.contracts import TargetBundle


class FeatureVariantKind(StrEnum):
    ORIGINAL = "original"
    NATURAL_GAP = "natural_gap"
    SIMULATED_GAP = "simulated_gap"


class FeatureVariant(FrozenModel):
    feature: FeatureRow
    variant_id: str = Field(min_length=1)
    kind: FeatureVariantKind
    missingness_scenario_id: str | None = None

    @model_validator(mode="after")
    def validate_scenario_lineage(self) -> "FeatureVariant":
        simulated = self.kind is FeatureVariantKind.SIMULATED_GAP
        if simulated != (self.missingness_scenario_id is not None):
            raise ValueError("simulated_variant_scenario_lineage_invalid")
        original = self.kind is FeatureVariantKind.ORIGINAL
        pristine = (
            self.feature.quality_tier is FeatureQualityTier.FULL
            and self.feature.gap_profile is GapProfile.NONE
        )
        if original != pristine:
            raise ValueError("feature_variant_kind_disagrees_with_quality")
        return self


class DatasetExample(FrozenModel):
    base_example_id: str
    feature_variant_id: str
    variant_kind: FeatureVariantKind
    missingness_scenario_id: str | None
    feature: FeatureRow
    targets: TargetBundle


class OmittedExample(FrozenModel):
    base_example_id: str
    feature_variant_id: str
    instrument: InstrumentKey
    decision_time: UtcDateTime
    horizon_minutes: int = Field(gt=0)
    reason: str = Field(min_length=1)


class DatasetBuildResult(FrozenModel):
    examples: tuple[DatasetExample, ...]
    omissions: tuple[OmittedExample, ...]
```

- [ ] **Step 5: Implement long-format builder**

Create `predictEngine/src/predict_engine/datasets/builder.py`:

```python
from collections import defaultdict
from collections.abc import Mapping
from datetime import datetime
from hashlib import sha256
from json import dumps

from predict_engine.data import InstrumentKey
from predict_engine.datasets.contracts import (
    DatasetBuildResult,
    DatasetExample,
    FeatureVariant,
    OmittedExample,
)
from predict_engine.features.contracts import FeatureQualityTier, FeatureRow
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries, OutcomeUnavailable
from predict_engine.labels.targets import generate_targets


InstrumentTuple = tuple[str, str, str]


def instrument_key(instrument: InstrumentKey) -> InstrumentTuple:
    return instrument.exchange, instrument.market_type, instrument.symbol


def make_base_example_id(feature: FeatureRow, horizon: int, label_version: str) -> str:
    identity = dumps(
        [
            *instrument_key(feature.instrument),
            feature.as_of.isoformat(),
            horizon,
            label_version,
        ],
        separators=(",", ":"),
    )
    return sha256(identity.encode("utf-8")).hexdigest()


class DatasetBuilder:
    def __init__(self, labels: LabelConfig, costs: CostModelConfig) -> None:
        self.labels = labels
        self.costs = costs

    def build(
        self,
        feature_variants: tuple[FeatureVariant, ...],
        outcomes: Mapping[InstrumentTuple, OutcomeSeries],
    ) -> DatasetBuildResult:
        examples: list[DatasetExample] = []
        omissions: list[OmittedExample] = []
        groups: dict[
            tuple[InstrumentTuple, datetime], list[FeatureVariant]
        ] = defaultdict(list)
        identities: set[tuple[InstrumentTuple, datetime, str]] = set()
        for variant in feature_variants:
            feature = variant.feature
            identity = (
                instrument_key(feature.instrument),
                feature.as_of,
                variant.variant_id,
            )
            if identity in identities:
                raise ValueError("duplicate_feature_variant")
            identities.add(identity)
            groups[(instrument_key(feature.instrument), feature.as_of)].append(variant)

        for (key, decision_time), variants in sorted(groups.items()):
            variants.sort(key=lambda item: item.variant_id)
            exemplar = variants[0].feature
            series = outcomes.get(key)
            if series is not None and instrument_key(series.instrument) != key:
                raise ValueError("outcome_series_key_mismatch")
            for horizon in self.labels.horizons_minutes:
                base_id = make_base_example_id(exemplar, horizon, self.labels.version)
                if decision_time.second != 0 or decision_time.microsecond != 0:
                    omissions.extend(
                        self._omission(
                            item,
                            base_id,
                            horizon,
                            "decision_time_not_minute_aligned",
                        )
                        for item in variants
                    )
                    continue
                if series is None:
                    omissions.extend(
                        self._omission(item, base_id, horizon, "outcome_series_missing")
                        for item in variants
                    )
                    continue
                try:
                    window = series.window(decision_time, horizon, self.labels)
                except OutcomeUnavailable as error:
                    # Ground truth là shared: invalid outcome loại mọi variant của base example.
                    omissions.extend(
                        self._omission(item, base_id, horizon, error.code)
                        for item in variants
                    )
                    continue
                targets = generate_targets(window, self.costs)
                for variant in variants:
                    if variant.feature.quality_tier is FeatureQualityTier.UNAVAILABLE:
                        omissions.append(
                            self._omission(
                                variant, base_id, horizon, "feature_row_unavailable"
                            )
                        )
                        continue
                    examples.append(
                        DatasetExample(
                            base_example_id=base_id,
                            feature_variant_id=variant.variant_id,
                            variant_kind=variant.kind,
                            missingness_scenario_id=variant.missingness_scenario_id,
                            feature=variant.feature,
                            targets=targets,
                        )
                    )
        return DatasetBuildResult(
            examples=tuple(examples),
            omissions=tuple(omissions),
        )

    @staticmethod
    def _omission(
        variant: FeatureVariant,
        base_id: str,
        horizon: int,
        reason: str,
    ) -> OmittedExample:
        return OmittedExample(
            base_example_id=base_id,
            feature_variant_id=variant.variant_id,
            instrument=variant.feature.instrument,
            decision_time=variant.feature.as_of,
            horizon_minutes=horizon,
            reason=reason,
        )
```

- [ ] **Step 6: Chạy tests và static checks**

```bash
uv run pytest tests/unit/datasets/test_builder.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: tất cả command exit `0`.

- [ ] **Step 7: Commit Task 4**

```bash
git add predictEngine/src/predict_engine/datasets/contracts.py predictEngine/src/predict_engine/datasets/builder.py predictEngine/tests/__init__.py predictEngine/tests/support/__init__.py predictEngine/tests/support/phase3.py predictEngine/tests/unit/datasets/test_builder.py
git commit -m "feat(predict-engine): build long-format labeled examples"
```

### Task 5: Khóa purge, gap và embargo theo maximum effective lookahead

**Files:**
- Create: `predictEngine/src/predict_engine/datasets/splits.py`
- Create: `predictEngine/tests/unit/datasets/test_splits.py`

**Interfaces:**
- Consumes: `DatasetExample`, `LabelConfig`, explicit `FoldWindow`.
- Produces: `FoldWindow`, `FoldAssignment`, `materialize_fold()`; không tự chọn ngày/fold cho researcher.

- [ ] **Step 1: Viết failing temporal-boundary tests**

Create `predictEngine/tests/unit/datasets/test_splits.py`:

```python
from datetime import UTC, datetime, timedelta

import pytest

from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.splits import FoldWindow, materialize_fold
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries
from tests.support.phase3 import BTC, bars, observed_variant


def examples(start: datetime):
    features = tuple(observed_variant(start + timedelta(minutes=i)) for i in range(90))
    result = DatasetBuilder(
        LabelConfig(horizons_minutes=(5, 15)),
        CostModelConfig(),
    ).build(
        features,
        {instrument_key(BTC): OutcomeSeries(BTC, bars(start, 106))},
    )
    return result.examples


def test_fold_requires_gap_derived_from_largest_horizon() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    config = LabelConfig(horizons_minutes=(5, 15))
    window = FoldWindow(
        train_start=start,
        train_end=start + timedelta(minutes=30),
        validation_start=start + timedelta(minutes=45),
        validation_end=start + timedelta(minutes=75),
    )
    with pytest.raises(ValueError, match="fold_gap_shorter_than_effective_lookahead"):
        materialize_fold(examples(start), window, config)


def test_fold_purges_overlapping_labels_and_reports_embargo_end() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    config = LabelConfig(horizons_minutes=(5, 15))
    window = FoldWindow(
        train_start=start,
        train_end=start + timedelta(minutes=30),
        validation_start=start + timedelta(minutes=46),
        validation_end=start + timedelta(minutes=76),
    )

    fold = materialize_fold(examples(start), window, config)

    assert all(row.targets.label_end_time <= window.train_end for row in fold.train)
    assert all(
        row.feature.as_of + timedelta(minutes=16) <= window.train_end
        for row in fold.train
    )
    assert all(
        window.validation_start <= row.feature.as_of < window.validation_end
        for row in fold.validation
    )
    assert fold.effective_lookahead_minutes == 16
    assert fold.embargo_end == window.validation_end + timedelta(minutes=16)
    assert fold.purged_count > 0
    assert {row.base_example_id for row in fold.train}.isdisjoint(
        {row.base_example_id for row in fold.validation}
    )


def test_larger_horizon_increases_required_boundary() -> None:
    assert LabelConfig(horizons_minutes=(5, 15)).effective_lookahead_minutes == 16
    assert LabelConfig(horizons_minutes=(5, 60)).effective_lookahead_minutes == 61
```

- [ ] **Step 2: Chạy test để xác nhận RED**

```bash
uv run pytest tests/unit/datasets/test_splits.py -v
```

Expected: FAIL vì `predict_engine.datasets.splits` chưa tồn tại.

- [ ] **Step 3: Implement fold boundary contracts và materialization**

Create `predictEngine/src/predict_engine/datasets/splits.py`:

```python
from datetime import timedelta

from pydantic import Field, model_validator

from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.datasets.contracts import DatasetExample
from predict_engine.labels.contracts import LabelConfig


class FoldWindow(FrozenModel):
    train_start: UtcDateTime
    train_end: UtcDateTime
    validation_start: UtcDateTime
    validation_end: UtcDateTime

    @model_validator(mode="after")
    def validate_boundaries(self) -> "FoldWindow":
        if not self.train_start < self.train_end < self.validation_start < self.validation_end:
            raise ValueError("fold_boundaries_invalid")
        return self


class FoldAssignment(FrozenModel):
    train: tuple[DatasetExample, ...]
    validation: tuple[DatasetExample, ...]
    purged_count: int = Field(ge=0)
    effective_lookahead_minutes: int = Field(gt=0)
    embargo_end: UtcDateTime


def materialize_fold(
    examples: tuple[DatasetExample, ...],
    window: FoldWindow,
    labels: LabelConfig,
) -> FoldAssignment:
    lookahead = labels.effective_lookahead_minutes
    if window.validation_start - window.train_end < timedelta(minutes=lookahead):
        raise ValueError("fold_gap_shorter_than_effective_lookahead")
    train_candidates = tuple(
        row
        for row in examples
        if window.train_start <= row.feature.as_of < window.train_end
    )
    train = tuple(
        row
        for row in train_candidates
        if row.feature.as_of + timedelta(minutes=lookahead) <= window.train_end
    )
    validation = tuple(
        row
        for row in examples
        if window.validation_start <= row.feature.as_of < window.validation_end
        and row.feature.as_of + timedelta(minutes=lookahead) <= window.validation_end
    )
    if {row.base_example_id for row in train}.intersection(
        row.base_example_id for row in validation
    ):
        raise ValueError("base_example_crosses_fold")
    return FoldAssignment(
        train=train,
        validation=validation,
        purged_count=len(train_candidates) - len(train),
        effective_lookahead_minutes=lookahead,
        embargo_end=window.validation_end + timedelta(minutes=lookahead),
    )
```

- [ ] **Step 4: Chạy tests và static checks**

```bash
uv run pytest tests/unit/datasets/test_splits.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: tất cả command exit `0`.

- [ ] **Step 5: Commit Task 5**

```bash
git add predictEngine/src/predict_engine/datasets/splits.py predictEngine/tests/unit/datasets/test_splits.py
git commit -m "feat(predict-engine): enforce temporal leakage boundaries"
```

### Task 6: Xuất Parquet artifact và immutable DatasetManifest

**Files:**
- Create: `predictEngine/src/predict_engine/datasets/artifacts.py`
- Create: `predictEngine/tests/unit/datasets/test_artifacts.py`

**Interfaces:**
- Consumes: `DatasetBuildResult`, configs, caller-supplied source/code lineage và output root.
- Produces: `DatasetLineage`, `DatasetManifest`, `DatasetArtifact`, `DatasetWriter.write()`.

- [ ] **Step 1: Viết failing artifact/version/checksum tests**

Create `predictEngine/tests/unit/datasets/test_artifacts.py`:

```python
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from predict_engine.datasets.artifacts import (
    DatasetArtifactError,
    DatasetLineage,
    DatasetWriter,
)
from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.contracts import FeatureVariant, FeatureVariantKind
from predict_engine.features.contracts import (
    FeatureQualityTier,
    FeatureSourceQuality,
    GapProfile,
)
from predict_engine.labels.contracts import CostModelConfig, ExecutionProxy, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries
from tests.support.phase3 import BTC, bars, feature_row, observed_variant


def build_fixture(start: datetime, labels: LabelConfig, costs: CostModelConfig):
    return DatasetBuilder(labels, costs).build(
        (observed_variant(start),),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(start, 61))},
    )


def test_writer_publishes_parquet_manifest_and_null_for_missing_nan(tmp_path: Path) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    labels = LabelConfig(horizons_minutes=(5,))
    costs = CostModelConfig()
    missing = feature_row(start).model_copy(
        update={
            "values": {"return_1m": float("nan")},
            "missing": {"return_1m": True},
            "ages_seconds": {"return_1m": None},
            "feature_coverage": {"return_1m": 0.0},
            "feature_source_quality": {"return_1m": FeatureSourceQuality.MISSING},
            "family_coverage": {},
            "quality_tier": FeatureQualityTier.DEGRADED,
            "gap_profile": GapProfile.PARTIAL_CORE_WINDOW,
            "quality_reasons": ("simulated_core_gap",),
        }
    )
    variant = FeatureVariant(
        feature=missing,
        variant_id="sim:core_gap_v1",
        kind=FeatureVariantKind.SIMULATED_GAP,
        missingness_scenario_id="core_gap_v1",
    )
    result = DatasetBuilder(labels, costs).build(
        (variant,),
        {instrument_key(BTC): OutcomeSeries(BTC, bars(start, 6))},
    )

    artifact = DatasetWriter().write(
        result,
        tmp_path,
        labels,
        costs,
        DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123"),
    )

    assert artifact.parquet_path.exists()
    assert artifact.manifest_path.exists()
    assert artifact.manifest.row_count == 1
    assert artifact.manifest.parquet_sha256 == sha256(
        artifact.parquet_path.read_bytes()
    ).hexdigest()
    assert artifact.manifest.omissions_file_sha256 == sha256(
        artifact.omissions_path.read_bytes()
    ).hexdigest()
    table = pq.read_table(artifact.parquet_path)
    assert table.column("f__return_1m").to_pylist() == [None]
    assert table.column("m__return_1m").to_pylist() == [True]
    assert table.column("sq__return_1m").to_pylist() == ["missing"]
    assert table.column("gap_profile").to_pylist() == ["partial_core_window"]
    assert artifact.manifest.scenario_ids == ("core_gap_v1",)
    assert pa.types.is_floating(table.schema.field("f__return_1m").type)


def test_artifacts_are_immutable_and_identity_inputs_change_dataset_id(
    tmp_path: Path,
) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    labels = LabelConfig(horizons_minutes=(5,))
    costs = CostModelConfig()
    result = build_fixture(start, labels, costs)
    lineage = DatasetLineage(source_snapshot_id="fixture-v1", code_revision="abc123")
    writer = DatasetWriter()

    first = writer.write(result, tmp_path, labels, costs, lineage)
    with pytest.raises(DatasetArtifactError, match="dataset_artifact_exists"):
        writer.write(result, tmp_path, labels, costs, lineage)

    changed_costs = CostModelConfig(version="research_cost_v2")
    changed = writer.write(
        build_fixture(start, labels, changed_costs),
        tmp_path,
        labels,
        changed_costs,
        lineage,
    )
    assert changed.manifest.dataset_id != first.manifest.dataset_id

    changed_labels = LabelConfig(version="label_v2", horizons_minutes=(5, 15))
    changed_horizon = writer.write(
        build_fixture(start, changed_labels, costs),
        tmp_path,
        changed_labels,
        costs,
        lineage,
    )
    assert changed_horizon.manifest.dataset_id != first.manifest.dataset_id

    changed_proxy_labels = LabelConfig(
        version="label_close_v1",
        horizons_minutes=(5,),
        execution_proxy=ExecutionProxy.NEXT_MINUTE_CLOSE_V1,
    )
    changed_proxy = writer.write(
        build_fixture(start, changed_proxy_labels, costs),
        tmp_path,
        changed_proxy_labels,
        costs,
        lineage,
    )
    assert changed_proxy.manifest.dataset_id != first.manifest.dataset_id

    changed_source = writer.write(
        result,
        tmp_path,
        labels,
        costs,
        DatasetLineage(source_snapshot_id="fixture-v2", code_revision="abc123"),
    )
    assert changed_source.manifest.dataset_id != first.manifest.dataset_id
```

- [ ] **Step 2: Chạy test để xác nhận RED**

```bash
uv run pytest tests/unit/datasets/test_artifacts.py -v
```

Expected: FAIL vì artifact writer chưa tồn tại.

- [ ] **Step 3: Implement canonical flattening và immutable writer**

Create `predictEngine/src/predict_engine/datasets/artifacts.py`:

```python
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from json import dumps
from math import isnan
from os import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import Field

from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.datasets.contracts import DatasetBuildResult, DatasetExample
from predict_engine.labels.contracts import CostModelConfig, LabelConfig


class DatasetArtifactError(ValueError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class DatasetLineage(FrozenModel):
    source_snapshot_id: str = Field(min_length=1)
    code_revision: str = Field(min_length=1)
    missingness_scenario_set_version: str = Field(
        default="gap_scenarios_v1", min_length=1
    )


class DatasetManifest(FrozenModel):
    schema_version: int = 2
    dataset_id: str
    source_snapshot_id: str
    code_revision: str
    missingness_scenario_set_version: str
    feature_set_version: str
    label_set_version: str
    decision_policy_version: str
    cost_model_version: str
    execution_proxy: str
    horizons_minutes: tuple[int, ...]
    effective_lookahead_minutes: int
    row_count: int
    omitted_count: int
    variant_kind_counts: dict[str, int]
    gap_profile_counts: dict[str, int]
    scenario_ids: tuple[str, ...]
    instruments: tuple[str, ...]
    decision_start: UtcDateTime
    decision_end: UtcDateTime
    label_config_sha256: str
    cost_config_sha256: str
    logical_rows_sha256: str
    logical_omissions_sha256: str
    parquet_sha256: str
    omissions_file_sha256: str
    columns: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class DatasetArtifact:
    root: Path
    parquet_path: Path
    omissions_path: Path
    manifest_path: Path
    manifest: DatasetManifest


def _canonical(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: _canonical(value[key]) for key in sorted(value)}
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    return value


def _json_bytes(value: Any) -> bytes:
    return dumps(
        _canonical(value),
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def _sha256(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _instrument_name(example: DatasetExample) -> str:
    item = example.feature.instrument
    return f"{item.exchange}:{item.market_type}:{item.symbol}"


def flatten_example(example: DatasetExample) -> dict[str, Any]:
    feature = example.feature
    target = example.targets
    row: dict[str, Any] = {
        "base_example_id": example.base_example_id,
        "feature_variant_id": example.feature_variant_id,
        "variant_kind": str(example.variant_kind),
        "missingness_scenario_id": example.missingness_scenario_id,
        "exchange": feature.instrument.exchange,
        "market_type": str(feature.instrument.market_type),
        "symbol": feature.instrument.symbol,
        "decision_time": feature.as_of,
        "horizon_minutes": target.horizon_minutes,
        "feature_set_version": feature.feature_set_version,
        "quality_tier": str(feature.quality_tier),
        "gap_profile": str(feature.gap_profile),
        "quality_reasons": dumps(list(feature.quality_reasons), separators=(",", ":")),
        "anchor_time": feature.anchor_time,
        "target_direction": str(target.direction),
        "target_forward_return": target.forward_return,
        "target_realized_risk": target.realized_risk,
        "direction_threshold_return": target.direction_threshold_return,
        "entry_price": str(target.entry_price),
        "exit_price": str(target.exit_price),
        "label_end_time": target.label_end_time,
        "execution_proxy": str(target.proxy),
    }
    for name in sorted(feature.values):
        value = feature.values[name]
        row[f"f__{name}"] = None if isnan(value) else value
        row[f"m__{name}"] = feature.missing[name]
        row[f"a__{name}"] = feature.ages_seconds[name]
        row[f"c__{name}"] = feature.feature_coverage[name]
        row[f"sq__{name}"] = str(feature.feature_source_quality[name])
    for family in sorted(feature.family_coverage, key=str):
        row[f"fc__{family}"] = feature.family_coverage[family]
    return row


def _arrow_schema(row: dict[str, Any]) -> pa.Schema:
    timestamp_columns = {"anchor_time", "decision_time", "label_end_time"}
    integer_columns = {"horizon_minutes"}
    float_columns = {
        "target_forward_return",
        "target_realized_risk",
        "direction_threshold_return",
    }
    fields: list[pa.Field] = []
    for name in row:
        if name in timestamp_columns:
            data_type = pa.timestamp("us", tz="UTC")
        elif name in integer_columns:
            data_type = pa.int32()
        elif name in float_columns or name.startswith(("f__", "a__", "c__", "fc__")):
            data_type = pa.float64()
        elif name.startswith("m__"):
            data_type = pa.bool_()
        else:
            data_type = pa.string()
        fields.append(pa.field(name, data_type, nullable=True))
    return pa.schema(fields)


class DatasetWriter:
    def write(
        self,
        result: DatasetBuildResult,
        output_root: Path,
        labels: LabelConfig,
        costs: CostModelConfig,
        lineage: DatasetLineage,
    ) -> DatasetArtifact:
        if not result.examples:
            raise DatasetArtifactError("dataset_has_no_examples")
        feature_versions = {item.feature.feature_set_version for item in result.examples}
        feature_columns = {item.feature.columns for item in result.examples}
        if len(feature_versions) != 1 or len(feature_columns) != 1:
            raise DatasetArtifactError("dataset_feature_schema_mixed")
        rows = [flatten_example(item) for item in result.examples]
        if any(tuple(row) != tuple(rows[0]) for row in rows[1:]):
            raise DatasetArtifactError("dataset_feature_schema_mixed")
        logical_digest = sha256(_json_bytes(rows)).hexdigest()
        omission_rows = [item.model_dump(mode="json") for item in result.omissions]
        omissions_digest = sha256(_json_bytes(omission_rows)).hexdigest()
        label_config_digest = sha256(
            _json_bytes(labels.model_dump(mode="json"))
        ).hexdigest()
        cost_config_digest = sha256(
            _json_bytes(costs.model_dump(mode="json"))
        ).hexdigest()
        identity = {
            "source_snapshot_id": lineage.source_snapshot_id,
            "code_revision": lineage.code_revision,
            "missingness_scenario_set_version": (
                lineage.missingness_scenario_set_version
            ),
            "feature_set_version": next(iter(feature_versions)),
            "label_config": labels.model_dump(mode="json"),
            "cost_config": costs.model_dump(mode="json"),
            "logical_rows_sha256": logical_digest,
            "logical_omissions_sha256": omissions_digest,
        }
        dataset_id = sha256(_json_bytes(identity)).hexdigest()[:24]
        output_root.mkdir(parents=True, exist_ok=True)
        target = output_root / dataset_id
        if target.exists():
            raise DatasetArtifactError("dataset_artifact_exists")
        with TemporaryDirectory(dir=output_root) as temporary:
            staging = Path(temporary) / dataset_id
            staging.mkdir()
            parquet_path = staging / "dataset.parquet"
            omissions_path = staging / "omissions.jsonl"
            manifest_path = staging / "manifest.json"
            table = pa.Table.from_pylist(rows, schema=_arrow_schema(rows[0]))
            pq.write_table(table, parquet_path, compression="zstd")
            omissions_path.write_bytes(
                b"".join(_json_bytes(item) + b"\n" for item in omission_rows)
            )
            decision_times = [item.feature.as_of for item in result.examples]
            manifest = DatasetManifest(
                dataset_id=dataset_id,
                source_snapshot_id=lineage.source_snapshot_id,
                code_revision=lineage.code_revision,
                missingness_scenario_set_version=(
                    lineage.missingness_scenario_set_version
                ),
                feature_set_version=next(iter(feature_versions)),
                label_set_version=labels.version,
                decision_policy_version=labels.decision_policy_version,
                cost_model_version=costs.version,
                execution_proxy=str(labels.execution_proxy),
                horizons_minutes=labels.horizons_minutes,
                effective_lookahead_minutes=labels.effective_lookahead_minutes,
                row_count=len(rows),
                omitted_count=len(result.omissions),
                variant_kind_counts=dict(
                    sorted(
                        Counter(
                            str(item.variant_kind) for item in result.examples
                        ).items()
                    )
                ),
                gap_profile_counts=dict(
                    sorted(
                        Counter(
                            str(item.feature.gap_profile) for item in result.examples
                        ).items()
                    )
                ),
                scenario_ids=tuple(
                    sorted(
                        {
                            item.missingness_scenario_id
                            for item in result.examples
                            if item.missingness_scenario_id is not None
                        }
                    )
                ),
                instruments=tuple(sorted({_instrument_name(item) for item in result.examples})),
                decision_start=min(decision_times),
                decision_end=max(decision_times),
                label_config_sha256=label_config_digest,
                cost_config_sha256=cost_config_digest,
                logical_rows_sha256=logical_digest,
                logical_omissions_sha256=omissions_digest,
                parquet_sha256=_sha256(parquet_path),
                omissions_file_sha256=_sha256(omissions_path),
                columns=tuple(rows[0]),
            )
            manifest_path.write_bytes(_json_bytes(manifest.model_dump(mode="json")) + b"\n")
            replace(staging, target)
        return DatasetArtifact(
            root=target,
            parquet_path=target / "dataset.parquet",
            omissions_path=target / "omissions.jsonl",
            manifest_path=target / "manifest.json",
            manifest=manifest,
        )
```

- [ ] **Step 4: Chạy artifact tests và static checks**

```bash
uv run pytest tests/unit/datasets/test_artifacts.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: tất cả command exit `0`; test đọc lại được Parquet và artifact cũ không bị overwrite.

- [ ] **Step 5: Commit Task 6**

```bash
git add predictEngine/src/predict_engine/datasets/artifacts.py predictEngine/tests/unit/datasets/test_artifacts.py
git commit -m "feat(predict-engine): publish immutable dataset artifacts"
```

### Task 7: Chứng minh point-in-time feature và future label không nhiễm lẫn nhau

**Files:**
- Create: `predictEngine/tests/integration/test_phase_three_dataset.py`

**Interfaces:**
- Consumes: Phase 1 records, Phase 2 `PointInTimeView`/`FeaturePipeline`/`MinuteBarBuilder`, Phase 3 builder.
- Produces: end-to-end leakage and multi-horizon evidence; không thêm production API.

- [ ] **Step 1: Viết integration test với future mutation**

Create `predictEngine/tests/integration/test_phase_three_dataset.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import isnan

import pytest

from predict_engine.data import (
    AggTradeRecord,
    CoverageState,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.datasets.builder import DatasetBuilder, instrument_key
from predict_engine.datasets.contracts import FeatureVariant, FeatureVariantKind
from predict_engine.features import FeaturePipeline, PointInTimeView
from predict_engine.features.minute_bars import MinuteBarBuilder
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries


BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def batch(start: datetime, future_shift: int) -> MarketDataBatch:
    rows = []
    for index in range(70):
        event_time = start + timedelta(minutes=index, seconds=1)
        base_price = 100 + index
        price = base_price if index < 61 else base_price + future_shift
        rows.append(
            AggTradeRecord(
                event_time=event_time,
                native_aggregate_id=index,
                first_native_trade_id=index,
                last_native_trade_id=index,
                price=Decimal(price),
                quantity=Decimal("1"),
                quote_quantity=Decimal(price),
                buyer_is_maker=index % 2 == 0,
                native_source="fixture",
                received_time=event_time,
            )
        )
    return MarketDataBatch(
        input_source=InputSource.HISTORIAN_SERVICE,
        data_type=DataKind.AGG_TRADE,
        instrument=BTC,
        records=tuple(rows),
        coverage=CoverageState.COMPLETE,
    )


def build(start: datetime, future_shift: int):
    view = PointInTimeView()
    view.ingest(batch(start, future_shift))
    decision = start + timedelta(minutes=61)
    feature = FeaturePipeline().build(view, BTC, decision)
    variant = FeatureVariant(
        feature=feature,
        variant_id=f"natural:{feature.gap_profile}",
        kind=FeatureVariantKind.NATURAL_GAP,
    )
    final_as_of = start + timedelta(minutes=70)
    outcome_bars = MinuteBarBuilder().build(view, BTC, final_as_of, 70)
    labels = LabelConfig(horizons_minutes=(5, 8))
    result = DatasetBuilder(labels, CostModelConfig()).build(
        (variant,),
        {instrument_key(BTC): OutcomeSeries(BTC, outcome_bars)},
    )
    return feature, result


def test_future_mutation_changes_labels_but_not_point_in_time_features() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)

    baseline_feature, baseline = build(start, 0)
    shifted_feature, shifted = build(start, 1_000)

    assert baseline_feature.missing == shifted_feature.missing
    for name in baseline_feature.columns:
        left = baseline_feature.values[name]
        right = shifted_feature.values[name]
        if baseline_feature.missing[name]:
            assert isnan(left)
            assert isnan(right)
        else:
            assert left == pytest.approx(right)
    assert [row.targets.horizon_minutes for row in baseline.examples] == [5, 8]
    assert [row.targets.forward_return for row in baseline.examples] != [
        row.targets.forward_return for row in shifted.examples
    ]
```

- [ ] **Step 2: Chạy integration test**

```bash
uv run pytest tests/integration/test_phase_three_dataset.py -v
```

Expected: PASS; future mutation chỉ đổi targets.

- [ ] **Step 3: Chạy toàn bộ Phase 1–3 tests và static checks**

```bash
uv run pytest -v
uv run ruff check src tests
uv run mypy src
```

Expected: tất cả command exit `0`, không có skipped leakage test.

- [ ] **Step 4: Commit Task 7**

```bash
git add predictEngine/tests/integration/test_phase_three_dataset.py
git commit -m "test(predict-engine): prove feature label time isolation"
```

### Task 8: Publish Phase 3 API và tài liệu dataset semantics

**Files:**
- Create: `predictEngine/src/predict_engine/labels/__init__.py`
- Create: `predictEngine/src/predict_engine/datasets/__init__.py`
- Modify: `predictEngine/README.md`
- Create: `predictEngine/tests/unit/datasets/test_public_api.py`

**Interfaces:**
- Consumes: toàn bộ Phase 3 contracts/builders.
- Produces: stable imports cho Phase 4 baseline/walk-forward code và hướng dẫn artifact lineage.

- [ ] **Step 1: Viết failing public API test**

Create `predictEngine/tests/unit/datasets/test_public_api.py`:

```python
from predict_engine.datasets import (
    DatasetBuilder,
    DatasetLineage,
    DatasetManifest,
    DatasetWriter,
    FeatureVariant,
    FeatureVariantKind,
    FoldWindow,
    materialize_fold,
)
from predict_engine.labels import (
    CostModelConfig,
    DirectionLabel,
    LabelConfig,
    OutcomeSeries,
    generate_targets,
)


def test_phase_three_public_api_is_importable() -> None:
    assert DatasetBuilder.__name__ == "DatasetBuilder"
    assert DatasetLineage.__name__ == "DatasetLineage"
    assert DatasetManifest.__name__ == "DatasetManifest"
    assert DatasetWriter.__name__ == "DatasetWriter"
    assert FeatureVariant.__name__ == "FeatureVariant"
    assert FeatureVariantKind.SIMULATED_GAP.value == "simulated_gap"
    assert FoldWindow.__name__ == "FoldWindow"
    assert materialize_fold.__name__ == "materialize_fold"
    assert CostModelConfig().version == "research_cost_v1"
    assert DirectionLabel.FLAT.value == "flat"
    assert LabelConfig().version == "label_v1"
    assert OutcomeSeries.__name__ == "OutcomeSeries"
    assert generate_targets.__name__ == "generate_targets"
```

- [ ] **Step 2: Chạy test để xác nhận RED**

```bash
uv run pytest tests/unit/datasets/test_public_api.py -v
```

Expected: FAIL vì Phase 3 symbols chưa được export.

- [ ] **Step 3: Thêm explicit exports**

Create `predictEngine/src/predict_engine/labels/__init__.py`:

```python
from predict_engine.labels.contracts import (
    CostModelConfig,
    DirectionLabel,
    ExecutionProxy,
    LabelConfig,
    OutcomeWindow,
    TargetBundle,
)
from predict_engine.labels.outcomes import OutcomeSeries, OutcomeUnavailable
from predict_engine.labels.targets import generate_targets

__all__ = [
    "CostModelConfig",
    "DirectionLabel",
    "ExecutionProxy",
    "LabelConfig",
    "OutcomeSeries",
    "OutcomeUnavailable",
    "OutcomeWindow",
    "TargetBundle",
    "generate_targets",
]
```

Create `predictEngine/src/predict_engine/datasets/__init__.py`:

```python
from predict_engine.datasets.artifacts import (
    DatasetArtifact,
    DatasetArtifactError,
    DatasetLineage,
    DatasetManifest,
    DatasetWriter,
)
from predict_engine.datasets.builder import DatasetBuilder, instrument_key, make_base_example_id
from predict_engine.datasets.contracts import (
    DatasetBuildResult,
    DatasetExample,
    FeatureVariant,
    FeatureVariantKind,
    OmittedExample,
)
from predict_engine.datasets.splits import (
    FoldAssignment,
    FoldWindow,
    materialize_fold,
)

__all__ = [
    "DatasetArtifact",
    "DatasetArtifactError",
    "DatasetBuildResult",
    "DatasetBuilder",
    "DatasetExample",
    "DatasetLineage",
    "DatasetManifest",
    "DatasetWriter",
    "FeatureVariant",
    "FeatureVariantKind",
    "FoldAssignment",
    "FoldWindow",
    "OmittedExample",
    "instrument_key",
    "make_base_example_id",
    "materialize_fold",
]
```

- [ ] **Step 4: Document label và artifact semantics**

Append to `predictEngine/README.md`:

````markdown
## Multi-horizon labels và dataset

Phase 3 nhận `FeatureVariant` point-in-time và closed `MinuteBar` outcome do caller cung cấp.
Nó không tự gọi Historian. Mặc định mỗi base example sinh target cho horizon 5m, 15m,
60m; mọi original/natural/simulated variant của cùng base dùng lại target đó.

```python
labels = LabelConfig(horizons_minutes=(5, 15, 60))
costs = CostModelConfig()
result = DatasetBuilder(labels, costs).build(feature_variants, outcome_series)
artifact = DatasetWriter().write(result, output_root, labels, costs, lineage)
```

Execution proxy mặc định dùng VWAP của minute bar bắt đầu tại decision time và VWAP của bar
bắt đầu tại `decision_time + horizon`. Outcome thiếu hoặc không liên tục bị ghi vào
`omissions.jsonl` cho mọi variant của base example; không forward-fill label. Gap simulation chỉ
được thay input tại/trước decision time và có stable scenario ID. Dataset directory được đặt theo content-derived
ID, chứa `dataset.parquet`, `manifest.json` và `omissions.jsonl`, và không bị overwrite.

`research_cost_v1` giả định 10 bps round-trip cộng 5 bps safety margin chỉ để nghiên cứu.
Không diễn giải assumption này thành cost hoặc profitability production.
````

- [ ] **Step 5: Chạy complete Phase 3 verification**

```bash
uv run pytest -v
uv run ruff check src tests
uv run mypy src
```

Expected: tất cả command exit `0`; Phase 1–3 tests không bị skip.

- [ ] **Step 6: Commit Task 8**

```bash
git add predictEngine/src/predict_engine/labels/__init__.py predictEngine/src/predict_engine/datasets/__init__.py predictEngine/README.md predictEngine/tests/unit/datasets/test_public_api.py
git commit -m "docs(predict-engine): publish phase three dataset API"
```

## Phase 3 Acceptance Checklist

- [ ] Horizon tuple chấp nhận mọi danh sách positive/sorted/unique, mặc định `(5, 15, 60)`.
- [ ] Decision time và execution proxy được version hóa, không dùng decision close như fill giả định.
- [ ] Direction, forward return và realized risk dùng chung outcome window/proxy.
- [ ] `UP/FLAT/DOWN` dùng symmetric cost-aware threshold; exact boundary là `FLAT`.
- [ ] Missing/gapped/partial future outcome không tạo label và có stable omission reason.
- [ ] `FULL`, `DEGRADED`, `MINIMAL` feature rows được giữ; chỉ `UNAVAILABLE` bị omit.
- [ ] Original, natural-gap và simulated-gap variants có stable IDs/scenario lineage; simulation chỉ tác động feature tại/trước decision time.
- [ ] Mọi variants của cùng base example dùng chung strict target bundle; outcome invalid loại toàn bộ variants.
- [ ] Future mutation không thay đổi feature vector tại cùng point-in-time decision.
- [ ] Purge/gap/embargo derive từ maximum horizon cộng execution window.
- [ ] Mọi variants của cùng `base_example_id` luôn nằm trong cùng temporal fold.
- [ ] Parquet giữ missing feature dưới dạng null kèm mask, không zero-fill.
- [ ] Parquet giữ source quality, gap profile, variant/scenario IDs; manifest chứa các distribution cùng feature/label/cost/proxy versions, lineage, horizons và checksums.
- [ ] Thay horizon, proxy, cost, source snapshot hoặc logical rows tạo dataset ID mới.
- [ ] Artifact cũ không bị overwrite; publish directory chỉ xuất hiện sau khi write hoàn tất.
- [ ] Phase 3 không thêm model training, backtest, network client hoặc Historian write path.
- [ ] Full suite, Ruff và mypy strict pass từ `predictEngine/`.
