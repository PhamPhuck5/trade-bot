# Phase 1 Data Inputs Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Xây hai adapter đầu vào cho `predictEngine`: đọc Binance aggTrade archive file cục bộ và chuẩn hóa payload do Historian service cung cấp về cùng một market-data contract.

**Architecture:** `ArchiveFileSource` chỉ đọc file ZIP được caller truyền vào; nó không tải dữ
liệu. `HistorianServiceSource` chỉ nhận payload do caller/orchestrator materialize theo interface
predictEngine công bố; nó không chứa HTTP client, scheduler hoặc polling loop. Hai adapter trả
`MarketDataBatch` dùng chung, giữ nguyên timestamp, source semantics, coverage và gaps cho feature
pipeline ở Phase 2. Adapter không quyết định model cần field nào và cũng không biết cách Historian
thu thập dữ liệu.

**Tech Stack:** Python 3.13, Pydantic 2, standard-library `csv`/`zipfile`, pytest, Ruff, mypy strict, uv/hatchling.

**Spec:** `predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md` — mục “Phase 1 — Hai nguồn dữ liệu đầu vào”. Historian contracts tham chiếu từ `historian/Taget.md`, `historian/DATA_STRATEGY.md`, `historian/migrations/004_time_series.sql` và `historian/src/historian/exchanges/binance/archive/parser.py`.

## Global Constraints

- Python `>=3.13,<3.14`, đồng bộ với `historian/pyproject.toml`.
- Chỉ có hai input adapters public: `ArchiveFileSource` và `HistorianServiceSource`.
- `ArchiveFileSource` Phase 1 chỉ hỗ trợ Binance aggTrade ZIP/CSV contract đã mô tả trong Historian; không download file và không gọi Binance.
- `HistorianServiceSource` nhận Python mapping/JSON-compatible payload; không tự gọi REST/MCP và
  không import code nội bộ của package `historian`. Orchestrator sở hữu transport, không sở hữu
  feature/model semantics.
- Không query PostgreSQL của Historian và không thêm `asyncpg`, `httpx`, MCP client hoặc scheduler dependency.
- Tất cả datetime phải timezone-aware và được chuẩn hóa UTC; không chấp nhận naive datetime.
- Decimal market values không được chuyển sang binary float.
- Data gaps không làm adapter từ chối cả batch; chúng phải được giữ trong `MarketDataBatch.gaps` và phản ánh qua `coverage`.
- Không implement feature engineering, labels, model training, prediction persistence hoặc order logic trong phase này.
- Archive parser phải stream row/batch, không đọc toàn bộ archive vào RAM.
- Không dùng checksum/fingerprint để chứng minh khả năng tái tạo nguồn dữ liệu trong phase này.

## File Structure

```text
predictEngine/
├── pyproject.toml
├── uv.lock
├── README.md
├── src/predict_engine/
│   ├── __init__.py
│   └── data/
│       ├── __init__.py              # Public Phase 1 API
│       ├── contracts.py             # Canonical records, batch, gap, coverage
│       ├── errors.py                # Stable source error codes
│       └── sources/
│           ├── __init__.py
│           ├── base.py              # Shared source protocol and ordering helpers
│           ├── archive.py           # Local Binance aggTrade ZIP adapter
│           └── historian.py         # Transport-neutral Historian payload adapter
└── tests/
    ├── unit/data/
    │   ├── test_contracts.py
    │   ├── test_archive_source.py
    │   └── test_historian_source.py
    └── integration/
        └── test_source_conformance.py
```

Mỗi file có một trách nhiệm. Không tạo `client.py`, `api.py`, `database.py` hoặc downloader trong Phase 1.

## Review Focus

1. Binance Spot archive từ `2025-01-01` dùng microseconds, trong khi USD-M và Spot cũ dùng milliseconds; parser phải tạo cùng UTC instant đúng.
2. ZIP có path traversal hoặc row ngoài period phải fail với stable error code.
3. Historian payload có known gaps/partial coverage vẫn phải tạo batch và giữ nguyên gap metadata.
4. Duplicate hoặc out-of-order records từ cả hai source phải bị từ chối, tránh feature pipeline nhận timeline không xác định.
5. Naive datetime, float market value và record không khớp `data_type` phải bị contract validation từ chối.

---

### Task 1: Khởi tạo package và canonical market-data contract

**Files:**
- Create: `predictEngine/pyproject.toml`
- Create: `predictEngine/src/predict_engine/__init__.py`
- Create: `predictEngine/src/predict_engine/data/contracts.py`
- Create: `predictEngine/src/predict_engine/data/errors.py`
- Create: `predictEngine/src/predict_engine/data/sources/base.py`
- Create: `predictEngine/tests/unit/data/test_contracts.py`

**Interfaces:**
- Consumes: Không có code Phase 1 trước đó.
- Produces: `InputSource`, `MarketType`, `DataKind`, `CoverageState`, `InstrumentKey`, `DataGap`, năm record types, `MarketDataBatch`, `series_key()`, `ensure_strict_order()` và `SourceContractError`.

- [ ] **Step 1: Tạo failing contract tests**

Create `predictEngine/tests/unit/data/test_contracts.py`:

```python
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from predict_engine.data.contracts import (
    AggTradeRecord,
    CoverageState,
    DataGap,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.data.errors import SourceContractError
from predict_engine.data.sources.base import ensure_strict_order


def trade(event_time: datetime, aggregate_id: int = 1) -> AggTradeRecord:
    return AggTradeRecord(
        event_time=event_time,
        native_aggregate_id=aggregate_id,
        first_native_trade_id=aggregate_id,
        last_native_trade_id=aggregate_id,
        price=Decimal("100.25"),
        quantity=Decimal("2"),
        quote_quantity=Decimal("200.50"),
        buyer_is_maker=True,
        native_source="binance_agg_trade_archive",
        received_time=None,
    )


def test_batch_json_round_trip_preserves_decimal_gap_and_utc() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    batch = MarketDataBatch(
        input_source=InputSource.ARCHIVE_FILE,
        data_type=DataKind.AGG_TRADE,
        instrument=InstrumentKey(
            exchange="binance",
            market_type=MarketType.USD_M_PERPETUAL,
            symbol="BTCUSDT",
        ),
        records=(trade(start),),
        coverage=CoverageState.PARTIAL,
        gaps=(
            DataGap(
                start=start,
                end=datetime(2026, 1, 1, 0, 1, tzinfo=UTC),
                reason="missing_archive",
            ),
        ),
        source_cutoff=start,
        next_cursor=None,
    )

    restored = MarketDataBatch.model_validate_json(batch.model_dump_json())

    assert restored == batch
    assert restored.records[0].price == Decimal("100.25")


def test_contract_rejects_naive_datetime_and_float_price() -> None:
    with pytest.raises(ValidationError):
        trade(datetime(2026, 1, 1))

    with pytest.raises(ValidationError):
        AggTradeRecord(
            event_time=datetime(2026, 1, 1, tzinfo=UTC),
            native_aggregate_id=1,
            first_native_trade_id=1,
            last_native_trade_id=1,
            price=100.25,
            quantity=Decimal("2"),
            quote_quantity=Decimal("200.50"),
            buyer_is_maker=True,
            native_source="historian_websocket",
            received_time=None,
        )


def test_ordering_rejects_duplicate_or_older_record() -> None:
    instant = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(SourceContractError) as caught:
        ensure_strict_order((trade(instant, 2), trade(instant, 1)))
    assert caught.value.code == "records_not_strictly_ordered"


def test_batch_rejects_record_kind_mismatch() -> None:
    instant = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(ValidationError):
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=DataKind.FUNDING,
            instrument=InstrumentKey(
                exchange="binance",
                market_type=MarketType.SPOT,
                symbol="BTCUSDT",
            ),
            records=(trade(instant),),
            coverage=CoverageState.COMPLETE,
            source_cutoff=instant,
        )
```

- [ ] **Step 2: Chạy test và xác nhận RED**

Run from `predictEngine/`:

```bash
uv run pytest tests/unit/data/test_contracts.py -v
```

Expected: FAIL during collection because `predict_engine.data.contracts` does not exist.

- [ ] **Step 3: Tạo package config**

Create `predictEngine/pyproject.toml`:

```toml
[build-system]
requires = ["hatchling>=1.27,<2"]
build-backend = "hatchling.build"

[project]
name = "predict-engine"
version = "0.1.0"
description = "Input-driven prediction engine for algorithmic trading"
requires-python = ">=3.13,<3.14"
dependencies = [
    "pydantic>=2.11,<3",
]

[dependency-groups]
dev = [
    "mypy>=1.17,<2",
    "pytest>=8.4,<10",
    "ruff>=0.12,<1",
]

[tool.hatch.build.targets.wheel]
packages = ["src/predict_engine"]

[tool.pytest.ini_options]
testpaths = ["tests"]

[tool.ruff]
target-version = "py313"
line-length = 100

[tool.ruff.lint]
select = ["E", "F", "I", "UP", "B"]

[tool.mypy]
python_version = "3.13"
strict = true
packages = ["predict_engine"]
```

Create `predictEngine/src/predict_engine/__init__.py`:

```python
"""Input-driven algorithmic-trading prediction engine."""
```

- [ ] **Step 4: Implement stable source errors**

Create `predictEngine/src/predict_engine/data/errors.py`:

```python
class SourceContractError(ValueError):
    """Input source violated a stable predictEngine data contract."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)
```

- [ ] **Step 5: Implement canonical records and batch**

Create `predictEngine/src/predict_engine/data/contracts.py`:

```python
from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    JsonValue,
    model_validator,
)


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp_must_be_timezone_aware")
    return value.astimezone(UTC)


UtcDateTime = Annotated[datetime, AfterValidator(_utc)]


def _market_decimal(value: object) -> Decimal:
    if isinstance(value, float):
        raise ValueError("binary_float_not_allowed")
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (str, int)):
        return Decimal(str(value))
    raise ValueError("market_decimal_invalid")


MarketDecimal = Annotated[Decimal, BeforeValidator(_market_decimal)]


class FrozenModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class InputSource(StrEnum):
    ARCHIVE_FILE = "archive_file"
    HISTORIAN_SERVICE = "historian_service"


class MarketType(StrEnum):
    SPOT = "spot"
    USD_M_PERPETUAL = "usd_m_perpetual"


class DataKind(StrEnum):
    AGG_TRADE = "agg_trade"
    CANDLE = "candle"
    FUNDING = "funding"
    OPEN_INTEREST = "open_interest"
    MARKET_STATISTICS = "market_statistics"


class CoverageState(StrEnum):
    COMPLETE = "complete"
    PARTIAL = "partial"
    MISSING = "missing"
    SPARSE = "sparse"
    UNAVAILABLE = "unavailable"
    PROVISIONAL = "provisional"
    VERIFIED = "verified"


class InstrumentKey(FrozenModel):
    exchange: str = Field(min_length=1)
    market_type: MarketType
    symbol: str = Field(min_length=1)


class DataGap(FrozenModel):
    start: UtcDateTime
    end: UtcDateTime
    reason: str = Field(min_length=1)
    gap_id: str | None = None


class AggTradeRecord(FrozenModel):
    kind: Literal[DataKind.AGG_TRADE] = DataKind.AGG_TRADE
    event_time: UtcDateTime
    native_aggregate_id: int = Field(ge=0)
    first_native_trade_id: int | None = Field(default=None, ge=0)
    last_native_trade_id: int | None = Field(default=None, ge=0)
    price: MarketDecimal = Field(gt=0)
    quantity: MarketDecimal = Field(gt=0)
    quote_quantity: MarketDecimal = Field(ge=0)
    buyer_is_maker: bool
    native_source: str = Field(min_length=1)
    received_time: UtcDateTime | None


class CandleRecord(FrozenModel):
    kind: Literal[DataKind.CANDLE] = DataKind.CANDLE
    interval_seconds: int = Field(gt=0)
    open_time: UtcDateTime
    close_time: UtcDateTime
    open: MarketDecimal = Field(gt=0)
    high: MarketDecimal = Field(gt=0)
    low: MarketDecimal = Field(gt=0)
    close: MarketDecimal = Field(gt=0)
    base_volume: MarketDecimal = Field(ge=0)
    quote_volume: MarketDecimal | None = Field(default=None, ge=0)
    trade_count: int | None = Field(default=None, ge=0)
    taker_buy_base_volume: MarketDecimal | None = Field(default=None, ge=0)
    taker_buy_quote_volume: MarketDecimal | None = Field(default=None, ge=0)
    is_closed: bool
    native_source: str = Field(min_length=1)
    received_time: UtcDateTime


class FundingRecord(FrozenModel):
    kind: Literal[DataKind.FUNDING] = DataKind.FUNDING
    funding_time: UtcDateTime
    funding_rate: MarketDecimal
    mark_price: MarketDecimal | None = Field(default=None, gt=0)
    index_price: MarketDecimal | None = Field(default=None, gt=0)
    funding_interval_minutes: int | None = Field(default=None, gt=0)
    native_source: str = Field(min_length=1)
    received_time: UtcDateTime


class OpenInterestRecord(FrozenModel):
    kind: Literal[DataKind.OPEN_INTEREST] = DataKind.OPEN_INTEREST
    resolution_seconds: int = Field(gt=0)
    sample_time: UtcDateTime
    open_interest: MarketDecimal = Field(ge=0)
    open_interest_value: MarketDecimal | None = Field(default=None, ge=0)
    native_source: str = Field(min_length=1)
    received_time: UtcDateTime


class MarketStatisticsRecord(FrozenModel):
    kind: Literal[DataKind.MARKET_STATISTICS] = DataKind.MARKET_STATISTICS
    duration_code: Literal["PT1M", "PT1H", "P1D", "P1W", "P1M", "P1Y"]
    start_time: UtcDateTime
    end_time: UtcDateTime
    feature_schema_version: int = Field(gt=0)
    source_cutoff: UtcDateTime
    computed_at: UtcDateTime
    is_final: bool
    features: dict[str, JsonValue]
    native_coverage: dict[str, JsonValue]


MarketRecord = Annotated[
    AggTradeRecord | CandleRecord | FundingRecord | OpenInterestRecord | MarketStatisticsRecord,
    Field(discriminator="kind"),
]


class MarketDataBatch(FrozenModel):
    input_source: InputSource
    data_type: DataKind
    instrument: InstrumentKey
    records: tuple[MarketRecord, ...]
    coverage: CoverageState
    gaps: tuple[DataGap, ...] = ()
    source_cutoff: UtcDateTime | None = None
    next_cursor: str | None = None

    @model_validator(mode="after")
    def records_match_data_type(self) -> "MarketDataBatch":
        if any(record.kind != self.data_type for record in self.records):
            raise ValueError("record_kind_does_not_match_data_type")
        return self
```

- [ ] **Step 6: Implement shared source protocol and strict ordering**

Create `predictEngine/src/predict_engine/data/sources/base.py`:

```python
from collections.abc import Iterable, Iterator
from datetime import datetime
from typing import Protocol, TypeVar

from predict_engine.data.contracts import (
    AggTradeRecord,
    CandleRecord,
    FundingRecord,
    MarketDataBatch,
    MarketRecord,
    MarketStatisticsRecord,
    OpenInterestRecord,
)
from predict_engine.data.errors import SourceContractError


TInput = TypeVar("TInput", contravariant=True)


class MarketDataSource(Protocol[TInput]):
    def iter_batches(self, source_input: TInput) -> Iterator[MarketDataBatch]: ...


def series_key(record: MarketRecord) -> tuple[datetime, str]:
    if isinstance(record, AggTradeRecord):
        return record.event_time, f"{record.native_aggregate_id:020d}"
    if isinstance(record, CandleRecord):
        return record.open_time, ""
    if isinstance(record, FundingRecord):
        return record.funding_time, ""
    if isinstance(record, OpenInterestRecord):
        return record.sample_time, f"{record.resolution_seconds:010d}"
    if isinstance(record, MarketStatisticsRecord):
        return record.start_time, f"{record.duration_code}:{record.feature_schema_version:010d}"
    raise TypeError("unsupported_market_record")


def ensure_strict_order(records: Iterable[MarketRecord]) -> None:
    previous: tuple[datetime, str] | None = None
    for record in records:
        current = series_key(record)
        if previous is not None and current <= previous:
            raise SourceContractError("records_not_strictly_ordered")
        previous = current
```

- [ ] **Step 7: Run contract tests and static checks**

Run:

```bash
uv lock
uv run pytest tests/unit/data/test_contracts.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 8: Commit Task 1**

```bash
git add predictEngine/pyproject.toml predictEngine/uv.lock predictEngine/src predictEngine/tests/unit/data/test_contracts.py
git commit -m "feat(predict-engine): define canonical market data contracts"
```

### Task 2: Implement local Binance archive adapter

**Files:**
- Create: `predictEngine/src/predict_engine/data/sources/archive.py`
- Create: `predictEngine/tests/unit/data/test_archive_source.py`

**Interfaces:**
- Consumes: `InstrumentKey`, `MarketDataBatch`, `AggTradeRecord`, `CoverageState`, `SourceContractError`, `ensure_strict_order()` from Task 1.
- Produces: `ArchiveSpec` and `ArchiveFileSource.iter_batches(spec: ArchiveSpec) -> Iterator[MarketDataBatch]`.

- [ ] **Step 1: Write failing archive tests**

Create `predictEngine/tests/unit/data/test_archive_source.py`:

```python
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from predict_engine.data.contracts import CoverageState, MarketType
from predict_engine.data.errors import SourceContractError
from predict_engine.data.sources.archive import ArchiveFileSource, ArchiveSpec


def write_zip(path: Path, member: str, rows: str) -> None:
    with ZipFile(path, "w", ZIP_DEFLATED) as archive:
        archive.writestr(member, rows)


def spec(path: Path, market_type: MarketType, start: datetime) -> ArchiveSpec:
    return ArchiveSpec(
        path=path,
        exchange="binance",
        market_type=market_type,
        symbol="BTCUSDT",
        period_start=start,
        period_end=start + timedelta(days=1),
        batch_size=1,
    )


@pytest.mark.parametrize(
    ("market_type", "start", "encoded", "expected"),
    [
        (
            MarketType.SPOT,
            datetime(2025, 1, 2, tzinfo=UTC),
            1735776000000000,
            datetime(2025, 1, 2, tzinfo=UTC),
        ),
        (
            MarketType.USD_M_PERPETUAL,
            datetime(2025, 1, 1, tzinfo=UTC),
            1735689600000,
            datetime(2025, 1, 1, tzinfo=UTC),
        ),
    ],
)
def test_archive_timestamp_unit_and_batching(
    tmp_path: Path,
    market_type: MarketType,
    start: datetime,
    encoded: int,
    expected: datetime,
) -> None:
    path = tmp_path / f"BTCUSDT-aggTrades-{start.date().isoformat()}.zip"
    member = path.name.removesuffix(".zip") + ".csv"
    write_zip(path, member, f"1,100.0,2.0,1,2,{encoded},true,true\n")

    batches = list(ArchiveFileSource().iter_batches(spec(path, market_type, start)))

    assert len(batches) == 1
    assert batches[0].records[0].event_time == expected
    assert batches[0].records[0].quote_quantity == Decimal("200.00")
    assert batches[0].coverage is CoverageState.PROVISIONAL


def test_archive_emits_configured_bounded_batches(tmp_path: Path) -> None:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    member = path.name.removesuffix(".zip") + ".csv"
    write_zip(
        path,
        member,
        "1,100,1,1,1,1735776000000000,true\n"
        "2,101,1,2,2,1735776001000000,false\n",
    )

    batches = list(ArchiveFileSource().iter_batches(spec(path, MarketType.SPOT, start)))

    assert [len(batch.records) for batch in batches] == [1, 1]


@pytest.mark.parametrize(
    ("member", "rows", "code"),
    [
        ("../bad.csv", "", "archive_members_invalid"),
        (
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "2,100,1,2,2,1735776000000000,true\n1,100,1,1,1,1735776000000000,true\n",
            "records_not_strictly_ordered",
        ),
        (
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "1,100,1,1,1,1735862400000000,true\n",
            "archive_row_out_of_period",
        ),
    ],
)
def test_archive_rejects_unsafe_unordered_or_out_of_period_data(
    tmp_path: Path, member: str, rows: str, code: str
) -> None:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    write_zip(path, member, rows)

    with pytest.raises(SourceContractError) as caught:
        list(ArchiveFileSource().iter_batches(spec(path, MarketType.SPOT, start)))

    assert caught.value.code == code
```

- [ ] **Step 2: Run tests and confirm RED**

Run:

```bash
uv run pytest tests/unit/data/test_archive_source.py -v
```

Expected: FAIL because `predict_engine.data.sources.archive` does not exist.

- [ ] **Step 3: Implement streaming archive parsing**

Create `predictEngine/src/predict_engine/data/sources/archive.py`:

```python
from __future__ import annotations

import csv
import io
import posixpath
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from itertools import chain
from pathlib import Path
from typing import Annotated
from zipfile import BadZipFile, ZipFile

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from predict_engine.data.contracts import (
    AggTradeRecord,
    CoverageState,
    DataGap,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.data.errors import SourceContractError
from predict_engine.data.sources.base import ensure_strict_order


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp_must_be_timezone_aware")
    return value.astimezone(UTC)


UtcDateTime = Annotated[datetime, AfterValidator(_utc)]


class ArchiveSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    path: Path
    exchange: str = Field(pattern="^binance$")
    market_type: MarketType
    symbol: str = Field(min_length=1)
    period_start: UtcDateTime
    period_end: UtcDateTime
    batch_size: int = Field(default=50_000, gt=0, le=250_000)
    coverage: CoverageState = CoverageState.PROVISIONAL
    gaps: tuple[DataGap, ...] = ()


class ArchiveFileSource:
    def iter_batches(self, source_input: ArchiveSpec) -> Iterator[MarketDataBatch]:
        if source_input.period_start >= source_input.period_end:
            raise SourceContractError("archive_period_invalid")
        records: list[AggTradeRecord] = []
        previous: AggTradeRecord | None = None
        for record in self._iter_records(source_input):
            if previous is not None:
                ensure_strict_order((previous, record))
            previous = record
            records.append(record)
            if len(records) == source_input.batch_size:
                yield self._batch(source_input, records)
                records = []
        if records:
            yield self._batch(source_input, records)

    def _batch(self, spec: ArchiveSpec, records: list[AggTradeRecord]) -> MarketDataBatch:
        return MarketDataBatch(
            input_source=InputSource.ARCHIVE_FILE,
            data_type=DataKind.AGG_TRADE,
            instrument=InstrumentKey(
                exchange=spec.exchange,
                market_type=spec.market_type,
                symbol=spec.symbol,
            ),
            records=tuple(records),
            coverage=spec.coverage,
            gaps=spec.gaps,
            source_cutoff=records[-1].event_time,
            next_cursor=None,
        )

    def _iter_records(self, spec: ArchiveSpec) -> Iterator[AggTradeRecord]:
        expected_zip = spec.path.name
        if not expected_zip.lower().endswith(".zip"):
            raise SourceContractError("archive_extension_invalid")
        expected_csv = expected_zip[:-4] + ".csv"
        try:
            with ZipFile(spec.path) as container:
                members = [item for item in container.infolist() if not item.is_dir()]
                if any(item.external_attr & 0xF000 == 0xA000 for item in members):
                    raise SourceContractError("archive_members_invalid")
                if any(not _safe_path(item.filename) for item in members):
                    raise SourceContractError("archive_members_invalid")
                csv_members = [item for item in members if item.filename.lower().endswith(".csv")]
                if len(csv_members) != 1 or csv_members[0].filename != expected_csv:
                    raise SourceContractError("archive_members_invalid")
                member = csv_members[0]
                if member.flag_bits & 0x1:
                    raise SourceContractError("archive_encrypted")
                with container.open(member, "r") as binary:
                    with io.TextIOWrapper(binary, encoding="utf-8", newline="") as text:
                        reader = csv.reader(text)
                        first = next(reader, None)
                        if first is None:
                            return
                        header = {value.strip().lower() for value in first}
                        rows = reader if "price" in header else chain((first,), reader)
                        for row in rows:
                            yield _parse_row(row, spec)
        except SourceContractError:
            raise
        except FileNotFoundError:
            raise SourceContractError("archive_not_found") from None
        except BadZipFile:
            raise SourceContractError("archive_zip_invalid") from None
        except (
            csv.Error,
            UnicodeError,
            InvalidOperation,
            ValueError,
            IndexError,
            OverflowError,
            OSError,
        ):
            raise SourceContractError("archive_row_invalid") from None


def _safe_path(name: str) -> bool:
    return (
        bool(name)
        and not name.startswith("/")
        and posixpath.normpath(name) == name
        and "\\" not in name
    )


def _parse_row(row: list[str], spec: ArchiveSpec) -> AggTradeRecord:
    if len(row) < 7:
        raise SourceContractError("archive_row_invalid")
    values = [value.strip() for value in row]
    event_time = _archive_time(int(values[5]), spec)
    if not spec.period_start <= event_time < spec.period_end:
        raise SourceContractError("archive_row_out_of_period")
    price = Decimal(values[1])
    quantity = Decimal(values[2])
    return AggTradeRecord(
        event_time=event_time,
        native_aggregate_id=int(values[0]),
        first_native_trade_id=int(values[3]) if values[3] else None,
        last_native_trade_id=int(values[4]) if values[4] else None,
        price=price,
        quantity=quantity,
        quote_quantity=price * quantity,
        buyer_is_maker=_bool(values[6]),
        native_source="binance_agg_trade_archive",
        received_time=None,
    )


def _archive_time(value: int, spec: ArchiveSpec) -> datetime:
    uses_microseconds = (
        spec.market_type is MarketType.SPOT
        and spec.period_start >= datetime(2025, 1, 1, tzinfo=UTC)
    )
    divisor = 1_000_000 if uses_microseconds else 1_000
    seconds, remainder = divmod(value, divisor)
    microseconds = remainder if divisor == 1_000_000 else remainder * 1_000
    return datetime.fromtimestamp(seconds, tz=UTC) + timedelta(microseconds=microseconds)


def _bool(value: str) -> bool:
    if value.lower() == "true":
        return True
    if value.lower() == "false":
        return False
    raise ValueError("invalid_bool")
```

- [ ] **Step 4: Run archive tests and all Task 1 tests**

Run:

```bash
uv run pytest tests/unit/data/test_archive_source.py tests/unit/data/test_contracts.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit Task 2**

```bash
git add predictEngine/src/predict_engine/data/sources/archive.py predictEngine/tests/unit/data/test_archive_source.py
git commit -m "feat(predict-engine): ingest local Binance aggTrade archives"
```

### Task 3: Implement transport-neutral Historian service adapter

**Files:**
- Create: `predictEngine/src/predict_engine/data/sources/historian.py`
- Create: `predictEngine/tests/unit/data/test_historian_source.py`

**Interfaces:**
- Consumes: canonical contracts and ordering helper from Task 1.
- Produces: `HistorianServiceSource.iter_batches(payload: Mapping[str, object]) -> Iterator[MarketDataBatch]`. Một payload tạo đúng một batch; pagination do external orchestrator thực hiện bằng `next_cursor`.

- [ ] **Step 1: Write failing Historian adapter tests**

Create `predictEngine/tests/unit/data/test_historian_source.py`:

```python
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from predict_engine.data.contracts import (
    CandleRecord,
    CoverageState,
    DataKind,
    InputSource,
    MarketStatisticsRecord,
)
from predict_engine.data.errors import SourceContractError
from predict_engine.data.sources.historian import HistorianServiceSource


def envelope(data_type: str, rows: list[dict[str, object]]) -> dict[str, object]:
    return {
        "data_type": data_type,
        "instrument": {
            "exchange": "binance",
            "market_type": "usd_m_perpetual",
            "symbol": "BTCUSDT",
        },
        "rows": rows,
        "coverage": "partial",
        "gaps": [
            {
                "start": "2026-01-01T00:01:00Z",
                "end": "2026-01-01T00:02:00Z",
                "reason": "known_ingestion_gap",
                "gap_id": "gap-1",
            }
        ],
        "source_cutoff": "2026-01-01T00:03:00Z",
        "next_cursor": "signed-cursor",
    }


def test_normalizes_closed_candle_and_preserves_partial_gap() -> None:
    payload = envelope(
        "candle",
        [
            {
                "interval_seconds": 60,
                "open_time": "2026-01-01T00:00:00Z",
                "close_time": "2026-01-01T00:01:00Z",
                "open": "100",
                "high": "102",
                "low": "99",
                "close": "101",
                "base_volume": "12",
                "quote_volume": "1212",
                "trade_count": 4,
                "taker_buy_base_volume": "7",
                "taker_buy_quote_volume": "707",
                "is_closed": True,
                "source": "exchange_rest",
                "received_time": "2026-01-01T00:01:01Z",
            }
        ],
    )

    batch = next(HistorianServiceSource().iter_batches(payload))

    assert batch.input_source is InputSource.HISTORIAN_SERVICE
    assert batch.data_type is DataKind.CANDLE
    assert batch.coverage is CoverageState.PARTIAL
    assert batch.gaps[0].gap_id == "gap-1"
    assert batch.next_cursor == "signed-cursor"
    assert isinstance(batch.records[0], CandleRecord)
    assert batch.records[0].close == Decimal("101")


def test_normalizes_final_market_statistics_without_flattening_namespaces() -> None:
    payload = envelope(
        "market_statistics",
        [
            {
                "duration_code": "PT1M",
                "start_time": "2026-01-01T00:00:00Z",
                "end_time": "2026-01-01T00:01:00Z",
                "feature_schema_version": 1,
                "source_cutoff": "2026-01-01T00:00:59Z",
                "computed_at": "2026-01-01T00:01:02Z",
                "is_final": True,
                "features": {"trades": {"vwap": "100.5"}},
                "coverage": {"trades": {"state": "verified", "complete": False}},
            }
        ],
    )

    batch = next(HistorianServiceSource().iter_batches(payload))
    record = batch.records[0]

    assert isinstance(record, MarketStatisticsRecord)
    assert record.features == {"trades": {"vwap": "100.5"}}
    assert record.native_coverage["trades"]["complete"] is False


def test_rejects_record_kind_mismatch_and_unordered_rows() -> None:
    mismatch = envelope("funding", [{"open_time": "2026-01-01T00:00:00Z"}])
    with pytest.raises(SourceContractError) as caught:
        list(HistorianServiceSource().iter_batches(mismatch))
    assert caught.value.code == "historian_payload_invalid"

    unordered = envelope(
        "open_interest",
        [
            {
                "resolution_seconds": 300,
                "sample_time": "2026-01-01T00:05:00Z",
                "open_interest": "11",
                "open_interest_value": None,
                "source": "historical_rest",
                "received_time": "2026-01-01T00:05:01Z",
            },
            {
                "resolution_seconds": 300,
                "sample_time": "2026-01-01T00:00:00Z",
                "open_interest": "10",
                "open_interest_value": None,
                "source": "historical_rest",
                "received_time": "2026-01-01T00:00:01Z",
            },
        ],
    )
    with pytest.raises(SourceContractError) as caught:
        list(HistorianServiceSource().iter_batches(unordered))
    assert caught.value.code == "records_not_strictly_ordered"


def test_missing_coverage_with_no_rows_is_still_a_valid_batch() -> None:
    payload = envelope("candle", [])
    payload["coverage"] = "missing"

    batch = next(HistorianServiceSource().iter_batches(payload))

    assert batch.records == ()
    assert batch.coverage is CoverageState.MISSING
    assert batch.gaps[0].reason == "known_ingestion_gap"
```

- [ ] **Step 2: Run tests and confirm RED**

Run:

```bash
uv run pytest tests/unit/data/test_historian_source.py -v
```

Expected: FAIL because `predict_engine.data.sources.historian` does not exist.

- [ ] **Step 3: Implement all Historian row mappings**

Create `predictEngine/src/predict_engine/data/sources/historian.py`:

```python
from collections.abc import Callable, Iterator, Mapping
from typing import Any

from pydantic import TypeAdapter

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
from predict_engine.data.sources.base import ensure_strict_order


_INSTRUMENT = TypeAdapter(InstrumentKey)
_GAPS = TypeAdapter(tuple[DataGap, ...])
_UTC = TypeAdapter(UtcDateTime)
_DATA_KIND = TypeAdapter(DataKind)
_COVERAGE = TypeAdapter(CoverageState)


def _agg_trade(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    values["native_source"] = values.pop("source")
    return AggTradeRecord.model_validate(values)


def _candle(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    values["native_source"] = values.pop("source")
    return CandleRecord.model_validate(values)


def _funding(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    values["native_source"] = values.pop("source")
    return FundingRecord.model_validate(values)


def _open_interest(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    values["native_source"] = values.pop("source")
    return OpenInterestRecord.model_validate(values)


def _market_statistics(row: Mapping[str, Any]) -> MarketRecord:
    values = dict(row)
    values["native_coverage"] = values.pop("coverage")
    return MarketStatisticsRecord.model_validate(values)


_MAPPERS: dict[DataKind, Callable[[Mapping[str, Any]], MarketRecord]] = {
    DataKind.AGG_TRADE: _agg_trade,
    DataKind.CANDLE: _candle,
    DataKind.FUNDING: _funding,
    DataKind.OPEN_INTEREST: _open_interest,
    DataKind.MARKET_STATISTICS: _market_statistics,
}


class HistorianServiceSource:
    def iter_batches(self, source_input: Mapping[str, object]) -> Iterator[MarketDataBatch]:
        try:
            data_type = _DATA_KIND.validate_python(source_input["data_type"])
            instrument = _INSTRUMENT.validate_python(source_input["instrument"])
            raw_rows = source_input["rows"]
            if not isinstance(raw_rows, list):
                raise TypeError("rows_must_be_list")
            records = tuple(
                _MAPPERS[data_type](row) for row in raw_rows if isinstance(row, Mapping)
            )
            if len(records) != len(raw_rows):
                raise TypeError("row_must_be_mapping")
            ensure_strict_order(records)
            coverage = _COVERAGE.validate_python(source_input["coverage"])
            gaps = _GAPS.validate_python(source_input.get("gaps", ()))
            raw_cutoff = source_input.get("source_cutoff")
            cutoff = None if raw_cutoff is None else _UTC.validate_python(raw_cutoff)
            raw_cursor = source_input.get("next_cursor")
            if raw_cursor is not None and not isinstance(raw_cursor, str):
                raise TypeError("cursor_must_be_string")
        except SourceContractError:
            raise
        except (KeyError, TypeError, ValueError):
            raise SourceContractError("historian_payload_invalid") from None

        yield MarketDataBatch(
            input_source=InputSource.HISTORIAN_SERVICE,
            data_type=data_type,
            instrument=instrument,
            records=records,
            coverage=coverage,
            gaps=gaps,
            source_cutoff=cutoff,
            next_cursor=raw_cursor,
        )
```

- [ ] **Step 4: Add one table-driven test covering aggTrade, funding and OI mappings**

Append to `predictEngine/tests/unit/data/test_historian_source.py`:

```python
@pytest.mark.parametrize(
    ("data_type", "row", "expected_time_field"),
    [
        (
            "agg_trade",
            {
                "event_time": "2026-01-01T00:00:00Z",
                "native_aggregate_id": 1,
                "first_native_trade_id": 1,
                "last_native_trade_id": 1,
                "price": "100",
                "quantity": "2",
                "quote_quantity": "200",
                "buyer_is_maker": True,
                "source": "websocket",
                "received_time": "2026-01-01T00:00:00.100Z",
            },
            "event_time",
        ),
        (
            "funding",
            {
                "funding_time": "2026-01-01T00:00:00Z",
                "funding_rate": "0.0001",
                "mark_price": "100",
                "index_price": None,
                "funding_interval_minutes": 480,
                "source": "funding_rate_rest",
                "received_time": "2026-01-01T00:00:01Z",
            },
            "funding_time",
        ),
        (
            "open_interest",
            {
                "resolution_seconds": 300,
                "sample_time": "2026-01-01T00:00:00Z",
                "open_interest": "10",
                "open_interest_value": "1000",
                "source": "historical_rest",
                "received_time": "2026-01-01T00:00:01Z",
            },
            "sample_time",
        ),
    ],
)
def test_maps_remaining_historian_record_types(
    data_type: str, row: dict[str, object], expected_time_field: str
) -> None:
    batch = next(HistorianServiceSource().iter_batches(envelope(data_type, [row])))
    value = getattr(batch.records[0], expected_time_field)
    assert value.tzinfo is UTC
```

- [ ] **Step 5: Run Historian adapter tests and static checks**

Run:

```bash
uv run pytest tests/unit/data/test_historian_source.py -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`.

- [ ] **Step 6: Commit Task 3**

```bash
git add predictEngine/src/predict_engine/data/sources/historian.py predictEngine/tests/unit/data/test_historian_source.py
git commit -m "feat(predict-engine): normalize Historian service payloads"
```

### Task 4: Prove source conformance and gap preservation

**Files:**
- Create: `predictEngine/tests/integration/test_source_conformance.py`

**Interfaces:**
- Consumes: `ArchiveFileSource`, `ArchiveSpec` and `HistorianServiceSource` from Tasks 2–3.
- Produces: Integration evidence that equivalent aggTrade observations share semantic values while retaining different `input_source` metadata.

- [ ] **Step 1: Write cross-source conformance test**

Create `predictEngine/tests/integration/test_source_conformance.py`:

```python
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from predict_engine.data.contracts import InputSource, MarketType
from predict_engine.data.sources.archive import ArchiveFileSource, ArchiveSpec
from predict_engine.data.sources.historian import HistorianServiceSource


def test_archive_and_historian_produce_same_trade_semantics(tmp_path: Path) -> None:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    with ZipFile(path, "w", ZIP_DEFLATED) as archive:
        archive.writestr(
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "1,100.0,2.0,1,2,1735776000000000,true,true\n",
        )
    archive_batch = next(
        ArchiveFileSource().iter_batches(
            ArchiveSpec(
                path=path,
                exchange="binance",
                market_type=MarketType.SPOT,
                symbol="BTCUSDT",
                period_start=start,
                period_end=start + timedelta(days=1),
                batch_size=10,
            )
        )
    )
    historian_batch = next(
        HistorianServiceSource().iter_batches(
            {
                "data_type": "agg_trade",
                "instrument": {
                    "exchange": "binance",
                    "market_type": "spot",
                    "symbol": "BTCUSDT",
                },
                "rows": [
                    {
                        "event_time": "2025-01-02T00:00:00Z",
                        "native_aggregate_id": 1,
                        "first_native_trade_id": 1,
                        "last_native_trade_id": 2,
                        "price": "100.0",
                        "quantity": "2.0",
                        "quote_quantity": "200.00",
                        "buyer_is_maker": True,
                        "source": "rest_repair",
                        "received_time": "2025-01-02T00:00:01Z",
                    }
                ],
                "coverage": "partial",
                "gaps": [
                    {
                        "start": "2025-01-02T00:01:00Z",
                        "end": "2025-01-02T00:02:00Z",
                        "reason": "known_ingestion_gap",
                        "gap_id": "gap-7",
                    }
                ],
                "source_cutoff": "2025-01-02T00:00:00Z",
                "next_cursor": None,
            }
        )
    )

    archive_trade = archive_batch.records[0]
    historian_trade = historian_batch.records[0]
    assert archive_batch.input_source is InputSource.ARCHIVE_FILE
    assert historian_batch.input_source is InputSource.HISTORIAN_SERVICE
    assert archive_trade.event_time == historian_trade.event_time
    assert archive_trade.native_aggregate_id == historian_trade.native_aggregate_id
    assert archive_trade.price == historian_trade.price
    assert archive_trade.quantity == historian_trade.quantity
    assert archive_trade.quote_quantity == historian_trade.quote_quantity
    assert archive_trade.buyer_is_maker == historian_trade.buyer_is_maker
    assert historian_batch.gaps[0].gap_id == "gap-7"
```

- [ ] **Step 2: Run integration test**

Run:

```bash
uv run pytest tests/integration/test_source_conformance.py -v
```

Expected: PASS.

- [ ] **Step 3: Run the complete Phase 1 test suite**

Run:

```bash
uv run pytest -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`, with no skipped Phase 1 tests.

- [ ] **Step 4: Commit Task 4**

```bash
git add predictEngine/tests/integration/test_source_conformance.py
git commit -m "test(predict-engine): verify source contract conformance"
```

### Task 5: Publish the Phase 1 public API and usage documentation

**Files:**
- Create: `predictEngine/src/predict_engine/data/__init__.py`
- Create: `predictEngine/src/predict_engine/data/sources/__init__.py`
- Create: `predictEngine/README.md`
- Create: `predictEngine/tests/unit/data/test_public_api.py`

**Interfaces:**
- Consumes: all Phase 1 contracts and adapters.
- Produces: stable imports from `predict_engine.data` and `predict_engine.data.sources`; usage examples that make caller-owned orchestration explicit.

- [ ] **Step 1: Write failing public API test**

Create `predictEngine/tests/unit/data/test_public_api.py`:

```python
from predict_engine.data import MarketDataBatch
from predict_engine.data.sources import ArchiveFileSource, ArchiveSpec, HistorianServiceSource


def test_phase_one_public_api_is_importable() -> None:
    assert MarketDataBatch.__name__ == "MarketDataBatch"
    assert ArchiveFileSource.__name__ == "ArchiveFileSource"
    assert ArchiveSpec.__name__ == "ArchiveSpec"
    assert HistorianServiceSource.__name__ == "HistorianServiceSource"
```

- [ ] **Step 2: Run test and confirm RED**

Run:

```bash
uv run pytest tests/unit/data/test_public_api.py -v
```

Expected: FAIL because public package exports do not exist.

- [ ] **Step 3: Add explicit public exports**

Create `predictEngine/src/predict_engine/data/__init__.py`:

```python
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
    MarketStatisticsRecord,
    MarketType,
    OpenInterestRecord,
)

__all__ = [
    "AggTradeRecord",
    "CandleRecord",
    "CoverageState",
    "DataGap",
    "DataKind",
    "FundingRecord",
    "InputSource",
    "InstrumentKey",
    "MarketDataBatch",
    "MarketStatisticsRecord",
    "MarketType",
    "OpenInterestRecord",
]
```

Create `predictEngine/src/predict_engine/data/sources/__init__.py`:

```python
from predict_engine.data.sources.archive import ArchiveFileSource, ArchiveSpec
from predict_engine.data.sources.historian import HistorianServiceSource

__all__ = ["ArchiveFileSource", "ArchiveSpec", "HistorianServiceSource"]
```

- [ ] **Step 4: Document the two caller-owned input flows**

Create `predictEngine/README.md` with these exact sections and examples:

````markdown
# predictEngine

`predictEngine` là subsystem input-driven. Caller bên ngoài chọn một trong hai nguồn dữ liệu
và truyền input vào adapter; engine không tự tải archive, không polling Historian và không đọc
database của Historian.

## Archive file flow

```python
from datetime import UTC, datetime, timedelta
from pathlib import Path

from predict_engine.data import MarketType
from predict_engine.data.sources import ArchiveFileSource, ArchiveSpec

start = datetime(2025, 1, 2, tzinfo=UTC)
batches = ArchiveFileSource().iter_batches(
    ArchiveSpec(
        path=Path("BTCUSDT-aggTrades-2025-01-02.zip"),
        exchange="binance",
        market_type=MarketType.SPOT,
        symbol="BTCUSDT",
        period_start=start,
        period_end=start + timedelta(days=1),
    )
)
```

## Historian service flow

External orchestrator materialize payload theo interface do predictEngine công bố rồi truyền
payload đó vào adapter:

```python
from predict_engine.data.sources import HistorianServiceSource


def normalize_historian_payload(payload: dict[str, object]):
    return HistorianServiceSource().iter_batches(payload)
```

Payload phải chứa `data_type`, `instrument`, `rows`, `coverage`, `gaps`, `source_cutoff` và
`next_cursor`. Supported `data_type`: `agg_trade`, `candle`, `funding`, `open_interest`,
`market_statistics`.

## Boundary

- Không có HTTP/MCP client trong package data source.
- Không có direct database query.
- Không có downloader.
- Không có feature engineering hoặc prediction trong Phase 1.
````

- [ ] **Step 5: Run complete verification**

Run from `predictEngine/`:

```bash
uv run pytest -v
uv run ruff check src tests
uv run mypy src
```

Expected: all commands exit `0`; public API test passes.

- [ ] **Step 6: Commit Task 5**

```bash
git add predictEngine/README.md predictEngine/src/predict_engine/data/__init__.py predictEngine/src/predict_engine/data/sources/__init__.py predictEngine/tests/unit/data/test_public_api.py
git commit -m "docs(predict-engine): publish phase one data source API"
```

## Phase 1 Acceptance Checklist

- [ ] `ArchiveFileSource` streams local Binance aggTrade ZIPs in bounded batches.
- [ ] Spot archive timestamp switch at `2025-01-01` and USD-M milliseconds are covered by tests.
- [ ] Unsafe/malformed/out-of-period/unordered archives fail with stable codes.
- [ ] `HistorianServiceSource` normalizes all five target data types without network I/O.
- [ ] Partial/sparse coverage and known gaps survive normalization.
- [ ] Both sources produce the same semantic aggTrade fields for equivalent observations.
- [ ] Direct DB, HTTP/MCP client, downloader, feature and prediction dependencies are absent.
- [ ] `pytest`, Ruff and mypy strict all pass from `predictEngine/`.
