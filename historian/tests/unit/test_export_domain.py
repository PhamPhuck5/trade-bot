from dataclasses import replace
from datetime import UTC, datetime

import pytest

from historian.domain.errors import ValidationError
from historian.domain.exports import (
    CandleExportSelection,
    ExportCapabilities,
    ExportDataType,
    ExportProgress,
    ExportStage,
    FundingExportSelection,
    OpenInterestExportSelection,
    StatisticsExportSelection,
    TrainingExportRequest,
    TrainingSplit,
    decode_export_progress,
    decode_export_request,
    encode_export_progress,
    encode_export_request,
    parse_export_request,
    validate_export_request,
)
from historian.domain.market import MarketType
from historian.domain.query import MarketKey
from historian.domain.statistics import DurationCode


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


@pytest.fixture
def capabilities() -> ExportCapabilities:
    return ExportCapabilities(
        candle_intervals_seconds=frozenset({60}),
        open_interest_resolutions_seconds=frozenset({60, 300}),
        statistics_durations=frozenset(DurationCode),
        statistics_schema_versions=frozenset({1}),
        max_selections=100,
    )


@pytest.fixture
def valid_request() -> TrainingExportRequest:
    spot = MarketKey(" Binance ", MarketType.SPOT, " btcusdt ")
    return TrainingExportRequest(
        version=1,
        start=utc("2024-01-01T00:00:00Z"),
        end=utc("2025-01-01T00:00:00Z"),
        selections=(CandleExportSelection(ExportDataType.CANDLES, spot, 60),),
    )


def test_mixed_request_is_normalized_without_reordering(
    capabilities: ExportCapabilities,
) -> None:
    body = {
        "version": 1,
        "start": "2024-01-01T00:00:00Z",
        "end": "2025-01-01T00:00:00Z",
        "selections": [
            {
                "data_type": "market_statistics",
                "instrument": {
                    "exchange": " Binance ",
                    "market_type": "spot",
                    "symbol": " btcusdt ",
                },
                "duration_code": "P1D",
                "feature_schema_version": 1,
            },
            {
                "data_type": "open_interest",
                "instrument": {
                    "exchange": "binance",
                    "market_type": "usd_m_perpetual",
                    "symbol": "ethusdt",
                },
                "resolution_seconds": 300,
            },
        ],
        "splits": [],
    }

    request = parse_export_request(body, capabilities)

    assert [selection.data_type for selection in request.selections] == [
        ExportDataType.MARKET_STATISTICS,
        ExportDataType.OPEN_INTEREST,
    ]
    assert request.selections[0].instrument == MarketKey("binance", MarketType.SPOT, "BTCUSDT")


@pytest.mark.parametrize("selections", [[], [{"data_type": "trades"}]])
def test_empty_and_raw_trade_selections_are_rejected(
    capabilities: ExportCapabilities, selections: list[dict[str, object]]
) -> None:
    body = {
        "version": 1,
        "start": "2024-01-01T00:00:00Z",
        "end": "2025-01-01T00:00:00Z",
        "selections": selections,
        "splits": [],
    }
    with pytest.raises(ValidationError, match="invalid_request"):
        parse_export_request(body, capabilities)


def test_exact_duplicate_selection_is_rejected(
    valid_request: TrainingExportRequest, capabilities: ExportCapabilities
) -> None:
    duplicate = replace(valid_request, selections=(valid_request.selections[0],) * 2)
    with pytest.raises(ValidationError, match="invalid_request") as caught:
        validate_export_request(duplicate, capabilities)
    assert caught.value.details == {"reason": "export_selection_duplicate"}


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (datetime(2024, 1, 1), utc("2025-01-01T00:00:00Z")),
        (utc("2024-01-01T00:00:00Z"), utc("2024-01-01T00:00:00Z")),
        (utc("2025-01-01T00:00:00Z"), utc("2024-01-01T00:00:00Z")),
    ],
)
def test_request_range_must_be_aware_and_increasing(
    valid_request: TrainingExportRequest,
    capabilities: ExportCapabilities,
    start: datetime,
    end: datetime,
) -> None:
    with pytest.raises(ValidationError):
        validate_export_request(replace(valid_request, start=start, end=end), capabilities)


def test_future_range_is_valid_without_wall_clock_dependency(
    valid_request: TrainingExportRequest, capabilities: ExportCapabilities
) -> None:
    request = replace(
        valid_request,
        start=datetime(2098, 1, 1, tzinfo=UTC),
        end=datetime(2099, 1, 1, tzinfo=UTC),
    )
    assert validate_export_request(request, capabilities) == request


@pytest.mark.parametrize(
    "selection",
    [
        FundingExportSelection(
            ExportDataType.FUNDING,
            MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
        ),
        OpenInterestExportSelection(
            ExportDataType.OPEN_INTEREST,
            MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
            60,
        ),
    ],
)
def test_derivative_only_selections_reject_spot(
    valid_request: TrainingExportRequest,
    capabilities: ExportCapabilities,
    selection: object,
) -> None:
    with pytest.raises(ValidationError):
        validate_export_request(replace(valid_request, selections=(selection,)), capabilities)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "selection",
    [
        CandleExportSelection(
            ExportDataType.CANDLES,
            MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
            300,
        ),
        OpenInterestExportSelection(
            ExportDataType.OPEN_INTEREST,
            MarketKey("binance", MarketType.USD_M_PERPETUAL, "BTCUSDT"),
            900,
        ),
        StatisticsExportSelection(
            ExportDataType.MARKET_STATISTICS,
            MarketKey("binance", MarketType.SPOT, "BTCUSDT"),
            DurationCode.PT1M,
            2,
        ),
    ],
)
def test_selection_capabilities_are_exact(
    valid_request: TrainingExportRequest,
    capabilities: ExportCapabilities,
    selection: object,
) -> None:
    with pytest.raises(ValidationError):
        validate_export_request(replace(valid_request, selections=(selection,)), capabilities)  # type: ignore[arg-type]


def test_selection_count_is_bounded(
    valid_request: TrainingExportRequest, capabilities: ExportCapabilities
) -> None:
    selections = tuple(
        CandleExportSelection(
            ExportDataType.CANDLES,
            MarketKey("binance", MarketType.SPOT, f"S{i}"),
            60,
        )
        for i in range(101)
    )
    with pytest.raises(ValidationError):
        validate_export_request(replace(valid_request, selections=selections), capabilities)


def test_splits_accept_ordered_contiguous_prefixes(
    valid_request: TrainingExportRequest, capabilities: ExportCapabilities
) -> None:
    october = utc("2024-10-01T00:00:00Z")
    december = utc("2024-12-01T00:00:00Z")
    requests = (
        valid_request,
        replace(
            valid_request,
            splits=(TrainingSplit("train", valid_request.start, valid_request.end),),
        ),
        replace(
            valid_request,
            splits=(
                TrainingSplit("train", valid_request.start, october),
                TrainingSplit("validation", october, valid_request.end),
            ),
        ),
        replace(
            valid_request,
            splits=(
                TrainingSplit("train", valid_request.start, october),
                TrainingSplit("validation", october, december),
                TrainingSplit("test", december, valid_request.end),
            ),
        ),
    )
    assert all(validate_export_request(item, capabilities) == item for item in requests)


@pytest.mark.parametrize(
    "splits",
    [
        (TrainingSplit("validation", utc("2024-01-01T00:00:00Z"), utc("2025-01-01T00:00:00Z")),),
        (
            TrainingSplit("train", utc("2024-01-01T00:00:00Z"), utc("2024-07-01T00:00:00Z")),
            TrainingSplit("train", utc("2024-07-01T00:00:00Z"), utc("2025-01-01T00:00:00Z")),
        ),
        (
            TrainingSplit("train", utc("2024-02-01T00:00:00Z"), utc("2024-07-01T00:00:00Z")),
            TrainingSplit("validation", utc("2024-07-01T00:00:00Z"), utc("2025-01-01T00:00:00Z")),
        ),
        (
            TrainingSplit("train", utc("2024-01-01T00:00:00Z"), utc("2024-07-01T00:00:00Z")),
            TrainingSplit("validation", utc("2024-08-01T00:00:00Z"), utc("2025-01-01T00:00:00Z")),
        ),
        (
            TrainingSplit("train", utc("2024-01-01T00:00:00Z"), utc("2024-08-01T00:00:00Z")),
            TrainingSplit("validation", utc("2024-07-01T00:00:00Z"), utc("2025-01-01T00:00:00Z")),
        ),
    ],
)
def test_splits_reject_wrong_order_coverage_gap_and_overlap(
    valid_request: TrainingExportRequest,
    capabilities: ExportCapabilities,
    splits: tuple[TrainingSplit, ...],
) -> None:
    with pytest.raises(ValidationError):
        validate_export_request(replace(valid_request, splits=splits), capabilities)


def test_request_and_progress_codecs_are_canonical_and_round_trip(
    valid_request: TrainingExportRequest, capabilities: ExportCapabilities
) -> None:
    progress = ExportProgress(1, ExportStage.WRITING, 2, 1, 3, 42)

    request_json = encode_export_request(valid_request)
    progress_json = encode_export_progress(progress)

    assert '"start":"2024-01-01T00:00:00.000000Z"' in request_json
    assert request_json == encode_export_request(valid_request)
    assert decode_export_request(request_json, capabilities) == valid_request
    assert decode_export_progress(progress_json) == progress
