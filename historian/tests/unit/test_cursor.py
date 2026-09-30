"""Public query command and opaque cursor contract."""

import base64
import hashlib
import hmac
import json
from collections.abc import Callable
from dataclasses import FrozenInstanceError, replace
from datetime import datetime

import pytest

from historian.domain.errors import (
    DatabaseUnavailable,
    InvalidCursorError,
    RangeLimitError,
    UnsupportedDurationError,
    UnsupportedIntervalError,
    UnsupportedResolutionError,
    UnsupportedSchemaVersionError,
    ValidationError,
)
from historian.domain.market import FeedType, MarketType
from historian.domain.query import (
    CandleQuery,
    CursorState,
    GapsQuery,
    InstrumentListQuery,
    LatestPricesQuery,
    MarketKey,
    OpenInterestQuery,
    PageSpec,
    SeriesQuery,
    StatisticsQuery,
    TimeRange,
)
from historian.domain.statistics import DurationCode
from historian.services.cursors import CursorCodec, encode_cursor_time, query_fingerprint


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


START = utc("2026-09-10T00:00:00Z")
END = utc("2026-09-11T00:00:00Z")
KEY = MarketKey("binance", MarketType.SPOT, "BTCUSDT")


def test_validation_normalizes_identity_and_preserves_unaligned_range() -> None:
    start = utc("2026-09-10T00:00:00.000123Z")
    end = utc("2026-09-10T00:01:00.000456Z")
    query = SeriesQuery(
        MarketKey(" Binance ", MarketType.SPOT, " btcusdt "), TimeRange(start, end), PageSpec()
    )
    assert query.key == KEY
    assert query.time_range == TimeRange(start, end)
    with pytest.raises(FrozenInstanceError):
        query.page = PageSpec(limit=4)  # type: ignore[misc]


@pytest.mark.parametrize("value", ["", "   "])
def test_validation_rejects_empty_exchange(value: str) -> None:
    with pytest.raises(ValidationError, match="invalid_request"):
        MarketKey(value, MarketType.SPOT, "BTCUSDT")


@pytest.mark.parametrize("start,end", [(datetime(2026, 9, 10), END), (START, START), (END, START)])
def test_validation_rejects_naive_or_nonincreasing_range(start: datetime, end: datetime) -> None:
    with pytest.raises(ValidationError, match="invalid_request"):
        TimeRange(start, end)


@pytest.mark.parametrize("limit", [0, 5001])
def test_validation_rejects_out_of_bounds_page_limit(limit: int) -> None:
    with pytest.raises(RangeLimitError, match="range_limit"):
        PageSpec(limit=limit)


def test_validation_limits_latest_symbols_and_rejects_duplicates() -> None:
    with pytest.raises(RangeLimitError, match="range_limit"):
        LatestPricesQuery("binance", MarketType.SPOT, tuple(f"S{i}" for i in range(101)))
    with pytest.raises(ValidationError, match="invalid_request"):
        LatestPricesQuery("binance", MarketType.SPOT, ("btcusdt", "BTCUSDT"))


@pytest.mark.parametrize(
    "build",
    (
        lambda: MarketKey("binance", MarketType.SPOT, "BTCUSDT,ETHUSDT"),
        lambda: LatestPricesQuery("binance", MarketType.SPOT, ("BTCUSDT", "ETHUSDT,SOLUSDT")),
        lambda: InstrumentListQuery(symbols=("BTCUSDT,ETHUSDT",)),
    ),
)
def test_validation_rejects_comma_encoded_symbol_lists(build: Callable[[], object]) -> None:
    with pytest.raises(ValidationError, match="invalid_request"):
        build()


@pytest.mark.parametrize("kind", ["interval", "resolution", "schema"])
def test_validation_rejects_nonpositive_capability(kind: str) -> None:
    kwargs = {"key": KEY, "time_range": TimeRange(START, END), "page": PageSpec()}
    with pytest.raises(ValidationError, match="invalid_request"):
        if kind == "interval":
            CandleQuery(**kwargs, interval_seconds=0)
        elif kind == "resolution":
            OpenInterestQuery(**kwargs, resolution_seconds=0)
        else:
            StatisticsQuery(**kwargs, duration_code=DurationCode.PT1M, feature_schema_version=0)


def test_validation_filter_lists_are_sorted_and_deduplicated() -> None:
    instruments = InstrumentListQuery(symbols=("ethusdt", "BTCUSDT", "btcusdt"))
    gaps = GapsQuery(
        KEY, TimeRange(START, END), PageSpec(), (FeedType.FUNDING, FeedType.CANDLE, FeedType.CANDLE)
    )
    assert instruments.symbols == ("BTCUSDT", "ETHUSDT")
    assert gaps.feed_types == (FeedType.CANDLE, FeedType.FUNDING)


@pytest.fixture
def state() -> CursorState:
    return CursorState(1, "a" * 64, END, START, START, ("2026-09-10T12:00:00.000000Z", "123"))


@pytest.fixture
def codec() -> CursorCodec:
    return CursorCodec(b"test-secret")


def decode(codec: CursorCodec, token: str, state: CursorState) -> CursorState:
    return codec.decode(
        token,
        expected_fingerprint=state.query_fingerprint,
        tuple_schema=("time", "int"),
        last_time_bounds=TimeRange(START, END),
    )


def signed(raw_payload: bytes) -> str:
    signature = hmac.digest(b"test-secret", b"historian-cursor-v1\0" + raw_payload, hashlib.sha256)
    return (
        base64.urlsafe_b64encode(raw_payload).decode().rstrip("=")
        + "."
        + base64.urlsafe_b64encode(signature).decode().rstrip("=")
    )


def signed_state(codec: CursorCodec, state: CursorState, **changes: object) -> str:
    payload = base64.urlsafe_b64decode(codec.encode(state).split(".")[0] + "==")
    document = json.loads(payload)
    document.update(changes)
    return signed(json.dumps(document, sort_keys=True, separators=(",", ":")).encode())


def test_cursor_is_deterministic_padding_free_and_bound_to_query(
    codec: CursorCodec, state: CursorState
) -> None:
    token = codec.encode(state)
    assert token == codec.encode(state)
    assert "=" not in token
    assert decode(codec, token, state) == state
    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        codec.decode(
            token,
            expected_fingerprint="b" * 64,
            tuple_schema=("time", "int"),
            last_time_bounds=TimeRange(START, END),
        )


def test_candle_cursor_fingerprint_is_bound_to_requested_interval(
    codec: CursorCodec,
) -> None:
    fingerprint_300 = query_fingerprint(
        "candles",
        {"instrument_id": 7, "interval_seconds": 300, "sort": "open_time_asc"},
    )
    fingerprint_900 = query_fingerprint(
        "candles",
        {"instrument_id": 7, "interval_seconds": 900, "sort": "open_time_asc"},
    )
    cursor = codec.encode(
        CursorState(
            1,
            fingerprint_300,
            END,
            START,
            START,
            (encode_cursor_time(START),),
        )
    )

    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        codec.decode(
            cursor,
            expected_fingerprint=fingerprint_900,
            tuple_schema=("time",),
            last_time_bounds=TimeRange(START, END),
        )


def test_cursor_payload_is_canonical_and_uses_six_digit_utc(
    codec: CursorCodec, state: CursorState
) -> None:
    payload = base64.urlsafe_b64decode(codec.encode(state).split(".")[0] + "==")
    assert (
        payload
        == (
            b'{"c":"2026-09-11T00:00:00.000000Z",'
            b'"e":"2026-09-10T00:00:00.000000Z",'
            b'"l":["2026-09-10T12:00:00.000000Z","123"],"q":"'
        )
        + b"a" * 64
        + b'","r":"2026-09-10T00:00:00.000000Z","v":1}'
    )


def test_cursor_rejects_tamper_and_rotated_key_without_leaking_token(
    codec: CursorCodec, state: CursorState
) -> None:
    token = codec.encode(state)
    for candidate, decoder in [
        ("A" + token[1:], codec),
        (token[:-1] + ("A" if token[-1] != "A" else "B"), codec),
        (token, CursorCodec(b"new-key")),
    ]:
        with pytest.raises(InvalidCursorError) as caught:
            decode(decoder, candidate, state)
        assert str(caught.value) == "invalid_cursor"
        assert token not in repr(caught.value)
        assert "test-secret" not in repr(caught.value)


def test_cursor_rejects_overlong_token_before_base64_decoder(
    monkeypatch: pytest.MonkeyPatch, state: CursorState
) -> None:
    import historian.services.cursors as cursor_module

    def forbidden(*args: object, **kwargs: object) -> bytes:
        raise AssertionError("base64 decoder was called")

    monkeypatch.setattr(cursor_module.base64, "urlsafe_b64decode", forbidden)
    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        CursorCodec(b"test-secret").decode(
            "x" * 2049,
            expected_fingerprint=state.query_fingerprint,
            tuple_schema=("time", "int"),
            last_time_bounds=None,
        )


@pytest.mark.parametrize(
    "change",
    [
        {"v": 2},
        {"q": "b" * 64},
        {"l": ["2026-09-10T12:00:00.000000Z"]},
        {"l": ["2026-09-10T12:00:00.000000Z", 123]},
        {"l": ["2026-09-10T12:00:00Z", "123"]},
        {"l": ["2026-09-11T00:00:00.000000Z", "123"]},
        {"l": ["2026-09-09T23:59:59.000000Z", "123"]},
        {"e": "2026-09-10T00:00:00Z"},
        {"r": "2026-09-10T00:00:01.000000Z"},
        {"unknown": 1},
    ],
)
def test_cursor_rejects_invalid_signed_payload(
    codec: CursorCodec, state: CursorState, change: dict[str, object]
) -> None:
    document = {
        "c": encode_cursor_time(state.snapshot_cutoff),
        "e": encode_cursor_time(START),
        "l": list(state.last),
        "q": state.query_fingerprint,
        "r": encode_cursor_time(START),
        "v": 1,
    }
    document.update(change)
    payload = json.dumps(
        document, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode()
    token = signed(payload)
    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        decode(codec, token, state)


@pytest.mark.parametrize(
    "payload",
    [
        b'{"v":1,"v":1}',
        b'{"v":1, "q":"x"}',
        b"not json",
        b'{"v":NaN}',
    ],
)
def test_cursor_rejects_duplicate_noncanonical_and_malformed_json(
    codec: CursorCodec, state: CursorState, payload: bytes
) -> None:
    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        decode(codec, signed(payload), state)


def test_cursor_rejects_valid_shape_with_duplicate_key_or_whitespace(
    codec: CursorCodec, state: CursorState
) -> None:
    payload = base64.urlsafe_b64decode(codec.encode(state).split(".")[0] + "==")
    variants = (
        payload.replace(b'"v":1}', b'"v":1,"v":1}'),
        payload.replace(b'"v":1}', b'"v": 1}'),
    )
    for variant in variants:
        with pytest.raises(InvalidCursorError, match="invalid_cursor"):
            decode(codec, signed(variant), state)


def test_cursor_rejects_bad_base64_shape_as_stable_error(
    codec: CursorCodec, state: CursorState
) -> None:
    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        decode(codec, "abcde.abcde", state)


def test_cursor_accepts_instrument_natural_key_tuple(
    codec: CursorCodec, state: CursorState
) -> None:
    instrument_state = replace(
        state, effective_start=None, retention_boundary=None, last=("binance", "spot", "BTCUSDT")
    )
    token = codec.encode(instrument_state)
    assert (
        codec.decode(
            token,
            expected_fingerprint=state.query_fingerprint,
            tuple_schema=("str", "str", "str"),
            last_time_bounds=None,
        )
        == instrument_state
    )


def test_cursor_encode_rejects_inconsistent_retention_state(
    codec: CursorCodec, state: CursorState
) -> None:
    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        codec.encode(replace(state, retention_boundary=utc("2026-09-10T00:00:01Z")))


@pytest.mark.parametrize("invalid_version", [True, 1.0])
def test_cursor_encode_never_serializes_noninteger_version(
    codec: CursorCodec, state: CursorState, invalid_version: object
) -> None:
    with pytest.raises(InvalidCursorError, match="invalid_cursor"):
        codec.encode(replace(state, version=invalid_version))  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "change",
    [
        {"e": "2026-09-09T23:59:59.000000Z", "r": None},
        {"e": "2026-09-10T13:00:00.000000Z", "r": None},
        {"e": "2026-09-10T00:01:00.000000Z", "r": None},
        {"e": "2026-09-10T00:00:00.000000Z", "r": "2026-09-10T00:01:00.000000Z"},
    ],
)
def test_cursor_rejects_impossible_series_effective_start(
    codec: CursorCodec, state: CursorState, change: dict[str, object]
) -> None:
    with pytest.raises(InvalidCursorError, match="^invalid_cursor$"):
        decode(codec, signed_state(codec, state, **change), state)


def test_cursor_accepts_retention_clipped_series_page(
    codec: CursorCodec, state: CursorState
) -> None:
    clipped = replace(
        state,
        effective_start=utc("2026-09-10T01:00:00Z"),
        retention_boundary=utc("2026-09-10T01:00:00Z"),
    )
    assert decode(codec, codec.encode(clipped), state) == clipped


@pytest.mark.parametrize("kind", ["instrument", "gap"])
def test_cursor_rejects_retention_state_for_nonseries_page(
    codec: CursorCodec, state: CursorState, kind: str
) -> None:
    if kind == "instrument":
        page = replace(
            state,
            effective_start=None,
            retention_boundary=None,
            last=("binance", "spot", "BTCUSDT"),
        )
        schema = ("str", "str", "str")
    else:
        page = replace(
            state,
            effective_start=None,
            retention_boundary=None,
            last=("2026-09-09T23:59:00.000000Z", "11111111-1111-1111-1111-111111111111"),
        )
        schema = ("time", "uuid")
    token = signed_state(codec, page, e="2026-09-10T00:00:00.000000Z")
    with pytest.raises(InvalidCursorError, match="^invalid_cursor$"):
        codec.decode(
            token,
            expected_fingerprint=state.query_fingerprint,
            tuple_schema=schema,
            last_time_bounds=None,
        )


def test_cursor_allows_overlapping_gap_before_request_start(
    codec: CursorCodec, state: CursorState
) -> None:
    gap = replace(
        state,
        effective_start=None,
        retention_boundary=None,
        last=("2026-09-09T23:59:00.000000Z", "11111111-1111-1111-1111-111111111111"),
    )
    assert (
        codec.decode(
            codec.encode(gap),
            expected_fingerprint=state.query_fingerprint,
            tuple_schema=("time", "uuid"),
            last_time_bounds=None,
        )
        == gap
    )


def test_query_fingerprint_is_stable_and_forbids_float() -> None:
    one = query_fingerprint("trades", {"range": {"start": "a", "end": "b"}, "instrument_id": 4})
    two = query_fingerprint("trades", {"instrument_id": 4, "range": {"end": "b", "start": "a"}})
    assert one == two and len(one) == 64 and one.islower()
    with pytest.raises(ValidationError, match="invalid_request"):
        query_fingerprint("trades", {"limit": 1.5})  # type: ignore[dict-item]


def test_errors_expose_only_operation_specific_safe_details() -> None:
    error = RangeLimitError({"limit": 5001, "interval_seconds": 60, "token": "secret"})
    assert error.details == {"limit": 5001}
    assert str(error) == "range_limit"
    assert repr(error).find("secret") == -1
    assert UnsupportedIntervalError({"interval_seconds": 90, "limit": 5001}).details == {
        "interval_seconds": 90
    }
    assert DatabaseUnavailable({"limit": 5001}).details == {}


@pytest.mark.parametrize(
    ("error_type", "requested_key", "requested", "supported_key", "supported"),
    [
        (UnsupportedIntervalError, "interval_seconds", 90, "supported_interval_seconds", "60"),
        (
            UnsupportedResolutionError,
            "resolution_seconds",
            900,
            "supported_resolution_seconds",
            "60,300",
        ),
        (
            UnsupportedDurationError,
            "duration_code",
            "PT5M",
            "supported_duration_codes",
            "P1D,PT1M",
        ),
        (
            UnsupportedSchemaVersionError,
            "feature_schema_version",
            2,
            "supported_schema_versions",
            "1",
        ),
    ],
)
def test_unsupported_errors_keep_requested_and_supported_scalar_details(
    error_type: type[ValidationError],
    requested_key: str,
    requested: str | int,
    supported_key: str,
    supported: str,
) -> None:
    error = error_type({requested_key: requested, supported_key: supported, "token": "secret"})
    assert error.details == {requested_key: requested, supported_key: supported}
    assert "secret" not in repr(error)
