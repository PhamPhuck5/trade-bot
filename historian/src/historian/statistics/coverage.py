"""Validation and canonical JSON documents for statistics namespaces."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Context, Decimal, InvalidOperation, localcontext
from enum import Enum
from typing import Literal, cast

from historian.domain.statistics import (
    AsOfAvailability,
    CandleFeatures,
    CoverageState,
    FeatureValue,
    FundingFeatures,
    NamespaceCoverage,
    OpenInterestFeatures,
)

TERMINAL_STATES = frozenset(
    {
        CoverageState.COMPLETE,
        CoverageState.MISSING,
        CoverageState.SPARSE,
        CoverageState.UNAVAILABLE,
    }
)
_OPEN_INTEREST_MEAN_CONTEXT = Context(prec=38, rounding=ROUND_HALF_EVEN)


def validate_coverage(value: NamespaceCoverage) -> None:
    """Reject coverage states that cannot be represented canonically."""

    if not isinstance(value, NamespaceCoverage) or not isinstance(value.state, CoverageState):
        raise ValueError("invalid_namespace_coverage")
    if not isinstance(value.terminal, bool):
        raise ValueError("coverage_terminal_state_invalid")
    counts = [value.observed_count, value.raw_input_count]
    if value.expected_count is not None:
        counts.append(value.expected_count)
    if any(not _is_int(item) or item < 0 for item in counts):
        raise ValueError("coverage_count_negative")
    if value.observed_count > value.raw_input_count:
        raise ValueError("coverage_selected_exceeds_input")
    if value.terminal != (value.state in TERMINAL_STATES):
        raise ValueError("coverage_terminal_state_invalid")
    _sorted_unique_strings(value.gap_ids)
    _sorted_unique_strings(value.sources)
    _sorted_unique_strings(value.reason_codes)
    if any(not _is_int(item) or item <= 0 for item in value.native_resolutions_seconds):
        raise ValueError("coverage_native_resolution_invalid")
    if not isinstance(value.field_availability, Mapping) or any(
        not isinstance(name, str) or not name or not isinstance(available, bool)
        for name, available in value.field_availability.items()
    ):
        raise ValueError("coverage_field_availability_invalid")


def encode_coverage(value: NamespaceCoverage) -> dict[str, object]:
    """Return a stable JSON-compatible coverage document."""

    validate_coverage(value)
    return {
        "state": value.state.value,
        "terminal": value.terminal,
        "expected_count": value.expected_count,
        "observed_count": value.observed_count,
        "raw_input_count": value.raw_input_count,
        "gap_ids": list(_sorted_unique_strings(value.gap_ids)),
        "sources": list(_sorted_unique_strings(value.sources)),
        "native_resolutions_seconds": sorted(set(value.native_resolutions_seconds)),
        "field_availability": dict(sorted(value.field_availability.items())),
        "reason_codes": list(_sorted_unique_strings(value.reason_codes)),
    }


def decode_coverage(value: Mapping[str, object]) -> NamespaceCoverage:
    """Decode and validate one stored canonical coverage document."""

    _require_exact_fields(value, NamespaceCoverage)
    try:
        coverage = NamespaceCoverage(
            state=CoverageState(cast(str, value["state"])),
            terminal=_bool(value["terminal"]),
            expected_count=_optional_int(value["expected_count"]),
            observed_count=_int(value["observed_count"]),
            raw_input_count=_int(value["raw_input_count"]),
            gap_ids=_string_tuple(value["gap_ids"]),
            sources=_string_tuple(value["sources"]),
            native_resolutions_seconds=_int_tuple(value["native_resolutions_seconds"]),
            field_availability=_bool_mapping(value["field_availability"]),
            reason_codes=_string_tuple(value["reason_codes"]),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("invalid_namespace_coverage") from error
    validate_coverage(coverage)
    encoded = encode_coverage(coverage)
    return NamespaceCoverage(
        state=coverage.state,
        terminal=coverage.terminal,
        expected_count=coverage.expected_count,
        observed_count=coverage.observed_count,
        raw_input_count=coverage.raw_input_count,
        gap_ids=tuple(cast(list[str], encoded["gap_ids"])),
        sources=tuple(cast(list[str], encoded["sources"])),
        native_resolutions_seconds=tuple(cast(list[int], encoded["native_resolutions_seconds"])),
        field_availability=cast(dict[str, bool], encoded["field_availability"]),
        reason_codes=tuple(cast(list[str], encoded["reason_codes"])),
    )


def encode_feature_value(value: FeatureValue) -> dict[str, object]:
    """Return a JSON-compatible feature document without float conversion."""

    if not isinstance(value, (CandleFeatures, FundingFeatures, OpenInterestFeatures)):
        raise ValueError("invalid_statistics_feature_value")
    _validate_feature_value(value)
    return {field.name: _canonical_value(getattr(value, field.name)) for field in fields(value)}


def decode_feature_value(
    namespace: Literal["candles", "funding", "open_interest"],
    value: Mapping[str, object],
) -> FeatureValue:
    """Decode a stored feature document for one generic namespace."""

    try:
        if namespace == "candles":
            _require_exact_fields(value, CandleFeatures)
            result: FeatureValue = CandleFeatures(
                open=_optional_decimal(value["open"]),
                high=_optional_decimal(value["high"]),
                low=_optional_decimal(value["low"]),
                close=_optional_decimal(value["close"]),
                base_volume=_decimal(value["base_volume"]),
                quote_volume=_optional_decimal(value["quote_volume"]),
                trade_count=_optional_int(value["trade_count"]),
                taker_buy_base_volume=_optional_decimal(value["taker_buy_base_volume"]),
                taker_buy_quote_volume=_optional_decimal(value["taker_buy_quote_volume"]),
                observed_candles=_int(value["observed_candles"]),
                expected_candles=_int(value["expected_candles"]),
            )
        elif namespace == "funding":
            _require_exact_fields(value, FundingFeatures)
            result = FundingFeatures(
                count=_int(value["count"]),
                first_rate=_optional_decimal(value["first_rate"]),
                first_time=_optional_utc(value["first_time"]),
                last_rate=_optional_decimal(value["last_rate"]),
                last_time=_optional_utc(value["last_time"]),
                min_rate=_optional_decimal(value["min_rate"]),
                max_rate=_optional_decimal(value["max_rate"]),
                mean_rate=_optional_decimal(value["mean_rate"]),
                sum_rate=_decimal(value["sum_rate"]),
                last_rate_asof_end=_optional_decimal(value["last_rate_asof_end"]),
                last_time_asof_end=_optional_utc(value["last_time_asof_end"]),
                age_seconds=_optional_int(value["age_seconds"]),
                availability=AsOfAvailability(cast(str, value["availability"])),
            )
        elif namespace == "open_interest":
            _require_exact_fields(value, OpenInterestFeatures)
            result = OpenInterestFeatures(
                count=_int(value["count"]),
                first_value=_optional_decimal(value["first_value"]),
                first_time=_optional_utc(value["first_time"]),
                last_value=_optional_decimal(value["last_value"]),
                last_time=_optional_utc(value["last_time"]),
                min_value=_optional_decimal(value["min_value"]),
                max_value=_optional_decimal(value["max_value"]),
                mean_value=_optional_decimal(value["mean_value"]),
                absolute_change=_optional_decimal(value["absolute_change"]),
                relative_change=_optional_decimal(value["relative_change"]),
                last_value_asof_end=_optional_decimal(value["last_value_asof_end"]),
                last_time_asof_end=_optional_utc(value["last_time_asof_end"]),
                age_seconds=_optional_int(value["age_seconds"]),
                availability=AsOfAvailability(cast(str, value["availability"])),
                sum_value=_decimal(value["sum_value"]),
            )
        else:
            raise ValueError("invalid_statistics_namespace")
    except (KeyError, TypeError, ValueError, InvalidOperation) as error:
        raise ValueError("invalid_statistics_feature_value") from error
    _validate_feature_value(result)
    return result


def encode_utc(value: datetime) -> str:
    _require_utc(value)
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def parse_utc(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("timestamp_must_be_utc")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("timestamp_must_be_utc") from error
    _require_utc(parsed)
    return parsed


def decimal_string(value: Decimal) -> str:
    if not value.is_finite():
        raise ValueError("statistics_decimal_must_be_finite")
    plain = format(value, "f")
    if "." in plain:
        plain = plain.rstrip("0").rstrip(".")
    return "0" if plain in {"", "-0"} else plain


def _canonical_value(value: object) -> object:
    if isinstance(value, Enum):
        return value.value
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, Decimal):
        return decimal_string(value)
    if isinstance(value, datetime):
        return encode_utc(value)
    raise ValueError("invalid_statistics_json_value")


def _validate_feature_value(value: FeatureValue) -> None:
    required_decimals: tuple[object, ...]
    optional_decimals: tuple[object, ...]
    counts: tuple[object, ...]
    optional_counts: tuple[object, ...]
    timestamps: tuple[object, ...]
    availability: object
    availability_required: bool
    if isinstance(value, CandleFeatures):
        required_decimals = (value.base_volume,)
        optional_decimals = (
            value.open,
            value.high,
            value.low,
            value.close,
            value.quote_volume,
            value.taker_buy_base_volume,
            value.taker_buy_quote_volume,
        )
        counts = (value.observed_candles, value.expected_candles)
        optional_counts = (value.trade_count,)
        timestamps = ()
        availability = None
        availability_required = False
    elif isinstance(value, FundingFeatures):
        required_decimals = (value.sum_rate,)
        optional_decimals = (
            value.first_rate,
            value.last_rate,
            value.min_rate,
            value.max_rate,
            value.mean_rate,
            value.last_rate_asof_end,
        )
        counts = (value.count,)
        optional_counts = (value.age_seconds,)
        timestamps = (value.first_time, value.last_time, value.last_time_asof_end)
        availability = value.availability
        availability_required = True
    else:
        _validate_open_interest_features(value)
        required_decimals = (value.sum_value,)
        optional_decimals = (
            value.first_value,
            value.last_value,
            value.min_value,
            value.max_value,
            value.mean_value,
            value.absolute_change,
            value.relative_change,
            value.last_value_asof_end,
        )
        counts = (value.count,)
        optional_counts = (value.age_seconds,)
        timestamps = (value.first_time, value.last_time, value.last_time_asof_end)
        availability = value.availability
        availability_required = True

    for decimal_value in required_decimals:
        _validate_decimal_value(decimal_value, optional=False)
    for optional_decimal in optional_decimals:
        _validate_decimal_value(optional_decimal, optional=True)
    if any(not _is_int(item) or item < 0 for item in counts):
        raise ValueError("statistics_count_negative")
    if any(item is not None and (not _is_int(item) or item < 0) for item in optional_counts):
        raise ValueError("statistics_count_negative")
    for timestamp in timestamps:
        if timestamp is not None:
            _require_utc(timestamp)
    if availability_required and not isinstance(availability, AsOfAvailability):
        raise ValueError("invalid_statistics_feature_value")


def _validate_open_interest_features(value: OpenInterestFeatures) -> None:
    if (
        not isinstance(value.sum_value, Decimal)
        or not value.sum_value.is_finite()
        or value.sum_value < 0
    ):
        raise ValueError("invalid_open_interest_features")
    observed_fields = (
        value.first_value,
        value.first_time,
        value.last_value,
        value.last_time,
        value.min_value,
        value.max_value,
        value.mean_value,
        value.absolute_change,
    )
    if value.count == 0:
        if (
            any(item is not None for item in (*observed_fields, value.relative_change))
            or value.sum_value != 0
        ):
            raise ValueError("invalid_open_interest_features")
    elif any(item is None for item in observed_fields):
        raise ValueError("invalid_open_interest_features")
    elif value.mean_value != _open_interest_mean(value.sum_value, value.count):
        raise ValueError("invalid_open_interest_features")
    elif value.first_value == 0 and value.relative_change is not None:
        raise ValueError("invalid_open_interest_features")
    elif value.first_value != 0 and value.relative_change is None:
        raise ValueError("invalid_open_interest_features")
    if (value.last_value_asof_end is None) != (value.last_time_asof_end is None):
        raise ValueError("invalid_open_interest_features")


def _open_interest_mean(total: Decimal, count: int) -> Decimal:
    with localcontext(_OPEN_INTEREST_MEAN_CONTEXT) as context:
        return context.divide(total, Decimal(count))


def _validate_decimal_value(value: object, *, optional: bool) -> None:
    if value is None and optional:
        return
    if not isinstance(value, Decimal):
        raise ValueError("invalid_statistics_feature_value")
    decimal_string(value)


def _require_utc(value: object) -> None:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
        or value.utcoffset() != timedelta(0)
    ):
        raise ValueError("timestamp_must_be_utc")


def _sorted_unique_strings(value: object) -> tuple[str, ...]:
    if not isinstance(value, tuple) or any(not isinstance(item, str) for item in value):
        raise ValueError("coverage_tuple_invalid")
    return tuple(sorted(set(value)))


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _int(value: object) -> int:
    if not _is_int(value):
        raise ValueError("invalid_statistics_integer")
    return cast(int, value)


def _optional_int(value: object) -> int | None:
    return None if value is None else _int(value)


def _bool(value: object) -> bool:
    if not isinstance(value, bool):
        raise ValueError("invalid_statistics_boolean")
    return value


def _string_tuple(value: object) -> tuple[str, ...]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise ValueError("invalid_statistics_string_list")
    return tuple(value)


def _int_tuple(value: object) -> tuple[int, ...]:
    if not isinstance(value, list):
        raise ValueError("invalid_statistics_integer_list")
    return tuple(_int(item) for item in value)


def _bool_mapping(value: object) -> Mapping[str, bool]:
    if not isinstance(value, Mapping) or any(
        not isinstance(key, str) or not isinstance(item, bool) for key, item in value.items()
    ):
        raise ValueError("invalid_statistics_boolean_mapping")
    return dict(cast(Mapping[str, bool], value))


def _decimal(value: object) -> Decimal:
    if not isinstance(value, str):
        raise ValueError("invalid_statistics_decimal")
    result = Decimal(value)
    if not result.is_finite():
        raise ValueError("statistics_decimal_must_be_finite")
    return result


def _optional_decimal(value: object) -> Decimal | None:
    return None if value is None else _decimal(value)


def _optional_utc(value: object) -> datetime | None:
    return None if value is None else parse_utc(value)


def _require_exact_fields(
    value: Mapping[str, object],
    kind: type[NamespaceCoverage]
    | type[CandleFeatures]
    | type[FundingFeatures]
    | type[OpenInterestFeatures],
) -> None:
    if not isinstance(value, Mapping) or set(value) != {field.name for field in fields(kind)}:
        raise ValueError("invalid_statistics_document")
