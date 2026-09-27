"""Canonical HMAC cursor v1 for bounded public pagination."""

import base64
import hashlib
import hmac
import json
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from uuid import UUID

from historian.domain.errors import InvalidCursorError, ValidationError
from historian.domain.query import CursorField, CursorState, JsonValue, TimeRange

_PREFIX = b"historian-cursor-v1\0"
_B64 = re.compile(r"[A-Za-z0-9_-]+\Z")
_TIME = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z\Z")
_HEX = re.compile(r"[0-9a-f]{64}\Z")
_INT = re.compile(r"(?:0|[1-9][0-9]*)\Z")
_KEYS = frozenset({"v", "q", "c", "e", "r", "l"})


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("utf-8")


def _check_json(value: object) -> None:
    if value is None or type(value) in (str, bool, int):
        return
    if isinstance(value, list):
        for item in value:
            _check_json(item)
        return
    if isinstance(value, dict) and all(type(key) is str for key in value):
        for item in value.values():
            _check_json(item)
        return
    raise ValidationError()


def query_fingerprint(operation: str, fields: Mapping[str, JsonValue]) -> str:
    """Hash a caller-supplied exact query document with stable key ordering."""

    if not isinstance(operation, str) or not operation or not isinstance(fields, Mapping):
        raise ValidationError()
    document = {"operation": operation, "fields": dict(fields)}
    _check_json(document)
    return hashlib.sha256(_canonical(document)).hexdigest()


def encode_cursor_time(value: datetime) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise InvalidCursorError()
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _parse_time(value: object) -> datetime:
    if not isinstance(value, str) or not _TIME.fullmatch(value):
        raise InvalidCursorError()
    try:
        return datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        raise InvalidCursorError() from None


def _b64encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def _b64decode(value: str) -> bytes:
    if not _B64.fullmatch(value):
        raise InvalidCursorError()
    decoded = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    if _b64encode(decoded) != value:
        raise InvalidCursorError()
    return decoded


def _unique_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    document: dict[str, object] = {}
    for key, value in pairs:
        if key in document:
            raise InvalidCursorError()
        document[key] = value
    return document


def _reject_constant(_value: str) -> None:
    raise InvalidCursorError()


def _validate_last(
    last: object, schema: tuple[CursorField, ...], cutoff: datetime, bounds: TimeRange | None
) -> tuple[str, ...]:
    if not isinstance(last, list) or len(last) != len(schema) or not schema:
        raise InvalidCursorError()
    for index, (value, field) in enumerate(zip(last, schema, strict=True)):
        if type(value) is not str:
            raise InvalidCursorError()
        if field == "time":
            instant = _parse_time(value)
            if index == 0 and (
                instant >= cutoff
                or (bounds is not None and not bounds.start <= instant < bounds.end)
            ):
                raise InvalidCursorError()
        elif field == "int":
            if not _INT.fullmatch(value) or int(value) > 2**63 - 1:
                raise InvalidCursorError()
        elif field == "uuid":
            try:
                if str(UUID(value)) != value:
                    raise InvalidCursorError()
            except ValueError:
                raise InvalidCursorError() from None
        elif field != "str" or not value:
            raise InvalidCursorError()
    return tuple(last)


class CursorCodec:
    def __init__(self, api_key: bytes, max_token_bytes: int = 2048) -> None:
        if (
            not isinstance(api_key, bytes)
            or not api_key
            or type(max_token_bytes) is not int
            or max_token_bytes <= 0
        ):
            raise ValueError("invalid cursor codec configuration")
        self._api_key = api_key
        self._max_token_bytes = max_token_bytes

    def encode(self, state: CursorState) -> str:
        try:
            if (
                type(state.version) is not int
                or state.version != 1
                or not _HEX.fullmatch(state.query_fingerprint)
            ):
                raise InvalidCursorError()
            cutoff = state.snapshot_cutoff
            effective = state.effective_start
            retention = state.retention_boundary
            if (
                (effective is None and retention is not None)
                or (
                    effective is not None
                    and (effective >= cutoff or (retention is not None and retention > effective))
                )
                or not state.last
                or any(type(item) is not str for item in state.last)
            ):
                raise InvalidCursorError()
            document = {
                "v": state.version,
                "q": state.query_fingerprint,
                "c": encode_cursor_time(state.snapshot_cutoff),
                "e": encode_cursor_time(state.effective_start)
                if state.effective_start is not None
                else None,
                "r": encode_cursor_time(state.retention_boundary)
                if state.retention_boundary is not None
                else None,
                "l": list(state.last),
            }
            payload = _canonical(document)
            signature = hmac.digest(self._api_key, _PREFIX + payload, "sha256")
            token = f"{_b64encode(payload)}.{_b64encode(signature)}"
            if len(token.encode("ascii")) > self._max_token_bytes:
                raise InvalidCursorError()
            return token
        except (TypeError, ValueError, AttributeError, OverflowError):
            raise InvalidCursorError() from None

    def decode(
        self,
        token: str,
        *,
        expected_fingerprint: str,
        tuple_schema: tuple[CursorField, ...],
        last_time_bounds: TimeRange | None,
    ) -> CursorState:
        try:
            if not isinstance(token, str) or len(token.encode("utf-8")) > self._max_token_bytes:
                raise InvalidCursorError()
            parts = token.split(".")
            if len(parts) != 2:
                raise InvalidCursorError()
            payload, signature = _b64decode(parts[0]), _b64decode(parts[1])
            if len(signature) != 32 or not hmac.compare_digest(
                signature, hmac.digest(self._api_key, _PREFIX + payload, "sha256")
            ):
                raise InvalidCursorError()
            document = json.loads(
                payload, object_pairs_hook=_unique_pairs, parse_constant=_reject_constant
            )
            if (
                not isinstance(document, dict)
                or document.keys() != _KEYS
                or _canonical(document) != payload
            ):
                raise InvalidCursorError()
            if type(document["v"]) is not int or document["v"] != 1:
                raise InvalidCursorError()
            fingerprint = document["q"]
            if (
                not isinstance(fingerprint, str)
                or not _HEX.fullmatch(fingerprint)
                or fingerprint != expected_fingerprint
            ):
                raise InvalidCursorError()
            cutoff = _parse_time(document["c"])
            effective = None if document["e"] is None else _parse_time(document["e"])
            retention = None if document["r"] is None else _parse_time(document["r"])
            if (effective is None and retention is not None) or (
                effective is not None
                and (effective >= cutoff or (retention is not None and retention > effective))
            ):
                raise InvalidCursorError()
            last = _validate_last(document["l"], tuple_schema, cutoff, last_time_bounds)
            if last_time_bounds is None:
                if tuple_schema not in (("str", "str", "str"), ("time", "uuid")):
                    raise InvalidCursorError()
                if effective is not None or retention is not None:
                    raise InvalidCursorError()
            elif tuple_schema in (("time",), ("time", "int")):
                expected_start = (
                    max(last_time_bounds.start, retention) if retention else last_time_bounds.start
                )
                if (
                    effective is None
                    or not last_time_bounds.start <= effective < last_time_bounds.end
                    or effective != expected_start
                    or _parse_time(last[0]) < effective
                ):
                    raise InvalidCursorError()
            else:
                raise InvalidCursorError()
            return CursorState(1, fingerprint, cutoff, effective, retention, last)
        except (ValueError, TypeError, UnicodeError, AttributeError, OverflowError, KeyError):
            raise InvalidCursorError() from None
