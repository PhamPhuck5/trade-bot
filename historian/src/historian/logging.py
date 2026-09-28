"""Process logging configuration without import-time side effects."""

import json
import logging
import re
from collections.abc import Iterable
from datetime import UTC, datetime
from enum import Enum
from typing import Any

_STRUCTURED_FIELDS = (
    "event",
    "startup_phase",
    "provider_id",
    "stream_key",
    "checkpoint_time",
    "frontier_time",
    "lag_seconds",
    "rows_committed",
    "duration_ms",
    "attempt",
    "reason_code",
    "migration_version",
    "archive_import_id",
    "task_name",
)

_DATABASE_URL = re.compile(
    r"\b(?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis)://[^\s\"']+",
    re.IGNORECASE,
)
_HTTP_QUERY = re.compile(r"(https?://[^\s?\"']+)\?[^\s\"']+", re.IGNORECASE)
_BEARER = re.compile(r"\bBearer\s+[^\s\"']+", re.IGNORECASE)
_WINDOWS_PATH = re.compile(r"\b[A-Za-z]:\\[^\s\"']+")


class JsonFormatter(logging.Formatter):
    def __init__(self, *, secrets: Iterable[str] = ()) -> None:
        super().__init__()
        self._secrets = tuple(sorted({value for value in secrets if value}, key=len, reverse=True))

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": self._sanitize(record.getMessage()),
        }
        for field in _STRUCTURED_FIELDS:
            if (value := getattr(record, field, None)) is not None:
                payload[field] = self._safe_value(value)
        if record.exc_info and record.exc_info[0] is not None:
            payload["exception_type"] = record.exc_info[0].__name__
        return json.dumps(payload, separators=(",", ":"))

    def _safe_value(self, value: object) -> str | int | float | bool | None:
        if isinstance(value, Enum):
            return self._safe_value(value.value)
        if isinstance(value, datetime):
            if value.tzinfo is None or value.utcoffset() is None:
                return "[INVALID_DATETIME]"
            return value.astimezone(UTC).isoformat()
        if isinstance(value, str):
            return self._sanitize(value)
        if value is None or type(value) in (int, float, bool):
            return value  # type: ignore[return-value]
        return "[UNSUPPORTED]"

    def _sanitize(self, value: str) -> str:
        sanitized = value
        for secret in self._secrets:
            sanitized = sanitized.replace(secret, "[REDACTED]")
        sanitized = _DATABASE_URL.sub(_redacted_url, sanitized)
        sanitized = _HTTP_QUERY.sub(r"\1?[REDACTED]", sanitized)
        sanitized = _BEARER.sub("[REDACTED]", sanitized)
        return _WINDOWS_PATH.sub("[REDACTED_PATH]", sanitized)


def configure_logging(level: str, *, secrets: Iterable[str] = ()) -> None:
    """Configure the root logger when application startup explicitly requests it."""

    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter(secrets=secrets))
    logging.basicConfig(level=level, handlers=[handler], force=True)


def _redacted_url(match: re.Match[str]) -> str:
    scheme = match.group(0).split(":", 1)[0]
    return f"{scheme}://[REDACTED]"
