"""Process logging configuration without import-time side effects."""

import json
import logging
from datetime import UTC, datetime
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


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for field in _STRUCTURED_FIELDS:
            if (value := getattr(record, field, None)) is not None:
                payload[field] = value
        if record.exc_info and record.exc_info[0] is not None:
            payload["exception_type"] = record.exc_info[0].__name__
        return json.dumps(payload, default=str, separators=(",", ":"))


def configure_logging(level: str) -> None:
    """Configure the root logger when application startup explicitly requests it."""

    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=level, handlers=[handler], force=True)
