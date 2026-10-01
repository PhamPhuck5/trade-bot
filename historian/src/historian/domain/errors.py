"""Stable, sanitized errors for public historian queries."""

from collections.abc import Mapping
from types import MappingProxyType


class HistorianError(Exception):
    code = "internal_error"
    public_message = "Historian request failed"
    retryable = False
    http_status = 500
    allowed_details: frozenset[str] = frozenset()

    def __init__(self, details: Mapping[str, str | int | bool | None] | None = None) -> None:
        self.details: Mapping[str, str | int | bool | None] = MappingProxyType(
            {
                key: value
                for key, value in (details or {}).items()
                if key in self.allowed_details
                and (value is None or type(value) in (str, int, bool))
            }
        )
        super().__init__(self.code)

    def __str__(self) -> str:
        return self.code


class ValidationError(HistorianError):
    code = "invalid_request"
    public_message = "Request is invalid"
    http_status = 422
    allowed_details = frozenset({"reason", "max_selections"})


class RangeLimitError(ValidationError):
    code = "range_limit"
    public_message = "Requested result limit is invalid"
    allowed_details = frozenset({"limit", "max_limit", "max_symbols"})


class UnsupportedIntervalError(ValidationError):
    code = "unsupported_interval"
    public_message = "Requested candle interval is not supported"
    allowed_details = frozenset({"interval_seconds", "supported_interval_seconds"})


class UnsupportedResolutionError(ValidationError):
    code = "unsupported_resolution"
    public_message = "Requested open-interest resolution is not supported"
    allowed_details = frozenset({"resolution_seconds", "supported_resolution_seconds"})


class UnsupportedDurationError(ValidationError):
    code = "unsupported_duration"
    public_message = "Requested statistics duration is not supported"
    allowed_details = frozenset({"duration_code", "supported_duration_codes"})


class UnsupportedSchemaVersionError(ValidationError):
    code = "unsupported_schema_version"
    public_message = "Requested statistics schema version is not supported"
    allowed_details = frozenset({"feature_schema_version", "supported_schema_versions"})


class NotFoundError(HistorianError):
    code = "instrument_not_found"
    public_message = "Instrument was not found"
    http_status = 404


class DatabaseUnavailable(HistorianError):
    code = "database_unavailable"
    public_message = "Database is temporarily unavailable"
    retryable = True
    http_status = 503


class InvalidCursorError(ValidationError):
    code = "invalid_cursor"
    public_message = "Cursor is invalid"


class RangeNotRetainedError(HistorianError):
    code = "range_not_retained"
    public_message = "Requested range is no longer retained"
    http_status = 410


class CursorExpiredByRetentionError(HistorianError):
    code = "cursor_expired_by_retention"
    public_message = "Cursor expired because retained data changed"
    http_status = 410


class LatestPriceNotFoundError(HistorianError):
    code = "latest_price_not_found"
    public_message = "Latest aggTrade price was not found"
    http_status = 404


class LatestPriceUnavailableError(HistorianError):
    code = "latest_price_unavailable"
    public_message = "Latest aggTrade price is temporarily unavailable"
    retryable = True
    http_status = 503


class ResponseTooLargeError(RangeLimitError):
    code = "response_too_large"
    public_message = "Serialized response exceeds the configured size limit"
    allowed_details = frozenset({"max_response_bytes"})


class DataInvariantError(HistorianError):
    code = "internal_error"
    public_message = "Historian request failed"
    allowed_details = frozenset({"correlation_id"})


class RawRetentionStateMissingError(DataInvariantError):
    code = "raw_retention_state_missing"
    public_message = "Historian retention state is unavailable"


class ExportError(HistorianError):
    allowed_details = frozenset({"reason", "export_id", "artifact_id"})


class RangeNotFinalizedError(ExportError):
    code = "range_not_finalized"
    public_message = "Export range is not finalized"
    retryable = True
    http_status = 409
    allowed_details = ExportError.allowed_details | frozenset(
        {"selection_key", "requested_end", "common_static_end"}
    )


class ExportNotFoundError(ExportError):
    code = "export_not_found"
    public_message = "Export was not found"
    http_status = 404


class ExportNotCompletedError(ExportError):
    code = "export_not_completed"
    public_message = "Export has not completed"
    retryable = True
    http_status = 409


class ArtifactNotFoundError(ExportError):
    code = "artifact_not_found"
    public_message = "Export artifact was not found"
    http_status = 404


class ExportDeletedError(ExportError):
    code = "export_deleted"
    public_message = "Export was deleted"
    http_status = 410


class ExportStorageUnavailableError(ExportError):
    code = "export_storage_unavailable"
    public_message = "Export storage is temporarily unavailable"
    retryable = True
    http_status = 503
