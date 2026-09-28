"""Public health uses known diagnostic codes, never exception or upstream text."""

import re

SAFE_CODES = frozenset(
    {
        "worker_archive_failed",
        "worker_archive_plan_failed",
        "worker_reconciliation_failed",
        "worker_raw_retention_failed",
        "worker_statistics_eol_failed",
        "worker_data_health_failed",
        "worker_metadata_failed",
        "worker_export_failed",
        "worker_export_cleanup_failed",
        "export_job_failed",
        "export_storage_unavailable",
        "range_not_finalized",
        "range_not_retained",
        "export_worker_cancelled",
        "archive_bootstrap_pending",
        "archive_disk_pressure",
        "archive_checksum_mismatch",
        "archive_size_limit",
        "archive_missing",
        "archive_not_yet_published",
        "archive_processing_interrupted",
        "archive_checksum_http_error",
        "archive_http_error",
        "archive_invalid_schema",
        "archive_invalid_row",
        "archive_invalid_zip",
        "archive_processing_failed",
        "statistics_eol_lag",
        "statistics_rebuild_waiting_namespaces",
        "raw_retention_blocked",
        "archive_not_completed",
        "archive_not_complete",
        "statistics_not_final",
        "minute_statistics_not_final",
        "unresolved_gap",
        "worker_failed",
        "database_unavailable",
        "provider_unavailable",
        "provider_connecting",
        "provider_session_closed",
        "pipeline_error",
        "agg_trade_identity_conflict",
        "agg_trade_sequence_gap",
        "recent_history_unavailable",
        "runtime_stopping",
    }
)


def safe_code(value: str) -> str:
    return value if value in SAFE_CODES else "diagnostic_redacted"


def safe_label(value: str) -> str:
    return value if re.fullmatch(r"[A-Za-z0-9_:.-]{1,200}", value) else "label_redacted"
