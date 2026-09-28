import json
import logging

import pytest

from historian.logging import configure_logging

SEED_SECRET = "phase-10-seed-secret"


@pytest.fixture(autouse=True)
def reset_root_logging_after_test() -> object:
    yield
    logging.getLogger().handlers.clear()


def test_structured_logging_emits_event_and_fields(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO")
    logging.getLogger("historian.test").info(
        "provider progress",
        extra={"event": "provider_catchup_progress", "provider_id": "fake"},
    )

    record = json.loads(capsys.readouterr().err)
    assert record["event"] == "provider_catchup_progress"
    assert record["provider_id"] == "fake"
    assert record["level"] == "INFO"


def test_formatter_redacts_known_secret_from_message_and_every_structured_field(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fields = {
        "event": SEED_SECRET,
        "startup_phase": SEED_SECRET,
        "provider_id": SEED_SECRET,
        "stream_key": SEED_SECRET,
        "checkpoint_time": SEED_SECRET,
        "frontier_time": SEED_SECRET,
        "lag_seconds": SEED_SECRET,
        "rows_committed": SEED_SECRET,
        "duration_ms": SEED_SECRET,
        "attempt": SEED_SECRET,
        "reason_code": SEED_SECRET,
        "migration_version": SEED_SECRET,
        "archive_import_id": SEED_SECRET,
        "task_name": SEED_SECRET,
    }
    configure_logging("INFO", secrets=(SEED_SECRET,))
    logging.getLogger("historian.test").info(
        "secret=%s",
        SEED_SECRET,
        extra=fields,
    )

    raw = capsys.readouterr().err
    assert SEED_SECRET not in raw
    record = json.loads(raw)
    assert record["message"] == "secret=[REDACTED]"
    assert all(record[name] == "[REDACTED]" for name in fields)


def test_formatter_keeps_exception_type_and_stable_code_without_exception_message(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO", secrets=(SEED_SECRET,))
    try:
        raise RuntimeError(f"exploded {SEED_SECRET}")
    except RuntimeError:
        logging.getLogger("historian.test").exception(
            "worker failed",
            extra={"event": "worker_failed", "reason_code": "worker_failed"},
        )

    raw = capsys.readouterr().err
    assert SEED_SECRET not in raw
    record = json.loads(raw)
    assert record["exception_type"] == "RuntimeError"
    assert record["reason_code"] == "worker_failed"
    assert "exploded" not in raw


def test_formatter_removes_dsn_credentials_url_queries_bearer_tokens_and_paths(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO", secrets=(SEED_SECRET,))
    logging.getLogger("historian.test").warning(
        "dsn=postgresql://user:%s@db/historian url=https://source.invalid/file?token=%s "
        "Authorization=Bearer %s path=C:\\private\\%s\\payload.json",
        SEED_SECRET,
        SEED_SECRET,
        SEED_SECRET,
        SEED_SECRET,
        extra={
            "event": "worker_failed",
            "stream_key": f"https://source.invalid/file?token={SEED_SECRET}",
        },
    )

    raw = capsys.readouterr().err
    assert SEED_SECRET not in raw
    assert "postgresql://user:" not in raw
    assert "token=" not in raw
    assert "Bearer " not in raw
    assert "C:\\\\private" not in raw


def test_formatter_does_not_call_arbitrary_object_stringification(
    capsys: pytest.CaptureFixture[str],
) -> None:
    class LeakyValue:
        def __str__(self) -> str:
            return SEED_SECRET

    configure_logging("INFO", secrets=(SEED_SECRET,))
    logging.getLogger("historian.test").info(
        "safe",
        extra={"event": "safe_event", "provider_id": LeakyValue()},
    )

    raw = capsys.readouterr().err
    assert SEED_SECRET not in raw
    assert json.loads(raw)["provider_id"] == "[UNSUPPORTED]"
