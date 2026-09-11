import json
import logging

import pytest

from historian.logging import configure_logging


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
