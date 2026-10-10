import json
from pathlib import Path
from typing import Protocol

from predict_engine.runtime.contracts import PredictionEnvelope


class AuditSink(Protocol):
    def write(self, envelope: PredictionEnvelope) -> None: ...


class NullAuditSink:
    def write(self, envelope: PredictionEnvelope) -> None:
        return None


class JsonlAuditSink:
    def __init__(self, path: Path) -> None:
        self._path = path

    def write(self, envelope: PredictionEnvelope) -> None:
        line = json.dumps(
            envelope.model_dump(mode="json"), sort_keys=True, separators=(",", ":"), allow_nan=False
        )
        self._path.parent.mkdir(parents=True, exist_ok=True)
        with self._path.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(line + "\n")


class BestEffortAuditRecorder:
    def __init__(self, sink: AuditSink, *, enabled: bool) -> None:
        self._sink, self._enabled = sink, enabled

    def record(self, envelope: PredictionEnvelope) -> PredictionEnvelope:
        if not self._enabled:
            return envelope.model_copy(update={"audit_status": "disabled"})
        written = envelope.model_copy(update={"audit_status": "written"})
        try:
            self._sink.write(written)
        except Exception:
            return envelope.model_copy(
                update={
                    "audit_status": "failed",
                    "warnings": (*envelope.warnings, "AUDIT_WRITE_FAILED"),
                }
            )
        return written
