import json

from predict_engine.runtime.audit import BestEffortAuditRecorder, JsonlAuditSink
from predict_engine.runtime.bundles import BundleCatalog
from predict_engine.runtime.config import RuntimePolicy
from predict_engine.runtime.contracts import PredictionStatus
from predict_engine.runtime.service import InferenceRuntime
from tests.support.runtime import NOW, FixtureBundle
from tests.unit.runtime.test_service import request


class FailingSink:
    def write(self, envelope):
        raise OSError("controlled disk failure")


def test_audit_records_final_written_status_and_append_only_lineage(tmp_path):
    path = tmp_path / "audit" / "predictions.jsonl"
    bundle = FixtureBundle()
    engine = InferenceRuntime(BundleCatalog.from_loaded((bundle,)), audit_sink=JsonlAuditSink(path))
    first = engine.predict(request(), received_at=NOW)
    engine.predict(request(), received_at=NOW)
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    persisted = json.loads(lines[0])
    assert persisted["audit_status"] == first.audit_status == "written"
    assert persisted["input_fingerprint"] == first.input_fingerprint
    assert len(persisted["results"][0]["task_lineage"]) == 3
    assert persisted["results"][0]["contract_assessments"]["all_primary_passed"]


def test_audit_failure_preserves_prediction_and_never_reruns_models():
    bundle = FixtureBundle()
    engine = InferenceRuntime(BundleCatalog.from_loaded((bundle,)), audit_sink=FailingSink())
    result = engine.predict(request(), received_at=NOW)
    assert result.results[0].status == PredictionStatus.PREDICTED
    assert result.audit_status == "failed"
    assert "AUDIT_WRITE_FAILED" in result.warnings
    assert len(bundle.calls) == 3


def test_disabled_audit_does_not_touch_sink(tmp_path):
    path = tmp_path / "never-created" / "audit.jsonl"
    bundle = FixtureBundle()
    engine = InferenceRuntime(
        BundleCatalog.from_loaded((bundle,)),
        policy=RuntimePolicy(audit_enabled=False),
        audit_sink=JsonlAuditSink(path),
    )
    result = engine.predict(request(), received_at=NOW)
    assert result.audit_status == "disabled"
    assert not path.parent.exists()


def test_recorder_can_handle_existing_envelope_without_inference():
    bundle = FixtureBundle()
    envelope = InferenceRuntime(BundleCatalog.from_loaded((bundle,))).predict_without_audit(
        request(), received_at=NOW
    )
    result = BestEffortAuditRecorder(FailingSink(), enabled=True).record(envelope)
    assert result.results == envelope.results
