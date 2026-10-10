import json
import shutil
from types import SimpleNamespace

import pytest

from predict_engine.datasets.artifacts import _json_bytes, _sha256
from predict_engine.features.contracts import (
    FeatureQualityTier,
    FeatureRow,
    FeatureSourceQuality,
    GapProfile,
)
from predict_engine.models import adapters
from predict_engine.models.bundles import load_horizon_bundle
from predict_engine.runtime.bundles import BundleCatalog
from predict_engine.runtime.contracts import ModelRole, PredictionStatus
from predict_engine.runtime.features import pipeline_key
from predict_engine.runtime.service import InferenceRuntime
from tests.support.runtime import NOW, FixtureBundle, metadata_activation
from tests.unit.runtime.test_loading import native_case as native_case
from tests.unit.runtime.test_service import request


@pytest.mark.parametrize("role", list(ModelRole))
@pytest.mark.parametrize("replacement", ["metadata_only", "same_contract_weights"])
@pytest.mark.parametrize("timing", ["before_first_use", "during_load"])
def test_lazy_native_identity_is_pinned_and_failure_never_retries_another_role(
    native_case, tmp_path, monkeypatch, role, replacement, timing
):
    root = tmp_path / "bundle"
    shutil.copytree(native_case.root, root)
    local_case = SimpleNamespace(
        root=root, loaded=native_case.loaded, manifest=native_case.manifest
    )
    bundle = load_horizon_bundle(metadata_activation(tmp_path / "admission", local_case))
    directory = root / "direction" / role
    metadata_path = directory / "native.json"
    original_metadata = json.loads(metadata_path.read_bytes())
    assert original_metadata["best_iteration"] > 1

    def replace_artifact():
        metadata = dict(original_metadata)
        metadata["best_iteration"] = 1
        if replacement == "same_contract_weights":
            booster = native_case.loaded.models["direction"][role].booster
            model_path = directory / metadata["model_file"]
            # LightGBM tree_sizes count bytes; Windows newline translation corrupts the format.
            model_path.write_bytes(booster.model_to_string(num_iteration=1).encode("utf-8"))
            metadata["sha256"] = _sha256(model_path)
        metadata_path.write_bytes(_json_bytes(metadata))

    original_loader = adapters.load_native
    loads = []

    def load_native(path):
        loads.append(path)
        if timing == "during_load":
            replace_artifact()
        return original_loader(path)

    monkeypatch.setattr(adapters, "load_native", load_native)
    if timing == "before_first_use":
        replace_artifact()

    data = native_case.samples[role].slice(0, 1).to_pylist()[0]
    names = [name[3:] for name in data if name.startswith("f__")]
    row = FeatureRow(
        instrument=request().instrument,
        as_of=NOW,
        feature_set_version="market_v1",
        values={n: data[f"f__{n}"] for n in names},
        missing={n: data[f"m__{n}"] for n in names},
        ages_seconds={n: data[f"a__{n}"] for n in names},
        feature_coverage={n: data[f"c__{n}"] for n in names},
        feature_source_quality={n: FeatureSourceQuality.OBSERVED for n in names},
        family_coverage={},
        quality_tier=FeatureQualityTier.FULL,
        gap_profile=GapProfile.NONE,
        quality_reasons=(),
        anchor_time=NOW - (data["decision_time"] - data["anchor_time"]),
    )

    class SuppliedRows:
        def build_required(self, *, batches, instrument, as_of, pipelines):
            result = {}
            for spec in pipelines:
                # The second horizon uses a distinct pure spec and healthy controlled inputs.
                healthy = spec.model_dump(mode="json")["config"] == {"version": "market_v1"}
                selected = (
                    row.model_copy(
                        update={"anchor_time": NOW, "feature_coverage": {n: 1.0 for n in names}}
                    )
                    if healthy
                    else row
                )
                result[pipeline_key(spec)] = selected
            return result

    other = FixtureBundle(horizon=60)
    engine = InferenceRuntime(BundleCatalog.from_loaded((bundle, other)), assembler=SuppliedRows())
    result = engine.predict_without_audit(request(horizons=(5, 60)), received_at=NOW)
    broken, good = result.results
    assert broken.status == PredictionStatus.FAILED
    assert broken.reason == "MODEL_ARTIFACT_UNAVAILABLE"
    assert broken.selected_model_role == role
    assert broken.predictions is None
    assert not bundle._models
    assert good.status == PredictionStatus.PREDICTED
    assert len(loads) == (1 if timing == "during_load" else 0)
    assert all(path == directory for path in loads)
