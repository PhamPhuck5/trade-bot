import pytest

from predict_engine.models.bundles import load_horizon_bundle
from predict_engine.runtime.bundles import BundleCatalog
from predict_engine.runtime.contracts import ModelRole, PredictionStatus, TaskName
from predict_engine.runtime.features import PredictorProjector
from predict_engine.runtime.service import InferenceRuntime
from tests.support.runtime import NOW, FixtureBundle, metadata_activation
from tests.unit.runtime.test_service import replay, request
from tests.validation.native_fixture import tiny_native_package


@pytest.fixture(scope="module")
def native_case(tmp_path_factory):
    return tiny_native_package(tmp_path_factory.mktemp("phase7-parity-native"))


@pytest.mark.parametrize("role", list(ModelRole))
def test_native_task_and_fusion_outputs_equal_frozen_offline_adapters(native_case, tmp_path, role):
    bundle = load_horizon_bundle(metadata_activation(tmp_path, native_case))
    source = native_case.samples[role].slice(0, 1)
    offline = native_case.loaded.predict(source, role)
    outputs = {}
    for task in TaskName:
        c = bundle.capabilities.bindings[task][role].contract
        vector = tuple(source[name][0].as_py() for name in c.predictor_columns)
        outputs[task] = bundle.predict_task(task, role, vector)
    assert outputs[TaskName.DIRECTION].probabilities == pytest.approx(
        tuple(
            offline["tasks"]["direction"][col][0].as_py()
            for col in ("prob_down", "prob_flat", "prob_up")
        )
    )
    assert outputs[TaskName.FORWARD_RETURN].expected_forward_return == pytest.approx(
        offline["tasks"]["forward_return"]["evaluated_prediction"][0].as_py()
    )
    assert outputs[TaskName.REALIZED_RISK].predicted_realized_risk == pytest.approx(
        offline["tasks"]["realized_risk"]["evaluated_prediction"][0].as_py()
    )
    assert bundle.fuse(role, outputs) == pytest.approx(offline["fusion"][0]["score"])
    assert all(r == role for _, r in bundle._models)


def test_public_runtime_replay_and_source_transport_parity():
    from predict_engine.data.contracts import InputSource

    bundle = FixtureBundle()
    engine = InferenceRuntime(BundleCatalog.from_loaded((bundle,)))
    req = request()
    first = engine.predict(req, received_at=NOW)
    assert replay(first) == replay(engine.predict(req, received_at=NOW))
    archived = req.model_copy(
        update={
            "batches": tuple(
                b.model_copy(update={"input_source": InputSource.ARCHIVE_FILE}) for b in req.batches
            )
        }
    )
    other = engine.predict(archived, received_at=NOW)
    assert first.results[0].predictions == other.results[0].predictions
    assert first.results[0].selected_model_role == other.results[0].selected_model_role
    assert first.results[0].status == PredictionStatus.PREDICTED


def test_native_anomaly_reuses_its_frozen_processing_and_health(native_case, tmp_path):
    from predict_engine.features.contracts import (
        FeatureQualityTier,
        FeatureRow,
        FeatureSourceQuality,
        GapProfile,
    )

    bundle = load_horizon_bundle(metadata_activation(tmp_path, native_case))
    for role in ModelRole:
        source = native_case.samples[role].slice(0, 1)
        data = source.to_pylist()[0]
        names = [name[3:] for name in source.column_names if name.startswith("f__")]
        row = FeatureRow(
            instrument=request().instrument,
            as_of=data["decision_time"],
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
            anchor_time=data["anchor_time"],
        )
        c = bundle.capabilities.anomaly_bindings[role].contract
        vector = PredictorProjector().project(row, c.predictor_columns)
        actual = bundle.score_anomaly(role, row, vector)
        expected = native_case.loaded.predict(source, role)["anomaly"]
        assert actual.state == expected["anomaly_state"][0]
        assert actual.score == pytest.approx(expected["anomaly_score"][0])
