from datetime import UTC, datetime, timedelta

import pytest

from predict_engine.simulation.contracts import (
    DevelopmentFold,
    ExecutionBar,
    FundingCoverage,
    FundingEvent,
    InputLineage,
    PredictionEvent,
    ReplayInputs,
    SimulationError,
)
from predict_engine.simulation.inputs import validate_inputs

T = datetime(2026, 1, 2, tzinfo=UTC)


def replay(**changes):
    fold = DevelopmentFold(
        fold_id="f1",
        train_end=T - timedelta(days=1),
        validation_start=T,
        validation_end=T + timedelta(days=1),
        sealed_start=T + timedelta(days=2),
    )
    prediction = PredictionEvent(
        decision_time=T,
        available_time=T,
        fold_id="f1",
        instrument="BTC",
        market_type="usd_m_perpetual",
        horizon_minutes=5,
        path_id="natural",
        role="primary",
        status="PASS",
        fused_score=0.2,
        base_example_id="e1",
        variant_id="v1",
    )
    return ReplayInputs(
        **(
            dict(
                fold=fold,
                horizon_minutes=5,
                path_id="natural",
                universe=("BTC",),
                predictions=(prediction,),
                bars=(
                    ExecutionBar(
                        instrument="BTC",
                        bar_start=T,
                        available_time=T + timedelta(minutes=1),
                        vwap=100.0,
                    ),
                ),
                funding=(),
                funding_coverage=(),
                lineage=InputLineage(
                    dataset_id="dataset-1",
                    dataset_sha256="a" * 64,
                    fold_manifest_id="folds-1",
                    fold_manifest_sha256="b" * 64,
                    bundle_id="bundle-1",
                    bundle_sha256="c" * 64,
                    source_status="DIAGNOSTIC_RESOURCE_REJECTED",
                ),
            )
            | changes
        )
    )


def check_code(inputs, code):
    with pytest.raises(SimulationError) as caught:
        validate_inputs(inputs)
    assert caught.value.code == code


def test_valid_and_empty_inputs():
    validate_inputs(replay())
    validate_inputs(replay(predictions=(), bars=()))


@pytest.mark.parametrize(
    "changes,code",
    [
        ({"path_id": "other"}, "BUNDLE_MANIFEST_MISMATCH"),
        ({"fold_id": "other"}, "FOLD_MANIFEST_MISMATCH"),
        ({"instrument": "ETH"}, "BUNDLE_MANIFEST_MISMATCH"),
        ({"horizon_minutes": 15}, "BUNDLE_MANIFEST_MISMATCH"),
        ({"fused_score": float("inf")}, "BUNDLE_MANIFEST_MISMATCH"),
        ({"decision_time": T + timedelta(seconds=1)}, "BUNDLE_MANIFEST_MISMATCH"),
        ({"available_time": T + timedelta(seconds=1)}, "FUTURE_FILL_LEAKAGE_DETECTED"),
        ({"decision_time": T - timedelta(minutes=1)}, "FOLD_MANIFEST_MISMATCH"),
        ({"decision_time": T + timedelta(days=2)}, "LOCKED_OOS_ACCESS_DENIED"),
    ],
)
def test_prediction_guards(changes, code):
    inputs = replay()
    check_code(
        inputs.model_copy(
            update={"predictions": (inputs.predictions[0].model_copy(update=changes),)}
        ),
        code,
    )


def test_duplicate_and_unordered_predictions():
    inputs = replay()
    event = inputs.predictions[0]
    check_code(replay(predictions=(event, event)), "PREDICTION_ORDER_INVALID")
    later = event.model_copy(
        update={
            "decision_time": T + timedelta(minutes=1),
            "available_time": T + timedelta(minutes=1),
        }
    )
    check_code(replay(predictions=(later, event)), "PREDICTION_ORDER_INVALID")


@pytest.mark.parametrize("kind", ["bar", "funding", "coverage"])
def test_sealed_nonprediction_events_rejected(kind):
    sealed = T + timedelta(days=2)
    if kind == "bar":
        inputs = replay(
            bars=(
                ExecutionBar(
                    instrument="BTC",
                    bar_start=sealed,
                    available_time=sealed + timedelta(minutes=1),
                    vwap=100.0,
                ),
            )
        )
    elif kind == "funding":
        inputs = replay(
            funding=(
                FundingEvent(
                    instrument="BTC",
                    event_time=sealed,
                    available_time=sealed,
                    rate=0.001,
                    source_ref="payment-1",
                ),
            )
        )
    else:
        inputs = replay(
            funding_coverage=(
                FundingCoverage(
                    instrument="BTC", start=T, end=sealed, complete=True, source_ref="payment-1"
                ),
            )
        )
    check_code(inputs, "LOCKED_OOS_ACCESS_DENIED")


def test_bar_must_be_available_only_when_complete():
    inputs = replay()
    check_code(
        replay(bars=(inputs.bars[0].model_copy(update={"available_time": T}),)),
        "FUTURE_FILL_LEAKAGE_DETECTED",
    )


@pytest.mark.parametrize("kind", ["bar", "funding"])
def test_duplicate_materialized_events(kind):
    if kind == "bar":
        event = replay().bars[0]
        inputs = replay(bars=(event, event))
    else:
        event = FundingEvent(
            instrument="BTC", event_time=T, available_time=T, rate=0.001, source_ref="payment-1"
        )
        inputs = replay(funding=(event, event))
    check_code(inputs, "PREDICTION_ORDER_INVALID")


@pytest.mark.parametrize(
    "changes",
    [
        dict(vwap=float("nan")),
        dict(vwap=-1.0),
        dict(bar_start=T + timedelta(seconds=1)),
        dict(instrument="ETH"),
    ],
)
def test_bar_contract_guards(changes):
    inputs = replay()
    check_code(
        replay(bars=(inputs.bars[0].model_copy(update=changes),)), "BUNDLE_MANIFEST_MISMATCH"
    )


def test_funding_future_availability_and_nonfinite_rate():
    payment = FundingEvent(
        instrument="BTC",
        event_time=T,
        available_time=T + timedelta(minutes=1),
        rate=0.001,
        source_ref="payment-1",
    )
    check_code(replay(funding=(payment,)), "FUTURE_FILL_LEAKAGE_DETECTED")
    payment = payment.model_copy(update={"available_time": T, "rate": float("nan")})
    check_code(replay(funding=(payment,)), "BUNDLE_MANIFEST_MISMATCH")


def test_lineage_is_required_and_transport_metadata_is_forbidden():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        InputLineage()
    with pytest.raises(ValidationError):
        replay().lineage.model_validate(
            dict(replay().lineage.model_dump(), url="https://example.com")
        )


def test_terminal_available_time_can_equal_validation_end():
    inputs = replay()
    end = inputs.fold.validation_end
    validate_inputs(
        replay(
            bars=(
                ExecutionBar(
                    instrument="BTC",
                    bar_start=end - timedelta(minutes=1),
                    available_time=end,
                    vwap=100.0,
                ),
            )
        )
    )


def test_available_time_at_sealed_boundary_has_priority():
    inputs = replay()
    event = inputs.predictions[0].model_copy(update={"available_time": inputs.fold.sealed_start})
    check_code(replay(predictions=(event,)), "LOCKED_OOS_ACCESS_DENIED")
