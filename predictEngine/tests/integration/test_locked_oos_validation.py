from __future__ import annotations

import json
from datetime import timedelta

import pytest

from tests.validation.test_predictions_source import real_native as real_native


def eligible_runtime(tmp_path, monkeypatch, real_native, *, include_simulated=False):
    import pyarrow.parquet as pq

    from predict_engine.data.contracts import CandleRecord, MarketDataBatch
    from predict_engine.simulation.artifacts import file_digest
    from predict_engine.validation.contracts import ArtifactRef
    from tests.validation.test_predictions_source import integrated_source
    from tests.validation.test_preflight_lifecycle import make_eligible, put

    (tmp_path / "seed").mkdir()
    seed = integrated_source(tmp_path / "seed", monkeypatch, real_native)
    # One observed operating variant per decision for capital; all development variants
    # remain eligible. The native source fixture otherwise holds two research variants.
    dataset_path = seed.roots[seed.request.dataset.artifact_id].parent / "dataset.parquet"
    rows = pq.ParquetFile(dataset_path).read().to_pylist()
    values = [
        r
        for r in rows
        if not r["feature_variant_id"].startswith("oos-")
        or r["feature_variant_id"].endswith(
            "PRIMARY" if int(r["feature_variant_id"].split("-")[1]) % 2 == 0 else "FALLBACK"
        )
    ]
    if include_simulated:
        values.extend(
            [
                r
                | dict(
                    feature_variant_id="simulated-gap",
                    variant_kind="simulated_gap",
                    missingness_scenario_id="frozen-source-gap",
                )
                for r in list(values)
                if r["feature_variant_id"].startswith("oos-")
            ]
        )
    (tmp_path / "runtime").mkdir()
    case = make_eligible(
        tmp_path / "runtime",
        monkeypatch,
        dataset_rows=values,
        fixture_minimum_rows=3,
        native_root=real_native.root,
        locked_window_minutes=12,
    )
    raw = json.loads(case.raw.read_bytes())
    from datetime import datetime

    start, end = datetime.fromisoformat(raw["start"]), datetime.fromisoformat(raw["end"])
    records = []
    time = start
    while time + timedelta(minutes=1) <= end:
        records.append(
            CandleRecord(
                open_time=time,
                close_time=time + timedelta(minutes=1),
                received_time=time + timedelta(minutes=1),
                interval_seconds=60,
                open="100",
                high="101",
                low="99",
                close="100",
                base_volume="1",
                quote_volume="100",
                trade_count=1,
                taker_buy_base_volume="0.5",
                taker_buy_quote_volume="50",
                is_closed=True,
                native_source="controlled-fixture",
            )
        )
        time += timedelta(minutes=1)
    batch_path = case.roots["batch"]
    batch = MarketDataBatch(
        input_source="archive_file",
        data_type="candle",
        instrument=dict(exchange="binance", market_type="usd_m_perpetual", symbol="BTCUSDT"),
        records=tuple(records),
        coverage="complete",
        source_cutoff=end,
    )
    put(batch_path, batch.model_dump(mode="json"))
    ref = ArtifactRef(
        artifact_id="batch",
        sha256=file_digest(batch_path),
        kind="market-data-batch",
        schema_version=1,
    )
    raw["batches"][0]["artifact"] = ref.model_dump(mode="json")
    put(case.raw, raw)
    case.request = case.request.model_copy(
        update={
            "raw_snapshot": case.request.raw_snapshot.model_copy(
                update={"sha256": file_digest(case.raw)}
            )
        }
    )
    return case


def test_real_native_first_locked_execution_and_exact_replay_without_refit(
    tmp_path, monkeypatch, real_native
):
    from predict_engine.validation.artifacts import EXPECTED_FILES, load_evaluation
    from predict_engine.validation.runner import run_evaluation
    from tests.validation.support import ENV_SHA, REVISION

    case = eligible_runtime(tmp_path, monkeypatch, real_native, include_simulated=True)
    arguments = dict(
        request=case.request,
        roots=case.roots,
        registry=tmp_path / "registry",
        current_revision=REVISION,
        environment_checksum=ENV_SHA,
        revision_clean=True,
    )
    monkeypatch.setattr(
        "predict_engine.models.adapters.fit", lambda *a, **k: pytest.fail("OOS candidate fit")
    )
    first = run_evaluation(**arguments, output_root=tmp_path / "output")
    assert {p.name for p in first.iterdir()} == EXPECTED_FILES
    monkeypatch.setattr(
        "predict_engine.validation.runner.freeze_comparators",
        lambda *a, **k: pytest.fail("replay refit"),
    )
    replay = run_evaluation(**arguments, output_root=tmp_path / "replay", replay_artifact=first)
    actual, repeated = load_evaluation(first), load_evaluation(replay)
    assert actual.receipt == repeated.receipt
    assert repeated.provenance == "EXACT_REPLAY"
    assert actual.decisions == repeated.decisions
    for name in actual.tables:
        assert actual.tables[name].to_pylist() == repeated.tables[name].to_pylist()
    assert actual.tables["stress_results"].num_rows == len(case.request.stress.scenarios)
    assert any(
        row["path_id"].startswith("scenario-")
        for row in actual.tables["oos_predictions"].to_pylist()
    )

    combined = [
        r
        for r in actual.tables["predictive_metrics"].to_pylist()
        if r["slice_id"] == "combined"
        and r["comparator_id"] == "candidate"
        and r["path_id"] == "natural"
    ]
    assert {r["task"] for r in combined if r["paired_examples"] > 0} == {
        "direction",
        "forward_return",
        "realized_risk",
    }
    comparison = actual.tables["contracted_degradation_comparison"].to_pylist()
    assert any(
        r["row_kind"] == "marginal" and r["economic_paired_examples"] > 0
        for r in comparison
        if r["comparator_id"] == "candidate" and r["path_id"] == "natural"
    )


def test_every_native_comparator_capital_stream_is_unique_before_stress(
    tmp_path, monkeypatch, real_native
):
    from predict_engine.validation.comparators import freeze_comparators
    from predict_engine.validation.predictions import paired_predictions
    from predict_engine.validation.preflight import freeze_manifest
    from predict_engine.validation.source import capital_directions
    from tests.validation.test_preflight_lifecycle import checked, claim

    case = eligible_runtime(tmp_path, monkeypatch, real_native, include_simulated=True)
    checked_case = checked(case)
    references = freeze_comparators(checked_case, tmp_path / "references")
    manifest = freeze_manifest(checked_case, references)
    registry = tmp_path / "registry"
    receipt = claim(manifest, registry)
    predictions = paired_predictions(checked_case, manifest, receipt, registry, references)
    reference_ids = {r.comparator_id for r in references.comparators}
    for path in {p.path_id for p in predictions}:
        groups = {
            c: tuple(p for p in predictions if p.path_id == path and p.comparator_id == c)
            for c in (
                "candidate",
                "direction_only",
                "return_only",
                "diagnostic_primary",
                "NO_PREDICTION",
            )
        }
        groups["baseline"] = tuple(
            p.model_copy(update={"comparator_id": "baseline"})
            for p in predictions
            if p.path_id == path and p.comparator_id in reference_ids
        )
        for name, selected in groups.items():
            try:
                actual = capital_directions(selected)
            except ValueError:
                pytest.fail(
                    str(
                        (
                            name,
                            path,
                            [
                                (
                                    p.base_example_id,
                                    p.feature_variant_id,
                                    p.role,
                                    p.prediction_status,
                                    p.path_id,
                                )
                                for p in selected
                                if p.task == "direction"
                            ],
                        )
                    )
                )
            assert len({(p.decision_time, p.symbol) for p in actual}) == len(actual)
