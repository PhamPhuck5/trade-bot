from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from predict_engine.data import (
    CandleRecord,
    CoverageState,
    DataKind,
    InputSource,
    InstrumentKey,
    MarketDataBatch,
    MarketType,
)
from predict_engine.datasets.contracts import FeatureVariantKind
from predict_engine.datasets.materialization import (
    ShardMaterializer,
    make_simulated_variant,
)
from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig
from predict_engine.datasets.shards import DecisionShard
from predict_engine.features.contracts import FeatureQualityTier, GapProfile
from predict_engine.features.missingness import MissingnessScenario
from tests.support.phase3 import feature_row

BTC = InstrumentKey(
    exchange="binance",
    market_type=MarketType.USD_M_PERPETUAL,
    symbol="BTCUSDT",
)


def _candle(open_time: datetime, index: int, future_shift: int = 0) -> CandleRecord:
    value = Decimal(100 + index + future_shift)
    return CandleRecord(
        interval_seconds=60,
        open_time=open_time,
        close_time=open_time + timedelta(minutes=1),
        open=value,
        high=value + 1,
        low=value - 1,
        close=value,
        base_volume=Decimal("10"),
        quote_volume=value * 10,
        trade_count=10,
        taker_buy_base_volume=Decimal("6"),
        taker_buy_quote_volume=value * 6,
        is_closed=True,
        native_source="fixture",
        received_time=open_time + timedelta(minutes=1),
    )


def _inputs(
    start: datetime,
    *,
    count: int = 122,
    future_shift: int = 0,
    split_at: int | None = None,
) -> tuple[MarketDataBatch, ...]:
    decision = start + timedelta(minutes=60)
    records = tuple(
        _candle(
            start + timedelta(minutes=index),
            index,
            future_shift if start + timedelta(minutes=index) >= decision else 0,
        )
        for index in range(count)
    )
    parts = (records,) if split_at is None else (records[:split_at], records[split_at:])
    return tuple(
        MarketDataBatch(
            input_source=InputSource.HISTORIAN_EXPORT,
            data_type=DataKind.CANDLE,
            instrument=BTC,
            records=part,
            coverage=CoverageState.COMPLETE,
            source_cutoff=start + timedelta(minutes=count),
        )
        for part in parts
        if part
    )


def _shard(start: datetime) -> DecisionShard:
    decision = start + timedelta(minutes=60)
    return DecisionShard(
        decision_start=decision,
        decision_end=decision + timedelta(minutes=1),
        load_start=start,
        load_end=decision + timedelta(minutes=62),
    )


def test_materializer_builds_all_horizons_from_one_minute_candles() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)

    materialized = ShardMaterializer().materialize(
        _inputs(start),
        _shard(start),
        DatasetPreparationConfig.canonical(),
    )

    assert materialized.candidate_decision_count == 1
    assert {row.targets.horizon_minutes for row in materialized.result.examples} == {
        5,
        15,
        60,
    }
    assert all(
        record.interval_seconds not in {300, 900}
        for batch in _inputs(start)
        for record in batch.records
        if isinstance(record, CandleRecord)
    )


def test_future_mutation_changes_targets_but_not_point_in_time_features() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    materializer = ShardMaterializer()
    config = DatasetPreparationConfig.canonical()

    baseline = materializer.materialize(_inputs(start), _shard(start), config)
    shifted = materializer.materialize(
        _inputs(start, future_shift=10_000),
        _shard(start),
        config,
    )

    assert (
        baseline.result.examples[0].feature.model_dump_json()
        == shifted.result.examples[0].feature.model_dump_json()
    )
    assert [item.targets for item in baseline.result.examples] != [
        item.targets for item in shifted.result.examples
    ]


def test_incomplete_strict_outcome_omits_only_unavailable_horizon() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)

    materialized = ShardMaterializer().materialize(
        _inputs(start, count=120),
        _shard(start),
        DatasetPreparationConfig.canonical(),
    )

    assert {item.targets.horizon_minutes for item in materialized.result.examples} == {5, 15}
    assert {(item.horizon_minutes, item.reason) for item in materialized.result.omissions} == {
        (60, "outcome_tail_incomplete")
    }


def test_physical_input_batch_partition_does_not_change_logical_result() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    materializer = ShardMaterializer()
    config = DatasetPreparationConfig.canonical()

    one = materializer.materialize(_inputs(start), _shard(start), config)
    split = materializer.materialize(
        _inputs(start, split_at=47),
        _shard(start),
        config,
    )

    assert one.model_dump_json() == split.model_dump_json()


def test_simulated_variant_id_depends_on_logical_scenario_not_shard_position() -> None:
    decision = datetime(2026, 1, 1, tzinfo=UTC)
    feature = feature_row(
        decision,
        FeatureQualityTier.DEGRADED,
        GapProfile.MISSING_FUNDING,
    )
    scenario = MissingnessScenario(
        scenario_id="funding_outage_v1",
        expected_gap_profile=GapProfile.MISSING_FUNDING,
        start=decision - timedelta(minutes=10),
        end=decision,
        data_types=frozenset({DataKind.FUNDING}),
    )

    first = make_simulated_variant(feature, scenario, "gap_scenarios_v1")
    second = make_simulated_variant(feature, scenario, "gap_scenarios_v1")

    assert first == second
    assert first.kind is FeatureVariantKind.SIMULATED_GAP
    assert first.missingness_scenario_id == scenario.scenario_id
