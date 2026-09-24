from collections.abc import Iterable

from pydantic import Field

from predict_engine.data import CoverageState, DataGap, DataKind, MarketDataBatch
from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.features.contracts import GapProfile
from predict_engine.features.point_in_time import record_time


class MissingnessScenario(FrozenModel):
    scenario_id: str = Field(min_length=1)
    expected_gap_profile: GapProfile
    start: UtcDateTime
    end: UtcDateTime
    data_types: frozenset[DataKind]
    symbols: frozenset[str] = frozenset()


def apply_missingness(
    batches: Iterable[MarketDataBatch],
    scenario: MissingnessScenario,
) -> tuple[MarketDataBatch, ...]:
    output: list[MarketDataBatch] = []
    for batch in batches:
        selected_symbol = (
            not scenario.symbols or batch.instrument.symbol in scenario.symbols
        )
        selected_kind = batch.data_type in scenario.data_types
        if not selected_symbol or not selected_kind:
            output.append(batch)
            continue
        kept = tuple(
            record
            for record in batch.records
            if not scenario.start <= record_time(record) < scenario.end
        )
        if len(kept) == len(batch.records):
            output.append(batch)
            continue
        gap = DataGap(
            start=scenario.start,
            end=scenario.end,
            reason=f"simulated:{scenario.scenario_id}",
        )
        output.append(
            batch.model_copy(
                update={
                    "records": kept,
                    "coverage": (
                        CoverageState.PARTIAL if kept else CoverageState.MISSING
                    ),
                    "gaps": (*batch.gaps, gap),
                }
            )
        )
    return tuple(output)
