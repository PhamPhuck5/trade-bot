from __future__ import annotations

from typing import Literal

from pydantic import Field, model_validator

from predict_engine.data import InstrumentKey, MarketType
from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.features.contracts import FeatureSetConfig
from predict_engine.features.missingness import MissingnessScenario
from predict_engine.labels.contracts import CostModelConfig, LabelConfig


def _target_instruments() -> tuple[InstrumentKey, ...]:
    return (
        InstrumentKey(
            exchange="binance",
            market_type=MarketType.USD_M_PERPETUAL,
            symbol="BTCUSDT",
        ),
    )


def _context_instruments() -> tuple[InstrumentKey, ...]:
    return tuple(
        InstrumentKey(
            exchange="binance",
            market_type=MarketType.USD_M_PERPETUAL,
            symbol=symbol,
        )
        for symbol in ("ETHUSDT", "SOLUSDT")
    )


class DatasetPreparationConfig(FrozenModel):
    target_instruments: tuple[InstrumentKey, ...] = Field(
        default_factory=_target_instruments,
        min_length=1,
    )
    context_instruments: tuple[InstrumentKey, ...] = Field(
        default_factory=_context_instruments
    )
    decision_start: UtcDateTime | None = None
    decision_end: UtcDateTime | None = None
    feature_config: FeatureSetConfig = Field(default_factory=FeatureSetConfig)
    labels: LabelConfig = Field(default_factory=LabelConfig)
    costs: CostModelConfig = Field(default_factory=CostModelConfig)
    scenarios: tuple[MissingnessScenario, ...] = ()
    scenario_set_version: str = Field(default="gap_scenarios_v1", min_length=1)
    shard_kind: Literal["calendar_month"] = "calendar_month"
    source_batch_rows: int = Field(default=50_000, gt=0, le=250_000)
    max_dataset_bytes: int = Field(default=26_843_545_600, gt=0)

    @model_validator(mode="after")
    def validate_instruments_and_bounds(self) -> DatasetPreparationConfig:
        target_keys = [item.model_dump_json() for item in self.target_instruments]
        context_keys = [item.model_dump_json() for item in self.context_instruments]
        if len(set(target_keys)) != len(target_keys):
            raise ValueError("target_instruments_must_be_unique")
        if len(set(context_keys)) != len(context_keys):
            raise ValueError("context_instruments_must_be_unique")
        if set(target_keys) & set(context_keys):
            raise ValueError("target_and_context_instruments_must_not_overlap")
        if self.feature_config.context_symbols != self.context_symbols:
            raise ValueError("feature_context_symbols_must_match_context_instruments")
        if (
            self.decision_start is not None
            and self.decision_end is not None
            and self.decision_start >= self.decision_end
        ):
            raise ValueError("decision_start_must_precede_end")
        return self

    @classmethod
    def canonical(cls) -> DatasetPreparationConfig:
        return cls()

    @property
    def target_symbols(self) -> tuple[str, ...]:
        return tuple(item.symbol for item in self.target_instruments)

    @property
    def context_symbols(self) -> tuple[str, ...]:
        return tuple(item.symbol for item in self.context_instruments)

    @property
    def maximum_feature_lookback_minutes(self) -> int:
        return self.feature_config.maximum_lookback_minutes

    @property
    def effective_lookahead_minutes(self) -> int:
        return self.labels.effective_lookahead_minutes
