from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from math import ceil
from typing import Any

from pydantic import JsonValue

from predict_engine.data.contracts import InstrumentKey, MarketType
from predict_engine.experiments.contracts import ModelInputContract
from predict_engine.features import FeaturePipeline, FeatureSetConfig, PointInTimeView
from predict_engine.features.trade_activity import NAMES as TRADE_ACTIVITY_NAMES
from predict_engine.runtime.contracts import InputRequirementSpec, PipelineSpec

type PipelineFactory = Callable[[dict[str, Any]], FeaturePipeline]


class FeaturePipelineRegistry:
    def __init__(self, factories: dict[tuple[str, str], PipelineFactory]) -> None:
        self._factories = dict(factories)

    @classmethod
    def default(cls) -> FeaturePipelineRegistry:
        return cls(
            {
                ("market", "market_v1"): lambda config: FeaturePipeline(
                    FeatureSetConfig.model_validate(config)
                )
            }
        )

    def create(self, spec: PipelineSpec) -> FeaturePipeline:
        try:
            factory = self._factories[spec.implementation_id, spec.version]
        except KeyError:
            raise ValueError("MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE") from None
        return factory(spec.model_dump(mode="json")["config"])

    def validate(self, spec: PipelineSpec, contract: ModelInputContract) -> None:
        pipeline = self.create(spec)
        if pipeline.config.version != spec.version or contract.feature_version != spec.version:
            raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
        # Ask the implemented builder for its actual schema, not a fixed feature allowlist.
        row = pipeline.build(
            PointInTimeView(),
            InstrumentKey(
                exchange="binance", market_type=MarketType.USD_M_PERPETUAL, symbol="BTCUSDT"
            ),
            datetime(2026, 1, 1, tzinfo=UTC),
        )
        if not {r.name for r in contract.rules} <= set(row.values):
            raise ValueError("MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE")

    def requirements(
        self, spec: PipelineSpec, contract: ModelInputContract
    ) -> tuple[InputRequirementSpec, ...]:
        self.validate(spec, contract)
        config = self.create(spec).config
        names = {r.name for r in contract.rules}
        required_names: list[JsonValue] = [name for name in sorted(names)]
        specs = [
            InputRequirementSpec(
                requirement_id="price-anchor-and-bars",
                kind="market_series_v1",
                schema_version="market_data_batch_v1",
                parameters={
                    "instrument_binding": "request",
                    "data_types_any_of": ["agg_trade", "market_statistics"]
                    if names.intersection(TRADE_ACTIVITY_NAMES)
                    else ["agg_trade", "candle", "market_statistics"],
                    "required_feature_names": required_names,
                    "lookback_minutes": config.maximum_lookback_minutes + 1,
                    "availability_policy": contract.source_time_policy,
                },
            )
        ]
        for prefix, kind in (
            ("funding_", "funding"),
            ("oi_", "open_interest"),
            ("open_interest", "open_interest"),
        ):
            if any(n.startswith(prefix) for n in names):
                specs.append(
                    InputRequirementSpec(
                        requirement_id=kind,
                        kind="market_series_v1",
                        schema_version="market_data_batch_v1",
                        parameters={
                            "instrument_binding": "request",
                            "data_types_any_of": [kind],
                            "lookback_minutes": max(
                                config.maximum_lookback_minutes + 1,
                                ceil(max(r.maximum_age_seconds for r in contract.rules) / 60) + 1,
                            ),
                            "include_last_observation_before_start": True,
                            "availability_policy": contract.source_time_policy,
                        },
                    )
                )
        for symbol in config.context_symbols:
            if any(n.startswith(f"ctx_{symbol}_") for n in names):
                specs.append(
                    InputRequirementSpec(
                        requirement_id=f"context-{symbol}",
                        kind="market_series_v1",
                        schema_version="market_data_batch_v1",
                        parameters={
                            "instrument_binding": "context_symbol",
                            "symbol": symbol,
                            "data_types_any_of": ["agg_trade", "candle", "market_statistics"],
                            "lookback_minutes": config.maximum_lookback_minutes + 1,
                            "availability_policy": contract.source_time_policy,
                        },
                    )
                )
        return tuple(specs)
