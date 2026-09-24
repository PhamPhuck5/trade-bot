from collections import defaultdict
from collections.abc import Mapping
from datetime import datetime
from hashlib import sha256
from json import dumps

from predict_engine.data import InstrumentKey
from predict_engine.datasets.contracts import (
    DatasetBuildResult,
    DatasetExample,
    FeatureVariant,
    OmittedExample,
)
from predict_engine.features.contracts import FeatureQualityTier, FeatureRow
from predict_engine.labels.contracts import CostModelConfig, LabelConfig
from predict_engine.labels.outcomes import OutcomeSeries, OutcomeUnavailable
from predict_engine.labels.targets import generate_targets

InstrumentTuple = tuple[str, str, str]


def instrument_key(instrument: InstrumentKey) -> InstrumentTuple:
    return instrument.exchange, instrument.market_type, instrument.symbol


def make_base_example_id(
    feature: FeatureRow,
    horizon: int,
    label_version: str,
) -> str:
    identity = dumps(
        [
            *instrument_key(feature.instrument),
            feature.as_of.isoformat(),
            horizon,
            label_version,
        ],
        separators=(",", ":"),
    )
    return sha256(identity.encode("utf-8")).hexdigest()


class DatasetBuilder:
    def __init__(self, labels: LabelConfig, costs: CostModelConfig) -> None:
        self.labels = labels
        self.costs = costs

    def build(
        self,
        feature_variants: tuple[FeatureVariant, ...],
        outcomes: Mapping[InstrumentTuple, OutcomeSeries],
    ) -> DatasetBuildResult:
        examples: list[DatasetExample] = []
        omissions: list[OmittedExample] = []
        groups: dict[
            tuple[InstrumentTuple, datetime], list[FeatureVariant]
        ] = defaultdict(list)
        identities: set[tuple[InstrumentTuple, datetime, str]] = set()
        for variant in feature_variants:
            feature = variant.feature
            identity = (
                instrument_key(feature.instrument),
                feature.as_of,
                variant.variant_id,
            )
            if identity in identities:
                raise ValueError("duplicate_feature_variant")
            identities.add(identity)
            groups[(instrument_key(feature.instrument), feature.as_of)].append(variant)

        for (key, decision_time), variants in sorted(groups.items()):
            variants.sort(key=lambda item: item.variant_id)
            exemplar = variants[0].feature
            series = outcomes.get(key)
            if series is not None and instrument_key(series.instrument) != key:
                raise ValueError("outcome_series_key_mismatch")
            for horizon in self.labels.horizons_minutes:
                base_id = make_base_example_id(
                    exemplar,
                    horizon,
                    self.labels.version,
                )
                if decision_time.second != 0 or decision_time.microsecond != 0:
                    omissions.extend(
                        self._omission(
                            item,
                            base_id,
                            horizon,
                            "decision_time_not_minute_aligned",
                        )
                        for item in variants
                    )
                    continue
                if series is None:
                    omissions.extend(
                        self._omission(
                            item,
                            base_id,
                            horizon,
                            "outcome_series_missing",
                        )
                        for item in variants
                    )
                    continue
                try:
                    window = series.window(decision_time, horizon, self.labels)
                except OutcomeUnavailable as error:
                    omissions.extend(
                        self._omission(item, base_id, horizon, error.code)
                        for item in variants
                    )
                    continue
                targets = generate_targets(window, self.costs)
                for variant in variants:
                    if variant.feature.quality_tier is FeatureQualityTier.UNAVAILABLE:
                        omissions.append(
                            self._omission(
                                variant,
                                base_id,
                                horizon,
                                "feature_row_unavailable",
                            )
                        )
                        continue
                    examples.append(
                        DatasetExample(
                            base_example_id=base_id,
                            feature_variant_id=variant.variant_id,
                            variant_kind=variant.kind,
                            missingness_scenario_id=(
                                variant.missingness_scenario_id
                            ),
                            feature=variant.feature,
                            targets=targets,
                        )
                    )
        return DatasetBuildResult(
            examples=tuple(examples),
            omissions=tuple(omissions),
            label_config=self.labels,
            cost_config=self.costs,
        )

    @staticmethod
    def _omission(
        variant: FeatureVariant,
        base_id: str,
        horizon: int,
        reason: str,
    ) -> OmittedExample:
        return OmittedExample(
            base_example_id=base_id,
            feature_variant_id=variant.variant_id,
            instrument=variant.feature.instrument,
            decision_time=variant.feature.as_of,
            horizon_minutes=horizon,
            reason=reason,
        )
