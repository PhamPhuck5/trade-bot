from datetime import datetime, timedelta

from predict_engine.data import DataGap, DataKind, InstrumentKey
from predict_engine.features.context import build_context_fragments
from predict_engine.features.contracts import (
    FeatureRow,
    FeatureSetConfig,
    FeatureSourceQuality,
)
from predict_engine.features.core import build_core_fragments
from predict_engine.features.minute_bars import (
    MinuteBar,
    MinuteBarBuilder,
    completed_minute_end,
)
from predict_engine.features.point_in_time import PointInTimeView
from predict_engine.features.quality import (
    CORE_FAMILIES,
    classify_gap_profile,
    classify_quality,
)
from predict_engine.features.trade_activity import build_trade_activity_fragment

CORE_DATA_KINDS = frozenset(
    {DataKind.AGG_TRADE, DataKind.CANDLE, DataKind.MARKET_STATISTICS}
)


def _gap_has_uncovered_minute(
    gap: DataGap,
    bars: tuple[MinuteBar, ...],
    start: datetime,
    end: datetime,
) -> bool:
    cursor = completed_minute_end(max(gap.start, start))
    gap_end = min(gap.end, end)
    complete_minutes = {
        bar.start for bar in bars if bar.coverage_ratio == 1.0
    }
    while cursor < gap_end:
        if cursor not in complete_minutes:
            return True
        cursor += timedelta(minutes=1)
    return False


class FeaturePipeline:
    def __init__(self, config: FeatureSetConfig | None = None) -> None:
        self.config = config or FeatureSetConfig()
        self.minute_builder = MinuteBarBuilder()

    def build(
        self,
        view: PointInTimeView,
        instrument: InstrumentKey,
        as_of: datetime,
    ) -> FeatureRow:
        bars = self.minute_builder.build(
            view,
            instrument,
            as_of,
            self.config.maximum_lookback_minutes + 1,
        )
        fragments = (
            *build_core_fragments(bars, as_of, self.config),
            build_trade_activity_fragment(bars, as_of),
        )
        fragments += build_context_fragments(
            view,
            self.minute_builder,
            instrument,
            as_of,
            self.config,
        )
        anchor = bars[-1] if bars else None
        anchor_age = None if anchor is None else (as_of - anchor.end).total_seconds()
        window_end = completed_minute_end(as_of)
        start = window_end - timedelta(
            minutes=self.config.maximum_lookback_minutes
        )
        has_gap = any(
            start <= bar.start
            and bar.end <= window_end
            and bar.coverage_ratio < 1.0
            for bar in bars
        )
        if not has_gap:
            known_gaps = view.gaps_overlapping(
                instrument,
                start,
                window_end,
                CORE_DATA_KINDS,
                as_of=as_of,
            )
            has_gap = any(
                _gap_has_uncovered_minute(gap, bars, start, window_end)
                for gap in known_gaps
            )
        family_coverage = {
            fragment.family: min(
                (
                    0.0 if fragment.missing[name] else feature_coverage
                    for name, feature_coverage in fragment.coverage.items()
                ),
                default=0.0,
            )
            for fragment in fragments
        }
        gap_profile = classify_gap_profile(
            family_coverage=family_coverage,
            has_core_gap=has_gap,
            anchor_age_seconds=anchor_age,
            config=self.config,
        )
        tier, reasons = classify_quality(
            anchor_age_seconds=anchor_age,
            core_family_coverage={
                family: family_coverage.get(family, 0.0) for family in CORE_FAMILIES
            },
            has_core_gap=has_gap,
            gap_profile=gap_profile,
            config=self.config,
        )
        values: dict[str, float] = {}
        missing: dict[str, bool] = {}
        ages: dict[str, float | None] = {}
        coverage: dict[str, float] = {}
        source_quality: dict[str, FeatureSourceQuality] = {}
        for fragment in fragments:
            overlap = set(values).intersection(fragment.values)
            if overlap:
                raise ValueError(f"duplicate_feature_names:{sorted(overlap)}")
            values.update(fragment.values)
            missing.update(fragment.missing)
            ages.update(fragment.ages_seconds)
            coverage.update(fragment.coverage)
            source_quality.update(fragment.source_quality)
        return FeatureRow(
            instrument=instrument,
            as_of=as_of,
            feature_set_version=self.config.version,
            values=dict(sorted(values.items())),
            missing=dict(sorted(missing.items())),
            ages_seconds=dict(sorted(ages.items())),
            feature_coverage=dict(sorted(coverage.items())),
            feature_source_quality=dict(sorted(source_quality.items())),
            family_coverage=family_coverage,
            quality_tier=tier,
            gap_profile=gap_profile,
            quality_reasons=reasons,
            anchor_time=None if anchor is None else anchor.end,
        )
