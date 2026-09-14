"""Validation for duration-specific statistics retention."""

from dataclasses import dataclass, field

from historian.domain.statistics import DIRECT_PARENTS, DurationCode

DEFAULT_STATISTICS_RETENTION: dict[DurationCode, int | None] = {
    duration: None for duration in DurationCode
}


@dataclass(frozen=True, slots=True)
class StatisticsRetentionPolicy:
    days: dict[DurationCode, int | None] = field(
        default_factory=lambda: dict(DEFAULT_STATISTICS_RETENTION)
    )

    def validate(self) -> None:
        if set(self.days) != set(DurationCode):
            raise ValueError("statistics_retention_duration_keys")
        if any(
            days is not None and (type(days) is not int or days <= 0) for days in self.days.values()
        ):
            raise ValueError("statistics_retention_ttl_must_be_positive")

        for child, parents in DIRECT_PARENTS.items():
            child_days = self.days[child]
            for parent in parents:
                parent_days = self.days[parent]
                if parent_days is not None and (child_days is None or parent_days < child_days):
                    raise ValueError("statistics_retention_parent_too_short")
