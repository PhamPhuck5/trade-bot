"""Reversible readiness state derived from components and stream evidence."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime

from historian.runtime.models import (
    DataHealthSnapshot,
    OperationalHealthSnapshot,
    ReadinessSnapshot,
    StartupPhase,
    StorageHealthSnapshot,
    StreamHealthSnapshot,
    StreamPhase,
    StreamProgress,
    StreamRequirement,
)


@dataclass(frozen=True, slots=True)
class StreamStateSnapshot:
    stream_key: str
    requirement: StreamRequirement
    progress: StreamProgress


def stream_is_current(
    requirement: StreamRequirement, progress: StreamProgress, now: datetime
) -> bool:
    """Apply the runtime's complete current-and-fresh stream predicate."""

    return (
        _has_current_evidence(progress)
        and progress.committed_watermark is not None
        and (now - progress.committed_watermark).total_seconds()
        <= requirement.max_lag_seconds + requirement.disconnect_grace_seconds
    )


def _has_current_evidence(progress: StreamProgress) -> bool:
    return (
        progress.phase is StreamPhase.CURRENT
        and progress.subscribed
        and progress.first_valid_persisted
        and progress.catchup_complete
        and progress.committed_watermark is not None
        and progress.source_watermark is not None
        and progress.committed_watermark >= progress.source_watermark
    )


class ReadinessRegistry:
    def __init__(self, *, recovery_stable_seconds: int) -> None:
        self._lock = asyncio.Lock()
        self._components: dict[str, tuple[bool, bool, str | None]] = {}
        self._requirements: dict[str, StreamRequirement] = {}
        self._progress: dict[str, StreamProgress] = {}
        self._stable_seconds = recovery_stable_seconds
        self._clear_since: datetime | None = None
        self._data_issues: dict[str, tuple[str, ...]] = {}
        self._hot_gaps: frozenset[str] = frozenset()
        self._storage_details: dict[str, object] = {}
        self._ever_ready = False
        self._snapshot = ReadinessSnapshot(
            ready=False,
            startup_phase=StartupPhase.INITIALIZING,
            checked_at=datetime.now(UTC),
            blockers=("runtime_initializing",),
            required_streams_current=0,
            required_streams_total=0,
            optional_streams_failed=0,
        )

    async def register_component(self, name: str, *, required: bool) -> None:
        async with self._lock:
            self._components[name] = (required, False, "component_initializing")
            if required:
                self._force_unready(f"component_unhealthy:{name}")

    async def set_component(
        self, name: str, *, healthy: bool, reason_code: str | None = None
    ) -> None:
        async with self._lock:
            required = self._components.get(name, (True, False, None))[0]
            self._components[name] = (required, healthy, reason_code)
            if required and not healthy:
                self._force_unready(reason_code or f"component_unhealthy:{name}")

    async def register_stream(self, requirement: StreamRequirement) -> None:
        async with self._lock:
            if requirement.stream_key in self._requirements:
                raise ValueError(f"duplicate stream key: {requirement.stream_key}")
            self._requirements[requirement.stream_key] = requirement
            if requirement.required_for_ready:
                self._force_unready(f"stream_not_current:{requirement.stream_key}")

    async def update_stream(self, stream_key: str, progress: StreamProgress) -> None:
        async with self._lock:
            if stream_key not in self._requirements:
                raise KeyError(stream_key)
            self._progress[stream_key] = progress
            requirement = self._requirements[stream_key]
            if requirement.required_for_ready and progress.phase in {
                StreamPhase.FAILED,
                StreamPhase.STALE,
                StreamPhase.STOPPED,
            }:
                self._force_unready(progress.reason_code or f"stream_failed:{stream_key}")

    async def set_startup_phase(self, phase: StartupPhase) -> None:
        async with self._lock:
            self._snapshot = ReadinessSnapshot(
                ready=self._snapshot.ready,
                startup_phase=phase,
                checked_at=self._snapshot.checked_at,
                blockers=self._snapshot.blockers,
                required_streams_current=self._snapshot.required_streams_current,
                required_streams_total=self._snapshot.required_streams_total,
                optional_streams_failed=self._snapshot.optional_streams_failed,
            )

    async def evaluate(self, now: datetime) -> ReadinessSnapshot:
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("readiness evaluation requires timezone-aware now")
        async with self._lock:
            blockers: list[str] = []
            for name, (required, healthy, reason) in self._components.items():
                if required and not healthy:
                    blockers.append(reason or f"component_unhealthy:{name}")

            required_total = 0
            required_current = 0
            optional_failed = 0
            for key, requirement in self._requirements.items():
                state = self._progress.get(key)
                if not requirement.required_for_ready:
                    if state is not None and state.phase in {StreamPhase.FAILED, StreamPhase.STALE}:
                        optional_failed += 1
                    continue
                required_total += 1
                if key in self._hot_gaps:
                    blockers.append(f"stream_hot_gap:{key}")
                    continue
                if state is None or not _has_current_evidence(state):
                    blockers.append(f"stream_not_current:{key}")
                    continue
                if not stream_is_current(requirement, state, now):
                    blockers.append(f"stream_stale:{key}")
                    continue
                required_current += 1

            ready = self._snapshot.ready
            if blockers:
                ready = False
                self._clear_since = None
            elif not ready:
                if self._clear_since is None:
                    self._clear_since = now
                ready = (now - self._clear_since).total_seconds() >= self._stable_seconds

            phase = StartupPhase.READY if ready else self._snapshot.startup_phase
            if blockers and phase is StartupPhase.READY:
                phase = StartupPhase.DEGRADED
            self._snapshot = ReadinessSnapshot(
                ready=ready,
                startup_phase=phase,
                checked_at=now,
                blockers=tuple(sorted(set(blockers))),
                required_streams_current=required_current,
                required_streams_total=required_total,
                optional_streams_failed=optional_failed,
            )
            self._ever_ready = self._ever_ready or ready
            return self._snapshot

    def snapshot(self) -> ReadinessSnapshot:
        return self._snapshot

    async def stream_snapshots(self) -> tuple[StreamStateSnapshot, ...]:
        """Return a lock-consistent, detached view of every configured stream."""

        async with self._lock:
            return tuple(
                StreamStateSnapshot(
                    stream_key=key,
                    requirement=requirement,
                    progress=self._progress.get(
                        key,
                        StreamProgress(
                            phase=StreamPhase.DECLARED,
                            subscribed=False,
                            first_valid_persisted=False,
                            catchup_complete=False,
                            source_watermark=None,
                            committed_watermark=None,
                            last_success_at=None,
                            reason_code=None,
                        ),
                    ),
                )
                for key, requirement in sorted(self._requirements.items())
            )

    async def operational_snapshot(self) -> OperationalHealthSnapshot:
        """Return a lock-consistent aggregate with no source identities or free text."""

        async with self._lock:
            readiness_blockers = [
                reason or f"component_unhealthy:{name}"
                for name, (required, healthy, reason) in self._components.items()
                if required and not healthy
            ]
            stream_issues: list[str] = []
            required_current = 0
            required_total = 0
            optional_current = 0
            optional_total = 0

            for key, requirement in self._requirements.items():
                state = self._progress.get(key)
                issue = _stream_issue(
                    requirement,
                    state,
                    key in self._hot_gaps,
                    self._snapshot.checked_at,
                )
                if requirement.required_for_ready:
                    required_total += 1
                    if issue is None:
                        required_current += 1
                    else:
                        readiness_blockers.append(issue)
                        if self._ever_ready:
                            stream_issues.append(issue)
                else:
                    optional_total += 1
                    if issue is None:
                        optional_current += 1
                    elif issue == "optional_stream_stale":
                        stream_issues.append(issue)
                    elif issue == "optional_stream_failed":
                        stream_issues.append(issue)
                    else:
                        stream_issues.append("optional_stream_not_current")

            unresolved_gaps = _unresolved_gap_count(self._storage_details.get("gaps"))
            storage = StorageHealthSnapshot(
                archive_disk_pressure=_strict_bool(
                    self._storage_details.get("archive_disk_pressure")
                )
                or _contains_reason(self._storage_details.get("archive"), "archive_disk_pressure"),
                export_disk_pressure=_strict_bool(
                    self._storage_details.get("export_disk_pressure")
                ),
                abandoned_export_directories=_nonnegative_int(
                    self._storage_details.get("abandoned_export_directories")
                ),
            )
            return OperationalHealthSnapshot(
                readiness=self._snapshot,
                ever_ready=self._ever_ready,
                readiness_blockers=tuple(readiness_blockers),
                stream_issues=tuple(stream_issues),
                operational_issues=tuple(self._data_issues),
                streams=StreamHealthSnapshot(
                    required_current=required_current,
                    required_total=required_total,
                    optional_current=optional_current,
                    optional_total=optional_total,
                    unresolved_gaps=unresolved_gaps,
                ),
                storage=storage,
            )

    def data_health(self) -> DataHealthSnapshot:
        optional_failed = sum(
            1
            for key, requirement in self._requirements.items()
            if not requirement.required_for_ready
            and (state := self._progress.get(key)) is not None
            and state.phase in {StreamPhase.FAILED, StreamPhase.STALE}
        )
        required_failed = any(
            requirement.required_for_ready
            and (state := self._progress.get(key)) is not None
            and state.phase is StreamPhase.FAILED
            for key, requirement in self._requirements.items()
        )
        status = (
            "failed"
            if required_failed
            else "degraded"
            if optional_failed or self._data_issues or self._hot_gaps
            else "healthy"
        )
        return DataHealthSnapshot(status, optional_failed, len(self._requirements))

    async def degrade(self, code: str, reasons: tuple[str, ...]) -> None:
        from historian.runtime.data_health import safe_code

        async with self._lock:
            self._data_issues[safe_code(code)] = tuple(
                sorted({safe_code(item) for item in reasons})
            )

    async def clear_degradation(self, code: str) -> None:
        async with self._lock:
            self._data_issues.pop(code, None)

    async def set_hot_gaps(self, streams: frozenset[str]) -> None:
        async with self._lock:
            self._hot_gaps = streams
            if any(
                self._requirements.get(key) and self._requirements[key].required_for_ready
                for key in streams
            ):
                self._force_unready("required_hot_gap")

    async def set_storage_details(self, details: dict[str, object]) -> None:
        async with self._lock:
            self._storage_details = details

    def data_details(self) -> dict[str, object]:
        from historian.runtime.data_health import safe_code, safe_label

        return {
            "feeds": [
                {
                    "provider_id": safe_label(requirement.provider_id),
                    "stream_key": safe_label(key),
                    "required_for_ready": requirement.required_for_ready,
                    "phase": state.phase.value if state else "declared",
                    "committed_watermark": state.committed_watermark.isoformat()
                    if state and state.committed_watermark
                    else None,
                    "reason_code": safe_code(state.reason_code)
                    if state and state.reason_code
                    else None,
                    "hot_gap": key in self._hot_gaps,
                }
                for key, requirement in sorted(self._requirements.items())
                for state in (self._progress.get(key),)
            ],
            "issues": [
                {"code": code, "reasons": list(reasons)}
                for code, reasons in sorted(self._data_issues.items())
            ],
            **self._storage_details,
        }

    def _force_unready(self, blocker: str) -> None:
        self._clear_since = None
        self._snapshot = ReadinessSnapshot(
            ready=False,
            startup_phase=StartupPhase.DEGRADED,
            checked_at=self._snapshot.checked_at,
            blockers=(blocker,),
            required_streams_current=self._snapshot.required_streams_current,
            required_streams_total=self._snapshot.required_streams_total,
            optional_streams_failed=self._snapshot.optional_streams_failed,
        )


def _stream_issue(
    requirement: StreamRequirement,
    progress: StreamProgress | None,
    hot_gap: bool,
    now: datetime,
) -> str | None:
    prefix = "required_stream" if requirement.required_for_ready else "optional_stream"
    if progress is None or not progress.subscribed:
        return f"{prefix}_not_subscribed"
    if progress.phase in {StreamPhase.FAILED, StreamPhase.STOPPED}:
        return f"{prefix}_failed"
    if progress.phase is StreamPhase.STALE:
        return f"{prefix}_stale"
    if not progress.first_valid_persisted:
        return f"{prefix}_has_no_persisted_data"
    if not progress.catchup_complete:
        return f"{prefix}_catching_up"
    if hot_gap:
        return f"{prefix}_hot_gap"
    if not stream_is_current(requirement, progress, now):
        return f"{prefix}_stale"
    return None


def _unresolved_gap_count(value: object) -> int:
    if not isinstance(value, list):
        return 0
    return sum(_nonnegative_int(item.get("count")) for item in value if isinstance(item, dict))


def _contains_reason(value: object, reason_code: str) -> bool:
    return isinstance(value, list) and any(
        isinstance(item, dict)
        and item.get("reason_code") == reason_code
        and _nonnegative_int(item.get("count")) > 0
        for item in value
    )


def _nonnegative_int(value: object) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else 0


def _strict_bool(value: object) -> bool:
    return value if isinstance(value, bool) else False
