from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime

import httpx
import pytest

from historian.domain.market import MarketType
from historian.domain.statistics import DurationCode
from historian.exchanges.binance.archive.catalog import (
    ArchiveObject,
    ArchivePeriodKind,
    BinanceArchiveCatalog,
)
from historian.exchanges.binance.archive.planner import (
    ArchivePlanner,
    ArchivePlanningSnapshot,
    ArchivePlanRequest,
    ArchivePurpose,
)
from historian.exchanges.errors import SourceContractError, SourceUnavailable
from historian.statistics.retention import StatisticsRetentionPolicy


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def policy(**overrides: int | None) -> StatisticsRetentionPolicy:
    days = {duration: None for duration in DurationCode}
    days.update({DurationCode(key): value for key, value in overrides.items()})
    return StatisticsRetentionPolicy(days)


class FakeCatalog:
    def __init__(
        self,
        *,
        monthly_size: int | None = 100,
        monthly_exists: bool = True,
        missing_days: frozenset[datetime] = frozenset(),
    ) -> None:
        self.monthly_size = monthly_size
        self.monthly_exists = monthly_exists
        self.missing_days = missing_days
        self.daily_calls: list[datetime] = []
        self.monthly_calls: list[datetime] = []

    async def daily(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        exchange_symbol: str,
        day: datetime,
    ) -> ArchiveObject | None:
        self.daily_calls.append(day)
        if day in self.missing_days:
            return None
        end = day.replace() + (utc("2025-01-02T00:00:00Z") - utc("2025-01-01T00:00:00Z"))
        return ArchiveObject(
            instrument_id,
            market_type,
            exchange_symbol.upper(),
            ArchivePeriodKind.DAILY,
            day,
            end,
            f"https://unit.test/{day.date()}.zip",
            f"https://unit.test/{day.date()}.zip.CHECKSUM",
            10,
        )

    async def monthly(
        self,
        *,
        instrument_id: int,
        market_type: MarketType,
        exchange_symbol: str,
        month: datetime,
    ) -> ArchiveObject | None:
        self.monthly_calls.append(month)
        if not self.monthly_exists:
            return None
        end = month.replace(
            year=month.year + (month.month == 12),
            month=1 if month.month == 12 else month.month + 1,
        )
        return ArchiveObject(
            instrument_id,
            market_type,
            exchange_symbol.upper(),
            ArchivePeriodKind.MONTHLY,
            month,
            end,
            f"https://unit.test/{month:%Y-%m}.zip",
            f"https://unit.test/{month:%Y-%m}.zip.CHECKSUM",
            self.monthly_size,
        )


class FakePlanningState:
    def __init__(self, snapshot: ArchivePlanningSnapshot) -> None:
        self.snapshot = snapshot
        self.calls: list[tuple[ArchiveObject, int]] = []

    async def inspect(
        self,
        archive: ArchiveObject,
        *,
        feature_schema_version: int,
    ) -> ArchivePlanningSnapshot:
        self.calls.append((archive, feature_schema_version))
        return self.snapshot


def request(
    *,
    start: str,
    end: str,
    now: str,
    purpose: ArchivePurpose,
    retention: StatisticsRetentionPolicy | None = None,
) -> ArchivePlanRequest:
    return ArchivePlanRequest(
        instrument_id=7,
        market_type=MarketType.SPOT,
        exchange_symbol="btcusdt",
        start=utc(start),
        end=utc(end),
        now=utc(now),
        purpose=purpose,
        feature_schema_version=1,
        retention=retention or policy(),
    )


@pytest.mark.asyncio
async def test_rolling_finalization_uses_only_closed_utc_days() -> None:
    catalog = FakeCatalog()
    plan = await ArchivePlanner(catalog).plan(
        request(
            start="2026-08-01T00:00:00Z",
            end="2026-08-05T00:00:00Z",
            now="2026-08-04T12:00:00Z",
            purpose=ArchivePurpose.ROLLING_FINALIZATION,
        )
    )

    assert [item.archive.period_start for item in plan] == [
        utc("2026-08-01T00:00:00Z"),
        utc("2026-08-02T00:00:00Z"),
        utc("2026-08-03T00:00:00Z"),
    ]
    assert {item.archive.period_kind for item in plan} == {ArchivePeriodKind.DAILY}
    assert {item.purpose for item in plan} == {ArchivePurpose.ROLLING_FINALIZATION}
    assert catalog.monthly_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("completed", [False, True])
async def test_training_planner_only_requests_missing_minute_statistics(completed):
    state = FakePlanningState(
        ArchivePlanningSnapshot(
            current_checksum="a" * 64,
            completed_checksum="a" * 64 if completed else None,
            completed_durations=frozenset({DurationCode.PT1M}) if completed else frozenset(),
            daily_coverage_durations=frozenset(),
        )
    )
    plan = await ArchivePlanner(FakeCatalog(), planning_state=state, minute_only=True).plan(
        request(
            start="2025-01-01T00:00:00Z",
            end="2025-02-01T00:00:00Z",
            now="2026-01-01T00:00:00Z",
            purpose=ArchivePurpose.COLD_BOOTSTRAP,
        )
    )
    if completed:
        assert plan == (), "completed training minutes must not be re-registered for coarse data"
    else:
        assert len(plan) == 1
        assert plan[0].desired_durations == (DurationCode.PT1M,)


@pytest.mark.asyncio
@pytest.mark.parametrize("monthly_size", [1, 536_870_912])
async def test_complete_cold_month_uses_monthly_at_or_below_size_limit(
    monthly_size: int,
) -> None:
    plan = await ArchivePlanner(FakeCatalog(monthly_size=monthly_size)).plan(
        request(
            start="2025-01-01T00:00:00Z",
            end="2025-02-01T00:00:00Z",
            now="2026-01-01T00:00:00Z",
            purpose=ArchivePurpose.COLD_BOOTSTRAP,
        )
    )

    assert len(plan) == 1
    assert plan[0].archive.period_kind is ArchivePeriodKind.MONTHLY


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("monthly_size", "monthly_exists"),
    [(None, True), (536_870_913, True), (100, False)],
)
async def test_unusable_monthly_falls_back_to_available_daily_archives(
    monthly_size: int | None,
    monthly_exists: bool,
) -> None:
    catalog = FakeCatalog(
        monthly_size=monthly_size,
        monthly_exists=monthly_exists,
    )
    plan = await ArchivePlanner(catalog).plan(
        request(
            start="2025-01-01T00:00:00Z",
            end="2025-02-01T00:00:00Z",
            now="2026-01-01T00:00:00Z",
            purpose=ArchivePurpose.COLD_BOOTSTRAP,
        )
    )

    assert len(plan) == 31
    assert {item.archive.period_kind for item in plan} == {ArchivePeriodKind.DAILY}
    assert all(
        left.archive.period_end <= right.archive.period_start
        for left, right in zip(plan, plan[1:], strict=False)
    )


@pytest.mark.asyncio
async def test_incomplete_month_is_daily_only_and_stops_before_open_day() -> None:
    catalog = FakeCatalog()
    plan = await ArchivePlanner(catalog).plan(
        request(
            start="2026-08-28T00:00:00Z",
            end="2026-09-10T00:00:00Z",
            now="2026-09-03T08:00:00Z",
            purpose=ArchivePurpose.COLD_BOOTSTRAP,
        )
    )

    assert [item.archive.period_start for item in plan] == [
        utc("2026-08-28T00:00:00Z"),
        utc("2026-08-29T00:00:00Z"),
        utc("2026-08-30T00:00:00Z"),
        utc("2026-08-31T00:00:00Z"),
        utc("2026-09-01T00:00:00Z"),
        utc("2026-09-02T00:00:00Z"),
    ]
    assert {item.archive.period_kind for item in plan} == {ArchivePeriodKind.DAILY}
    assert catalog.monthly_calls == []


@pytest.mark.asyncio
async def test_desired_durations_exclude_expired_and_merge_only_daily_rows() -> None:
    plan = await ArchivePlanner(FakeCatalog()).plan(
        request(
            start="2026-09-11T00:00:00Z",
            end="2026-09-13T00:00:00Z",
            now="2026-09-14T00:00:00Z",
            purpose=ArchivePurpose.ROLLING_FINALIZATION,
            retention=policy(PT1M=1, PT1H=1, P1D=1, P1W=30, P1M=365, P1Y=None),
        )
    )

    assert [item.desired_durations for item in plan] == [
        (
            DurationCode.P1W,
            DurationCode.P1M,
            DurationCode.P1Y,
        ),
        (
            DurationCode.P1W,
            DurationCode.P1M,
            DurationCode.P1Y,
        ),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("market_type", "period_kind", "start", "expected_path"),
    [
        (
            MarketType.SPOT,
            ArchivePeriodKind.DAILY,
            "2026-01-02T00:00:00Z",
            "/data/spot/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-01-02.zip",
        ),
        (
            MarketType.SPOT,
            ArchivePeriodKind.MONTHLY,
            "2026-01-01T00:00:00Z",
            "/data/spot/monthly/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-01.zip",
        ),
        (
            MarketType.USD_M_PERPETUAL,
            ArchivePeriodKind.DAILY,
            "2026-01-02T00:00:00Z",
            "/data/futures/um/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-01-02.zip",
        ),
        (
            MarketType.USD_M_PERPETUAL,
            ArchivePeriodKind.MONTHLY,
            "2026-01-01T00:00:00Z",
            "/data/futures/um/monthly/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-01.zip",
        ),
    ],
)
async def test_catalog_uses_official_urls_and_normalizes_symbol(
    market_type: MarketType,
    period_kind: ArchivePeriodKind,
    start: str,
    expected_path: str,
) -> None:
    requests: list[httpx.Request] = []

    def handler(http_request: httpx.Request) -> httpx.Response:
        requests.append(http_request)
        return httpx.Response(200, headers={"Content-Length": "42"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        catalog = BinanceArchiveCatalog(client, clock=lambda: utc("2026-03-01T00:00:00Z"))
        method = catalog.daily if period_kind is ArchivePeriodKind.DAILY else catalog.monthly
        archive = await method(
            instrument_id=7,
            market_type=market_type,
            exchange_symbol="btcusdt",
            **(
                {"day": utc(start)}
                if period_kind is ArchivePeriodKind.DAILY
                else {"month": utc(start)}
            ),
        )

    assert archive is not None
    assert archive.exchange_symbol == "BTCUSDT"
    assert archive.source_url == f"https://data.binance.vision{expected_path}"
    assert archive.checksum_url == f"https://data.binance.vision{expected_path}.CHECKSUM"
    assert archive.content_length == 42
    assert requests[0].method == "HEAD"


@pytest.mark.asyncio
@pytest.mark.parametrize("head_status", [200, 403, 405])
async def test_catalog_falls_back_to_streamed_range_probe(head_status: int) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "HEAD":
            return httpx.Response(head_status)
        return httpx.Response(206, headers={"Content-Range": "bytes 0-0/12345"}, content=b"x")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        archive = await BinanceArchiveCatalog(
            client, clock=lambda: utc("2026-03-01T00:00:00Z")
        ).daily(
            instrument_id=7,
            market_type=MarketType.SPOT,
            exchange_symbol="BTCUSDT",
            day=utc("2026-01-02T00:00:00Z"),
        )

    assert archive is not None
    assert archive.content_length == 12345
    assert [(item.method, item.headers.get("Range")) for item in requests] == [
        ("HEAD", None),
        ("GET", "bytes=0-0"),
    ]


@pytest.mark.asyncio
async def test_recent_404_is_deferred_and_terminal_kind_is_distinguished() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        recent = BinanceArchiveCatalog(client, clock=lambda: utc("2026-01-03T00:00:00Z"))
        with pytest.raises(SourceUnavailable) as caught:
            await recent.daily(
                instrument_id=7,
                market_type=MarketType.SPOT,
                exchange_symbol="BTCUSDT",
                day=utc("2026-01-01T00:00:00Z"),
            )
        old = BinanceArchiveCatalog(client, clock=lambda: utc("2026-03-01T00:00:00Z"))
        with pytest.raises(SourceUnavailable) as terminal:
            await old.daily(
                instrument_id=7,
                market_type=MarketType.SPOT,
                exchange_symbol="BTCUSDT",
                day=utc("2026-01-01T00:00:00Z"),
            )
        missing_month = await old.monthly(
            instrument_id=7,
            market_type=MarketType.SPOT,
            exchange_symbol="BTCUSDT",
            month=utc("2026-01-01T00:00:00Z"),
        )

    assert caught.value.code == "archive_not_yet_published"
    assert terminal.value.code == "archive_missing"
    assert missing_month is None


@pytest.mark.asyncio
async def test_catalog_normalizes_transport_and_invalid_metadata_errors() -> None:
    def transport_failure(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("secret source detail", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(transport_failure)) as client:
        with pytest.raises(SourceUnavailable) as caught:
            await BinanceArchiveCatalog(client, clock=lambda: utc("2026-02-01T00:00:00Z")).daily(
                instrument_id=7,
                market_type=MarketType.SPOT,
                exchange_symbol="BTCUSDT",
                day=utc("2026-01-01T00:00:00Z"),
            )
    assert caught.value.code == "archive_transport_error"

    def invalid_metadata(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Length": "not-an-integer"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(invalid_metadata)) as client:
        with pytest.raises(SourceContractError) as caught:
            await BinanceArchiveCatalog(client, clock=lambda: utc("2026-02-01T00:00:00Z")).daily(
                instrument_id=7,
                market_type=MarketType.SPOT,
                exchange_symbol="BTCUSDT",
                day=utc("2026-01-01T00:00:00Z"),
            )
    assert caught.value.code == "archive_invalid_metadata"


def test_archive_object_is_immutable() -> None:
    archive = ArchiveObject(
        7,
        MarketType.SPOT,
        "BTCUSDT",
        ArchivePeriodKind.DAILY,
        utc("2026-01-01T00:00:00Z"),
        utc("2026-01-02T00:00:00Z"),
        "https://unit.test/a.zip",
        "https://unit.test/a.zip.CHECKSUM",
        1,
    )

    assert replace(archive, content_length=None).content_length is None


@pytest.mark.asyncio
async def test_same_checksum_skips_only_when_all_desired_namespaces_exist() -> None:
    state = FakePlanningState(
        ArchivePlanningSnapshot(
            current_checksum="sha-a",
            completed_checksum="sha-a",
            completed_durations=frozenset(DurationCode),
        )
    )
    plan_request = request(
        start="2026-01-01T00:00:00Z",
        end="2026-01-02T00:00:00Z",
        now="2026-02-01T00:00:00Z",
        purpose=ArchivePurpose.ROLLING_FINALIZATION,
    )

    plan = await ArchivePlanner(FakeCatalog(), planning_state=state).plan(plan_request)

    assert plan == ()
    assert state.calls[0][1] == plan_request.feature_schema_version


@pytest.mark.asyncio
async def test_same_checksum_emits_only_outputs_missing_after_retention_expansion() -> None:
    state = FakePlanningState(
        ArchivePlanningSnapshot(
            current_checksum="sha-a",
            completed_checksum="sha-a",
            completed_durations=frozenset(
                duration for duration in DurationCode if duration is not DurationCode.PT1H
            ),
        )
    )
    plan = await ArchivePlanner(FakeCatalog(), planning_state=state).plan(
        request(
            start="2026-01-01T00:00:00Z",
            end="2026-01-02T00:00:00Z",
            now="2026-02-01T00:00:00Z",
            purpose=ArchivePurpose.ROLLING_FINALIZATION,
        )
    )

    assert len(plan) == 1
    assert plan[0].desired_durations == (DurationCode.PT1H,)
    assert plan[0].purpose is ArchivePurpose.ROLLING_FINALIZATION


@pytest.mark.asyncio
async def test_unknown_completed_checksum_does_not_reuse_completed_namespaces() -> None:
    state = FakePlanningState(
        ArchivePlanningSnapshot(
            current_checksum="sha-a",
            completed_checksum=None,
            completed_durations=frozenset(DurationCode),
        )
    )
    plan = await ArchivePlanner(FakeCatalog(), planning_state=state).plan(
        request(
            start="2026-01-01T00:00:00Z",
            end="2026-01-02T00:00:00Z",
            now="2026-02-01T00:00:00Z",
            purpose=ArchivePurpose.ROLLING_FINALIZATION,
        )
    )

    assert len(plan) == 1
    assert plan[0].desired_durations == tuple(DurationCode)
    assert plan[0].purpose is ArchivePurpose.ROLLING_FINALIZATION


@pytest.mark.asyncio
async def test_changed_checksum_schedules_checksum_repair_for_all_desired_outputs() -> None:
    state = FakePlanningState(
        ArchivePlanningSnapshot(
            current_checksum="sha-b",
            completed_checksum="sha-a",
            completed_durations=frozenset(DurationCode),
        )
    )
    plan = await ArchivePlanner(FakeCatalog(), planning_state=state).plan(
        request(
            start="2026-01-01T00:00:00Z",
            end="2026-01-02T00:00:00Z",
            now="2026-02-01T00:00:00Z",
            purpose=ArchivePurpose.ROLLING_FINALIZATION,
        )
    )

    assert len(plan) == 1
    assert plan[0].desired_durations == tuple(DurationCode)
    assert plan[0].purpose is ArchivePurpose.CHECKSUM_REPAIR


@pytest.mark.asyncio
async def test_completed_daily_coverage_is_not_replaced_when_monthly_appears() -> None:
    state = FakePlanningState(
        ArchivePlanningSnapshot(
            current_checksum="monthly-sha",
            completed_checksum=None,
            daily_coverage_durations=frozenset(DurationCode),
        )
    )
    plan = await ArchivePlanner(FakeCatalog(), planning_state=state).plan(
        request(
            start="2025-01-01T00:00:00Z",
            end="2025-02-01T00:00:00Z",
            now="2026-01-01T00:00:00Z",
            purpose=ArchivePurpose.COLD_BOOTSTRAP,
        )
    )

    assert plan == ()
    assert state.calls[0][0].period_kind is ArchivePeriodKind.MONTHLY
