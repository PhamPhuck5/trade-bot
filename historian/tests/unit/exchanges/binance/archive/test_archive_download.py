from __future__ import annotations

import asyncio
import hashlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from historian.domain.market import MarketType
from historian.exchanges.binance.archive.catalog import ArchiveObject, ArchivePeriodKind
from historian.exchanges.binance.archive.download import (
    ArchiveDeferred,
    ArchiveDownloader,
    ScratchBudget,
)
from historian.exchanges.errors import SourceContractError, SourceUnavailable
from historian.runtime.trade_runtime import _ArchiveHTTP


class Response:
    def __init__(self, body: bytes, *, headers: dict[str, str] | None = None) -> None:
        self.body = body
        self.status_code = 200
        self.headers = headers or {}

    async def aread(self) -> bytes:
        return self.body

    async def aiter_bytes(self, _chunk_size: int) -> AsyncIterator[bytes]:
        for offset in range(0, len(self.body), 2):
            yield self.body[offset : offset + 2]

    async def aclose(self) -> None:
        pass


class Client:
    def __init__(
        self, checksum: bytes, body: bytes, *, headers: dict[str, str] | None = None
    ) -> None:
        self.responses = [Response(checksum), Response(body, headers=headers)]
        self.urls: list[str] = []

    async def get(self, url: str, **_kwargs: object) -> Response:
        self.urls.append(url)
        return self.responses.pop(0)


def archive(size: int | None) -> ArchiveObject:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    return ArchiveObject(
        1,
        MarketType.SPOT,
        "BTCUSDT",
        ArchivePeriodKind.DAILY,
        start,
        start + timedelta(days=1),
        "https://unit.test/BTCUSDT-aggTrades-2025-01-02.zip",
        "https://unit.test/BTCUSDT-aggTrades-2025-01-02.zip.CHECKSUM",
        size,
    )


def test_scratch_budget_uses_dynamic_floor_and_hard_cap() -> None:
    budget = ScratchBudget(min_free_bytes=100, min_free_ratio=0.1, hard_archive_bytes=500)
    assert budget.floor(1_000) == 100
    assert budget.floor(2_000) == 200
    assert budget.admitted_bytes(1_000, 800) == 500
    assert budget.admitted_bytes(1_000, 150) == 50
    with pytest.raises(ArchiveDeferred) as caught:
        budget.admitted_bytes(1_000, 100)
    assert caught.value.code == "archive_disk_pressure"


@pytest.mark.asyncio
@pytest.mark.parametrize("declared_size", [None, 3])
async def test_aggregate_scratch_budget_preserves_existing_files(
    tmp_path: Path, declared_size
) -> None:
    (tmp_path / "existing.zip").write_bytes(b"1234")
    payload = b"abc"
    digest = hashlib.sha256(payload).hexdigest()
    downloader = ArchiveDownloader(
        Client(f"{digest}  BTCUSDT-aggTrades-2025-01-02.zip".encode(), payload),
        tmp_path,
        disk_usage=lambda _: SimpleNamespace(total=100, free=100),
        budget=ScratchBudget(
            min_free_bytes=0, min_free_ratio=0, hard_archive_bytes=100, max_scratch_bytes=6
        ),
    )
    expected = await downloader.fetch_checksum(archive(declared_size))
    with pytest.raises(ArchiveDeferred):
        await downloader.fetch(archive(declared_size), expected)
    remaining = await asyncio.to_thread(
        lambda: [(path.name, path.read_bytes()) for path in tmp_path.iterdir()]
    )
    assert remaining == [("existing.zip", b"1234")]


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["checksum", "download", "stream"])
async def test_archive_network_timeout_is_retryable_and_cleans_partial(tmp_path, stage):
    class BrokenStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"partial"
            raise httpx.ReadTimeout("stream stalled")

    def handler(request):
        if request.url.path.endswith(".CHECKSUM"):
            if stage == "checksum":
                raise httpx.ReadTimeout("checksum stalled")
            return httpx.Response(
                200, content=("a" * 64 + "  BTCUSDT-aggTrades-2025-01-02.zip").encode()
            )
        if stage == "download":
            raise httpx.ConnectTimeout("connection stalled")
        return httpx.Response(200, stream=BrokenStream())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        downloader = ArchiveDownloader(_ArchiveHTTP(client), tmp_path)
        with pytest.raises(SourceUnavailable):
            await downloader.download(archive(None))
    assert list(tmp_path.iterdir()) == []


@pytest.mark.asyncio
async def test_public_checksum_then_fetch_contract(tmp_path: Path) -> None:
    payload = b"archive bytes"
    digest = hashlib.sha256(payload).hexdigest()
    item = archive(len(payload))
    checksum = f"{digest.upper()}  BTCUSDT-aggTrades-2025-01-02.zip\n".encode()
    client = Client(checksum, payload, headers={"Content-Length": str(len(payload))})
    downloader = ArchiveDownloader(
        client,
        tmp_path,
        disk_usage=lambda _path: SimpleNamespace(total=10_000, free=9_000),
        budget=ScratchBudget(min_free_bytes=0, min_free_ratio=0, hard_archive_bytes=100),
    )

    expected = await downloader.fetch_checksum(item)
    verified = await downloader.fetch(item, expected)

    assert expected == digest
    assert verified.actual_sha256 == digest
    assert verified.byte_count == len(payload)
    assert verified.path.read_bytes() == payload
    assert client.urls == [item.checksum_url, item.source_url]
    await downloader.discard(verified.path)
    assert not verified.path.exists()


@pytest.mark.asyncio
async def test_fetch_rejects_mismatch_and_removes_part(tmp_path: Path) -> None:
    item = archive(None)
    downloader = ArchiveDownloader(
        Client(b"", b"abc"),
        tmp_path,
        disk_usage=lambda _path: SimpleNamespace(total=100, free=100),
        budget=ScratchBudget(min_free_bytes=0, min_free_ratio=0, hard_archive_bytes=100),
    )
    with pytest.raises(SourceContractError) as caught:
        await downloader.fetch(item, "0" * 64)
    assert caught.value.code == "archive_checksum_mismatch"
    assert await asyncio.to_thread(lambda: list(tmp_path.iterdir())) == []
