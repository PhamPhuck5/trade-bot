"""Bounded, checksum-verified Binance archive downloads."""

from __future__ import annotations

import asyncio
import hashlib
import re
import shutil
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from historian.exchanges.binance.archive.catalog import ArchiveObject
from historian.exchanges.errors import SourceContractError, SourceUnavailable


class ArchiveDeferred(Exception):
    """The host cannot safely admit this download right now."""


@dataclass(frozen=True, slots=True)
class ScratchBudget:
    min_free_bytes: int = 512 * 1024 * 1024
    min_free_ratio: float = 0.05
    hard_cap: int = 2 * 1024 * 1024 * 1024

    def admitted_bytes(self, total_bytes: int, free_bytes: int) -> int:
        floor = max(self.min_free_bytes, int(total_bytes * self.min_free_ratio))
        admitted = min(self.hard_cap, free_bytes - floor)
        if admitted <= 0:
            raise ArchiveDeferred("archive_scratch_unavailable")
        return admitted


@dataclass(frozen=True, slots=True)
class VerifiedArchive:
    path: Path
    sha256: str
    size: int


class HttpResponse(Protocol):
    status_code: int
    headers: object

    async def aclose(self) -> None: ...
    def aiter_bytes(self, chunk_size: int = ...) -> Any: ...
    async def aread(self) -> bytes: ...

    def raise_for_status(self) -> None: ...


class HttpClient(Protocol):
    async def get(self, url: str, **kwargs: object) -> HttpResponse: ...


class ArchiveDownloader:
    def __init__(
        self,
        client: HttpClient,
        scratch_dir: str | Path,
        *,
        budget: ScratchBudget | None = None,
        disk_usage: Any = shutil.disk_usage,
    ) -> None:
        self._client = client
        self._scratch = Path(scratch_dir)
        self._budget = budget or ScratchBudget()
        self._disk_usage = disk_usage
        self._semaphore = asyncio.Semaphore(1)

    async def download(self, archive: ArchiveObject) -> VerifiedArchive:
        async with self._semaphore:
            return await self._download(archive)

    async def _download(self, archive: ArchiveObject) -> VerifiedArchive:
        checksum_response = await self._client.get(archive.checksum_url)
        try:
            if checksum_response.status_code != 200:
                raise SourceUnavailable("archive_checksum_http_error")
            raw = await _read_body(checksum_response)
        finally:
            await checksum_response.aclose()
        expected = _parse_checksum(raw, Path(archive.source_url).name)

        self._scratch.mkdir(parents=True, exist_ok=True)
        total = archive.content_length
        free = self._disk_usage(self._scratch).free
        capacity = self._budget.admitted_bytes(total or 0, free)
        if total is not None and total > capacity:
            raise ArchiveDeferred("archive_scratch_unavailable")
        part = self._scratch / f".{Path(archive.source_url).name}.{uuid.uuid4().hex}.part"
        final = self._scratch / Path(archive.source_url).name
        digest = hashlib.sha256()
        size = 0
        try:
            response = await self._client.get(archive.source_url, stream=True)
            try:
                if response.status_code != 200:
                    raise SourceUnavailable("archive_http_error")
                header = _header(response.headers, "Content-Length")
                if total is not None and header is not None and int(header) != total:
                    raise SourceContractError("archive_content_length_mismatch")
                async for chunk in response.aiter_bytes(1024 * 1024):
                    if not isinstance(chunk, bytes):
                        raise SourceContractError("archive_invalid_body")
                    size += len(chunk)
                    if size > capacity or (total is not None and size > total):
                        raise ArchiveDeferred("archive_scratch_unavailable")
                    digest.update(chunk)
                    with part.open("ab") as handle:
                        handle.write(chunk)
            finally:
                await response.aclose()
            if total is not None and size != total:
                raise SourceContractError("archive_content_length_mismatch")
            actual = digest.hexdigest().upper()
            if actual != expected:
                raise SourceContractError("archive_checksum_mismatch")
            part.replace(final)
            return VerifiedArchive(final, actual, size)
        except BaseException:
            part.unlink(missing_ok=True)
            raise


async def _read_body(response: HttpResponse) -> bytes:
    if hasattr(response, "aread"):
        return await response.aread()
    chunks = bytearray()
    async for chunk in response.aiter_bytes(8192):
        chunks.extend(chunk)
    return bytes(chunks)


def _header(headers: object, key: str) -> str | None:
    if hasattr(headers, "get"):
        value = headers.get(key)
        return None if value is None else str(value)
    return None


def _parse_checksum(raw: bytes, basename: str) -> str:
    try:
        text = raw.decode("ascii")
    except UnicodeDecodeError:
        raise SourceContractError("archive_invalid_checksum") from None
    lines = text.splitlines()
    if len(lines) != 1:
        raise SourceContractError("archive_invalid_checksum")
    match = re.fullmatch(r"([0-9a-fA-F]{64})\s+([^\s]+)", lines[0])
    if match is None or match.group(2) != basename:
        raise SourceContractError("archive_invalid_checksum")
    return match.group(1).upper()
