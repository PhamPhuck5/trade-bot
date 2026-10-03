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
from urllib.parse import urlsplit

import httpx

from historian.exchanges.binance.archive.catalog import ArchiveObject
from historian.exchanges.errors import SourceContractError, SourceUnavailable


class ArchiveDeferred(RuntimeError):
    """The host cannot safely admit this download right now."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, slots=True)
class ScratchBudget:
    hard_archive_bytes: int = 2_147_483_648
    min_free_bytes: int = 512 * 1024 * 1024
    min_free_ratio: float = 0.05
    max_scratch_bytes: int | None = None

    def floor(self, filesystem_total_bytes: int) -> int:
        return max(self.min_free_bytes, int(filesystem_total_bytes * self.min_free_ratio))

    def admitted_bytes(self, filesystem_total_bytes: int, filesystem_free_bytes: int) -> int:
        admitted = min(
            self.hard_archive_bytes,
            filesystem_free_bytes - self.floor(filesystem_total_bytes),
        )
        if admitted <= 0:
            raise ArchiveDeferred("archive_disk_pressure")
        return admitted


@dataclass(frozen=True, slots=True)
class VerifiedArchive:
    path: Path
    actual_sha256: str
    byte_count: int


class HttpResponse(Protocol):
    status_code: int
    headers: object

    async def aclose(self) -> None: ...
    def aiter_bytes(self, chunk_size: int = ...) -> Any: ...
    async def aread(self) -> bytes: ...

    def raise_for_status(self) -> None: ...


class HttpClient(Protocol):
    async def get(self, url: str, **kwargs: object) -> HttpResponse: ...


_DOWNLOAD_SEMAPHORE = asyncio.Semaphore(1)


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
        self._download_semaphore = _DOWNLOAD_SEMAPHORE

    async def download(self, archive: ArchiveObject) -> VerifiedArchive:
        expected = await self.fetch_checksum(archive)
        return await self.fetch(archive, expected)

    async def fetch_checksum(self, archive: ArchiveObject) -> str:
        try:
            checksum_response = await self._client.get(archive.checksum_url)
            try:
                if checksum_response.status_code != 200:
                    raise SourceUnavailable("archive_checksum_http_error")
                raw = await _read_body(checksum_response)
            finally:
                await checksum_response.aclose()
        except httpx.RequestError as error:
            raise SourceUnavailable("archive_transport_unavailable") from error
        return _parse_checksum(raw, _basename(archive.source_url))

    async def fetch(self, archive: ArchiveObject, expected_sha256: str) -> VerifiedArchive:
        if re.fullmatch(r"[0-9a-fA-F]{64}", expected_sha256) is None:
            raise SourceContractError("archive_invalid_checksum")
        async with self._download_semaphore:
            return await self._fetch(archive, expected_sha256.lower())

    async def _fetch(self, archive: ArchiveObject, expected_sha256: str) -> VerifiedArchive:
        self._scratch.mkdir(parents=True, exist_ok=True)
        usage = self._disk_usage(self._scratch)
        capacity = self._budget.admitted_bytes(usage.total, usage.free)
        if self._budget.max_scratch_bytes is not None:
            used = sum(path.stat().st_size for path in self._scratch.rglob("*") if path.is_file())
            capacity = min(capacity, self._budget.max_scratch_bytes - used)
            if capacity <= 0:
                raise ArchiveDeferred("archive_disk_pressure")
        if archive.content_length is not None and archive.content_length > capacity:
            raise ArchiveDeferred("archive_disk_pressure")
        basename = _basename(archive.source_url)
        part = self._scratch / f".{basename}.{uuid.uuid4().hex}.part"
        final = self._scratch / basename
        digest = hashlib.sha256()
        size = 0
        try:
            response = await self._client.get(archive.source_url, stream=True)
            try:
                if response.status_code != 200:
                    raise SourceUnavailable("archive_http_error")
                header = _header(response.headers, "Content-Length")
                declared = _content_length(header)
                if declared is not None and declared > capacity:
                    raise ArchiveDeferred("archive_size_limit")
                if (
                    archive.content_length is not None
                    and declared is not None
                    and declared != archive.content_length
                ):
                    raise SourceContractError("archive_content_length_mismatch")
                with part.open("xb") as handle:
                    async for chunk in response.aiter_bytes(1024 * 1024):
                        if not isinstance(chunk, bytes):
                            raise SourceContractError("archive_invalid_body")
                        size += len(chunk)
                        if size > capacity:
                            raise ArchiveDeferred("archive_size_limit")
                        digest.update(chunk)
                        handle.write(chunk)
            finally:
                await response.aclose()
            if declared is not None and size != declared:
                raise SourceContractError("archive_content_length_mismatch")
            if archive.content_length is not None and size != archive.content_length:
                raise SourceContractError("archive_content_length_mismatch")
            actual = digest.hexdigest()
            if actual != expected_sha256:
                raise SourceContractError("archive_checksum_mismatch")
            part.replace(final)
            return VerifiedArchive(final, actual, size)
        except httpx.RequestError as error:
            part.unlink(missing_ok=True)
            raise SourceUnavailable("archive_transport_unavailable") from error
        except BaseException:
            part.unlink(missing_ok=True)
            raise

    async def discard(self, path: Path) -> None:
        await asyncio.to_thread(path.unlink, missing_ok=True)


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


def _content_length(raw: str | None) -> int | None:
    if raw is None:
        return None
    try:
        value = int(raw)
    except ValueError:
        raise SourceContractError("archive_content_length_invalid") from None
    if value < 0:
        raise SourceContractError("archive_content_length_invalid")
    return value


def _basename(url: str) -> str:
    basename = Path(urlsplit(url).path).name
    if not basename:
        raise SourceContractError("archive_invalid_metadata")
    return basename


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
    return match.group(1).lower()
