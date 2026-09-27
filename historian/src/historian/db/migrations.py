"""Deterministic, checksum-protected SQL migration runner."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import asyncpg

_MIGRATION_NAME = re.compile(r"^(?P<version>\d{3})_(?P<name>[a-z0-9_]+)\.sql$")
_LOCK_SQL = "SELECT pg_advisory_lock(hashtextextended('historian:migrations',0))"
_UNLOCK_SQL = "SELECT pg_advisory_unlock(hashtextextended('historian:migrations',0))"
LATEST_SCHEMA_VERSION: Final = 10


class MigrationError(RuntimeError):
    """Raised when migration files or applied history violate the contract."""


@dataclass(frozen=True, slots=True)
class Migration:
    version: int
    name: str
    path: Path
    sha256: str
    sql: str


def default_migration_directory() -> Path:
    """Locate source-tree or wheel-packaged migrations without network access."""

    source_tree = Path(__file__).resolve().parents[3] / "migrations"
    if source_tree.is_dir():
        return source_tree
    packaged = Path(__file__).resolve().parent / "migration_sql"
    if packaged.is_dir():
        return packaged
    raise MigrationError("migration directory is not installed")


def discover_migrations(directory: Path) -> list[Migration]:
    if not directory.is_dir():
        raise MigrationError(f"migration directory does not exist: {directory}")

    migrations: list[Migration] = []
    for path in directory.iterdir():
        if path.suffix.lower() != ".sql":
            continue
        match = _MIGRATION_NAME.fullmatch(path.name)
        if match is None:
            raise MigrationError(f"invalid migration filename: {path.name}")
        content = path.read_bytes()
        try:
            sql = content.decode("utf-8")
        except UnicodeDecodeError as error:
            raise MigrationError(f"migration is not valid UTF-8: {path.name}") from error
        migrations.append(
            Migration(
                version=int(match.group("version")),
                name=match.group("name"),
                path=path,
                sha256=hashlib.sha256(content).hexdigest(),
                sql=sql,
            )
        )

    migrations.sort(key=lambda item: item.version)
    versions = [item.version for item in migrations]
    if len(versions) != len(set(versions)):
        raise MigrationError("duplicate migration version")
    if versions != list(range(1, len(versions) + 1)):
        raise MigrationError("migration versions must be contiguous and begin at 001")
    return migrations


def validate_applied_checksums(
    migrations: Sequence[Migration], applied: Mapping[int, tuple[str, str]]
) -> None:
    available = {migration.version: migration for migration in migrations}
    unknown = set(applied) - set(available)
    if unknown:
        raise MigrationError(f"database contains unknown migration versions: {sorted(unknown)}")
    for version, (name, sha256) in applied.items():
        migration = available[version]
        if name != migration.name or sha256 != migration.sha256:
            raise MigrationError(f"migration {version:03d} name or checksum changed")


class MigrationRunner:
    """Apply each pending file atomically while holding a session advisory lock."""

    def __init__(self, directory: Path) -> None:
        self._migrations = discover_migrations(directory)

    async def run(self, connection: asyncpg.Connection) -> tuple[Migration, ...]:
        newly_applied: list[Migration] = []
        await connection.execute(_LOCK_SQL)
        try:
            applied = await self._load_applied(connection)
            validate_applied_checksums(self._migrations, applied)
            for migration in self._migrations:
                if migration.version in applied:
                    continue
                async with connection.transaction():
                    await connection.execute(migration.sql)
                    await connection.execute(
                        "INSERT INTO schema_migrations(version,name,sha256) VALUES($1,$2,$3)",
                        migration.version,
                        migration.name,
                        migration.sha256,
                    )
                    newly_applied.append(migration)
        finally:
            await connection.execute(_UNLOCK_SQL)
        return tuple(newly_applied)

    @staticmethod
    async def _load_applied(
        connection: asyncpg.Connection,
    ) -> dict[int, tuple[str, str]]:
        exists = await connection.fetchval("SELECT to_regclass('public.schema_migrations')")
        if exists is None:
            return {}
        rows = await connection.fetch(
            "SELECT version,name,sha256 FROM schema_migrations ORDER BY version"
        )
        return {row["version"]: (row["name"], row["sha256"].strip()) for row in rows}
