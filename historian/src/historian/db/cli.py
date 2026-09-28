"""Historian administrative command line."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Sequence
from uuid import UUID

import asyncpg

from historian.config import get_settings
from historian.db.migrations import MigrationRunner, default_migration_directory
from historian.db.pool import Database
from historian.domain.errors import HistorianError
from historian.domain.exports import ExportCapabilities
from historian.exports.publication import ExportPublication
from historian.repositories.export_data import ExportDataRepository
from historian.repositories.exports import ExportRepository
from historian.repositories.queries import QueryRepository
from historian.services.exports import TrainingExportService


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="historian")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("migrate")
    delete = commands.add_parser("export-delete")
    delete.add_argument("export_id", type=UUID)
    return parser


async def _migrate() -> None:
    settings = get_settings()
    connection = await asyncpg.connect(settings.database_url.get_secret_value())
    try:
        await MigrationRunner(default_migration_directory()).run(connection)
    finally:
        await connection.close()


async def _delete_export(export_id: UUID) -> None:
    settings = get_settings()
    database = Database(
        settings.database_url.get_secret_value(),
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        command_timeout=settings.db_command_timeout_seconds,
    )
    capabilities = ExportCapabilities(
        settings.query_candle_intervals_seconds,
        settings.query_open_interest_resolutions_seconds,
        settings.query_statistics_durations,
        settings.query_statistics_schema_versions,
        settings.export_max_selections,
    )
    await database.connect()
    try:
        service = TrainingExportService(
            jobs=ExportRepository(
                database,
                max_attempts=settings.export_max_attempts,
                capabilities=capabilities,
            ),
            queries=QueryRepository(database),
            data=ExportDataRepository(),
            pool=database,
            publication=ExportPublication(settings.export_dir),
            capabilities=capabilities,
        )
        await service.delete_export(export_id)
    finally:
        await database.close(grace_period=settings.shutdown_timeout_seconds)
    print(f"{export_id} deleted")


def main(argv: Sequence[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    try:
        if args.command == "migrate":
            asyncio.run(_migrate())
        elif args.command == "export-delete":
            asyncio.run(_delete_export(args.export_id))
    except HistorianError as error:
        raise SystemExit(error.code) from None
    except (OSError, asyncpg.PostgresError):
        raise SystemExit("export_delete_failed") from None
