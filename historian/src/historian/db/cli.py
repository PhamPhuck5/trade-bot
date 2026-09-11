"""Historian administrative command line."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Sequence

import asyncpg

from historian.config import get_settings
from historian.db.migrations import MigrationRunner, default_migration_directory


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="historian")
    parser.add_argument("command", choices=("migrate",))
    return parser


async def _migrate() -> None:
    settings = get_settings()
    connection = await asyncpg.connect(settings.database_url.get_secret_value())
    try:
        await MigrationRunner(default_migration_directory()).run(connection)
    finally:
        await connection.close()


def main(argv: Sequence[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    if args.command == "migrate":
        asyncio.run(_migrate())
