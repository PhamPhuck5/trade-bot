from pathlib import Path

import pytest

from historian.db.migrations import (
    LATEST_SCHEMA_VERSION,
    MigrationError,
    default_migration_directory,
    discover_migrations,
    validate_applied_checksums,
)


def test_default_migration_directory_contains_complete_packet() -> None:
    migrations = discover_migrations(default_migration_directory())
    names = [item.path.name for item in migrations]
    assert names == [
        "001_extensions_and_history.sql",
        "002_core_tables.sql",
        "003_workflow_tables.sql",
        "004_time_series.sql",
        "005_hypertables_and_indexes.sql",
        "006_retention_gate.sql",
        "007_gap_reason_uniqueness.sql",
        "008_gap_sequence_uniqueness.sql",
        "009_raw_trade_retention_state.sql",
        "010_query_gap_index.sql",
    ]
    assert migrations[-1].version == LATEST_SCHEMA_VERSION


def write_migration(directory: Path, name: str, content: bytes = b"SELECT 1;\n") -> None:
    (directory / name).write_bytes(content)


def test_discovers_migrations_in_numeric_order_and_hashes_exact_bytes(tmp_path: Path) -> None:
    write_migration(tmp_path, "002_second.sql", b"SELECT 2;\n")
    write_migration(tmp_path, "001_first.sql", b"SELECT 1;\r\n")

    migrations = discover_migrations(tmp_path)

    assert [(item.version, item.name) for item in migrations] == [(1, "first"), (2, "second")]
    assert migrations[0].sql == "SELECT 1;\r\n"
    expected_hash = "d3cd5042f97738960d802ad6b3a548dfa18152215118ba18f04493bc6944b0e4"
    assert migrations[0].sha256 == expected_hash


def test_rejects_version_gaps(tmp_path: Path) -> None:
    write_migration(tmp_path, "001_first.sql")
    write_migration(tmp_path, "003_third.sql")

    with pytest.raises(MigrationError, match="contiguous"):
        discover_migrations(tmp_path)


def test_rejects_duplicate_versions(tmp_path: Path) -> None:
    write_migration(tmp_path, "001_first.sql")
    write_migration(tmp_path, "001_other.sql")

    with pytest.raises(MigrationError, match="duplicate"):
        discover_migrations(tmp_path)


def test_rejects_malformed_sql_filename(tmp_path: Path) -> None:
    write_migration(tmp_path, "1_bad.sql")

    with pytest.raises(MigrationError, match="filename"):
        discover_migrations(tmp_path)


def test_rejects_non_utf8_migration(tmp_path: Path) -> None:
    write_migration(tmp_path, "001_invalid.sql", b"\xff")

    with pytest.raises(MigrationError, match="UTF-8"):
        discover_migrations(tmp_path)


def test_changed_applied_checksum_is_rejected(tmp_path: Path) -> None:
    write_migration(tmp_path, "001_first.sql")
    migration = discover_migrations(tmp_path)[0]

    with pytest.raises(MigrationError, match="checksum"):
        validate_applied_checksums([migration], {1: ("first", "0" * 64)})
