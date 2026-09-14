from pathlib import Path


def archive_fixture(name: str) -> Path:
    return Path(__file__).parents[1] / "fixtures" / "binance" / "archive" / name
