from predict_engine.data import MarketDataBatch
from predict_engine.data.sources import ArchiveFileSource, ArchiveSpec, HistorianServiceSource


def test_phase_one_public_api_is_importable() -> None:
    assert MarketDataBatch.__name__ == "MarketDataBatch"
    assert ArchiveFileSource.__name__ == "ArchiveFileSource"
    assert ArchiveSpec.__name__ == "ArchiveSpec"
    assert HistorianServiceSource.__name__ == "HistorianServiceSource"
