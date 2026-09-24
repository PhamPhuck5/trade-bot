from datetime import UTC, datetime, timedelta
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from predict_engine.data.contracts import InputSource, MarketType
from predict_engine.data.sources.archive import ArchiveFileSource, ArchiveSpec
from predict_engine.data.sources.historian import HistorianServiceSource


def test_archive_and_historian_produce_same_trade_semantics(tmp_path: Path) -> None:
    start = datetime(2025, 1, 2, tzinfo=UTC)
    path = tmp_path / "BTCUSDT-aggTrades-2025-01-02.zip"
    with ZipFile(path, "w", ZIP_DEFLATED) as archive:
        archive.writestr(
            "BTCUSDT-aggTrades-2025-01-02.csv",
            "1,100.0,2.0,1,2,1735776000000000,true,true\n",
        )
    archive_batch = next(
        ArchiveFileSource().iter_batches(
            ArchiveSpec(
                path=path,
                exchange="binance",
                market_type=MarketType.SPOT,
                symbol="BTCUSDT",
                period_start=start,
                period_end=start + timedelta(days=1),
                batch_size=10,
            )
        )
    )
    historian_batch = next(
        HistorianServiceSource().iter_batches(
            {
                "data_type": "agg_trade",
                "instrument": {
                    "exchange": "binance",
                    "market_type": "spot",
                    "symbol": "BTCUSDT",
                },
                "rows": [
                    {
                        "event_time": "2025-01-02T00:00:00Z",
                        "native_aggregate_id": 1,
                        "first_native_trade_id": 1,
                        "last_native_trade_id": 2,
                        "price": "100.0",
                        "quantity": "2.0",
                        "quote_quantity": "200.00",
                        "buyer_is_maker": True,
                        "source": "rest_repair",
                        "received_time": "2025-01-02T00:00:01Z",
                    }
                ],
                "coverage": "partial",
                "gaps": [
                    {
                        "start": "2025-01-02T00:01:00Z",
                        "end": "2025-01-02T00:02:00Z",
                        "reason": "known_ingestion_gap",
                        "gap_id": "gap-7",
                    }
                ],
                "source_cutoff": "2025-01-02T00:00:00Z",
                "next_cursor": None,
            }
        )
    )

    archive_trade = archive_batch.records[0]
    historian_trade = historian_batch.records[0]
    assert archive_batch.input_source is InputSource.ARCHIVE_FILE
    assert historian_batch.input_source is InputSource.HISTORIAN_SERVICE
    assert archive_trade.event_time == historian_trade.event_time
    assert archive_trade.native_aggregate_id == historian_trade.native_aggregate_id
    assert archive_trade.price == historian_trade.price
    assert archive_trade.quantity == historian_trade.quantity
    assert archive_trade.quote_quantity == historian_trade.quote_quantity
    assert archive_trade.buyer_is_maker == historian_trade.buyer_is_maker
    assert historian_batch.gaps[0].gap_id == "gap-7"
