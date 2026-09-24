# predictEngine

`predictEngine` là subsystem input-driven. Caller bên ngoài chọn một trong hai nguồn dữ liệu
và truyền input vào adapter; engine không tự tải archive, không polling Historian và không đọc
database của Historian.

## Archive file flow

```python
from datetime import UTC, datetime, timedelta
from pathlib import Path

from predict_engine.data import MarketType
from predict_engine.data.sources import ArchiveFileSource, ArchiveSpec

start = datetime(2025, 1, 2, tzinfo=UTC)
batches = ArchiveFileSource().iter_batches(
    ArchiveSpec(
        path=Path("BTCUSDT-aggTrades-2025-01-02.zip"),
        exchange="binance",
        market_type=MarketType.SPOT,
        symbol="BTCUSDT",
        period_start=start,
        period_end=start + timedelta(days=1),
    )
)
```

## Historian service flow

External orchestrator lấy payload từ Historian rồi truyền payload đó vào adapter:

```python
from predict_engine.data.sources import HistorianServiceSource


def normalize_historian_payload(payload: dict[str, object]):
    return HistorianServiceSource().iter_batches(payload)
```

Payload phải chứa `data_type`, `instrument`, `rows`, `coverage`, `gaps`, `source_cutoff` và
`next_cursor`. Supported `data_type`: `agg_trade`, `candle`, `funding`, `open_interest`,
`market_statistics`.

## Boundary

- Không có HTTP/MCP client trong package data source.
- Không có direct database query.
- Không có downloader.
- Không có feature engineering hoặc prediction trong Phase 1.
