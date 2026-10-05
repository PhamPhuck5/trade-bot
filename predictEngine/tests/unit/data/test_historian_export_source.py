from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
import pytest

from predict_engine.data import (
    CandleRecord,
    CoverageState,
    DataKind,
    FundingRecord,
    InputSource,
    MarketStatisticsRecord,
    OpenInterestRecord,
)
from predict_engine.data.errors import SourceContractError
from predict_engine.data.historian_export import HistorianExportSpec, HistorianExportVerifier
from predict_engine.data.sources import HistorianExportSource, SourceWindow

from ...support.historian_export import END, NOW, write_historian_export, write_manifest


@pytest.mark.parametrize(
    "artifact_index,field,value",
    [
        (0, "symbol", "ETHUSDT"),
        (1, "symbol", "ETHUSDT"),
        (2, "symbol", "ETHUSDT"),
        (3, "symbol", "ETHUSDT"),
        (0, "exchange", "other_exchange"),
        (0, "market_type", "spot"),
        (0, "interval_seconds", 300),
        (2, "resolution_seconds", 300),
        (3, "duration_code", "PT5M"),
        (3, "feature_schema_version", 2),
    ],
)
def test_source_rejects_physical_row_identity_or_series_mismatch(
    tmp_path: Path,
    artifact_index: int,
    field: str,
    value: object,
) -> None:
    manifest = write_historian_export(tmp_path)
    artifact = manifest["artifacts"][artifact_index]
    path = tmp_path / artifact["relative_path"]
    table = pq.ParquetFile(path).read()
    index = table.schema.get_field_index(field)
    table = table.set_column(
        index, table.schema.field(index), pa.array([value], type=table.schema.field(index).type)
    )
    pq.write_table(table, path)
    artifact["sha256"] = sha256(path.read_bytes()).hexdigest()
    artifact["byte_size"] = path.stat().st_size
    write_manifest(tmp_path, manifest)
    export = _verified(tmp_path)

    with pytest.raises(SourceContractError, match="historian_artifact_selection_mismatch"):
        tuple(HistorianExportSource().iter_batches(export, SourceWindow(start=NOW, end=END)))


@pytest.mark.parametrize("write_statistics", [True, False])
def test_dense_source_prunes_disjoint_verified_row_groups_but_checks_all_bytes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    write_statistics: bool,
) -> None:
    import predict_engine.data.sources.historian_export as source_module

    manifest = write_historian_export(tmp_path)
    original = manifest["artifacts"][0]
    table = pq.ParquetFile(tmp_path / original["relative_path"]).read()
    row = table.to_pylist()[0]
    row["open_time"] += timedelta(days=1)
    row["close_time"] += timedelta(days=1)
    row["received_time"] += timedelta(days=1)
    extra_path = tmp_path / "candles/future.parquet"
    pq.write_table(
        pa.Table.from_pylist([row], schema=table.schema),
        extra_path,
        write_statistics=write_statistics,
    )
    artifact = {
        **original,
        "id": str(uuid4()),
        "relative_path": "candles/future.parquet",
        "byte_size": extra_path.stat().st_size,
        "sha256": sha256(extra_path.read_bytes()).hexdigest(),
    }
    # Manifest bounds deliberately disagree: pruning must use verified Parquet
    # row-group statistics, not unvalidated manifest event-time claims.
    manifest["artifacts"].append(artifact)
    original["min_event_time"] = original["max_event_time"] = (
        row["open_time"].isoformat().replace("+00:00", "Z")
    )
    manifest["selections"][0]["artifact_ids"].append(artifact["id"])
    manifest["selections"][0]["row_count"] += 1
    write_manifest(tmp_path, manifest)
    export = _verified(tmp_path)
    mapper = source_module._MAPPERS["candles"]
    calls = []

    def observed_mapper(value):
        calls.append(value["open_time"])
        return mapper(value)

    monkeypatch.setitem(source_module._MAPPERS, "candles", observed_mapper)
    batches = tuple(HistorianExportSource().iter_batches(export, SourceWindow(start=NOW, end=END)))
    assert len(batches[0].records) == 1
    assert calls == ([NOW] if write_statistics else [NOW, NOW + timedelta(days=1)])

    extra_path.write_bytes(extra_path.read_bytes() + b"changed")
    with pytest.raises(SourceContractError, match="historian_artifact_checksum_mismatch"):
        tuple(HistorianExportSource().iter_batches(export, SourceWindow(start=NOW, end=END)))


def _verified(root: Path):  # type: ignore[no-untyped-def]
    return HistorianExportVerifier().verify(HistorianExportSpec(root=root))


def test_arrow_rows_decode_utc_microseconds_and_decimals_exactly() -> None:
    from predict_engine.data.sources.historian_export import _arrow_rows

    timestamps = [
        datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
        datetime(2026, 1, 1, 0, 0, 0, 123456, tzinfo=UTC),
        None,
    ]
    amounts = [Decimal("1234567890.123456789012345678"), Decimal("0"), None]
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array(timestamps, type=pa.timestamp("us", tz="UTC")),
            pa.array(amounts, type=pa.decimal128(38, 18)),
            pa.array([True, False, None]),
            pa.array(["native", "archive", None]),
        ],
        names=["event_time", "price", "is_closed", "source"],
    )

    rows = list(_arrow_rows(batch))

    assert rows == batch.to_pylist()
    assert [row["event_time"] for row in rows] == timestamps
    assert [row["price"] for row in rows] == amounts
    assert rows[0]["event_time"].tzinfo is UTC


def test_statistics_batches_preserve_native_feed_gap_scope(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)

    def gap(feed_type, identity):
        value = {
            "start": NOW.isoformat(),
            "end": END.isoformat(),
            "reason": "native_gap",
            "gap_id": identity,
        }
        if feed_type is not None:
            value["feed_type"] = feed_type
        return value

    manifest["selections"][3]["gaps"] = [
        gap("open_interest", "oi"),
        gap("funding", "funding"),
        gap("candle", "candle"),
        gap("agg_trade", "trades"),
        gap(None, "legacy"),
    ]
    manifest["selections"][2]["gaps"] = [gap("open_interest", "oi")]
    write_manifest(tmp_path, manifest)
    export = _verified(tmp_path)

    batches = tuple(HistorianExportSource().iter_batches(export, SourceWindow(start=NOW, end=END)))

    assert {item.gap_id: item.feed_type for item in batches[3].gaps} == {
        "oi": DataKind.OPEN_INTEREST,
        "funding": DataKind.FUNDING,
        "candle": DataKind.CANDLE,
        "trades": DataKind.AGG_TRADE,
        "legacy": None,
    }
    assert {item.gap_id for item in batches[2].gaps} == {"oi"}
    assert len(export.manifest.selections[3].gaps) == 5


def test_source_maps_all_supported_parquet_rows_exactly(tmp_path: Path) -> None:
    write_historian_export(tmp_path)

    batches = tuple(
        HistorianExportSource().iter_batches(
            _verified(tmp_path),
            SourceWindow(start=NOW, end=END),
            batch_rows=2,
        )
    )

    assert [batch.data_type for batch in batches] == [
        DataKind.CANDLE,
        DataKind.FUNDING,
        DataKind.OPEN_INTEREST,
        DataKind.MARKET_STATISTICS,
    ]
    assert all(batch.input_source is InputSource.HISTORIAN_EXPORT for batch in batches)
    assert all(batch.coverage is CoverageState.COMPLETE for batch in (batches[0], batches[3]))
    assert all(batch.coverage is CoverageState.SPARSE for batch in (batches[1], batches[2]))

    candle = batches[0].records[0]
    funding = batches[1].records[0]
    open_interest = batches[2].records[0]
    statistics = batches[3].records[0]
    assert isinstance(candle, CandleRecord)
    assert candle.close == Decimal("101")
    assert candle.native_source == "binance_archive"
    assert candle.open_time == NOW
    assert isinstance(funding, FundingRecord)
    assert funding.funding_rate == Decimal("0.0001")
    assert isinstance(open_interest, OpenInterestRecord)
    assert open_interest.open_interest_value == Decimal("5050")
    assert isinstance(statistics, MarketStatisticsRecord)
    assert statistics.features == {}
    assert statistics.native_coverage == {}


def test_source_clips_dense_gaps_and_marks_empty_optional_missing(tmp_path: Path) -> None:
    manifest = write_historian_export(tmp_path)
    manifest["selections"][0]["gaps"] = [
        {
            "start": (NOW - timedelta(minutes=1)).isoformat().replace("+00:00", "Z"),
            "end": (NOW + timedelta(seconds=30)).isoformat().replace("+00:00", "Z"),
            "reason": "native_gap",
            "gap_id": "gap-1",
        }
    ]
    write_manifest(tmp_path, manifest)
    export = _verified(tmp_path)
    source = HistorianExportSource()

    batches = tuple(source.iter_batches(export, SourceWindow(start=NOW, end=END)))
    candle = batches[0]
    assert candle.coverage is CoverageState.PARTIAL
    assert candle.gaps[0].start == NOW
    assert candle.gaps[0].end == NOW + timedelta(seconds=30)

    empty = tuple(
        source.iter_batches(
            export,
            SourceWindow(
                start=NOW + timedelta(seconds=1),
                end=END,
                include_sparse_seed=False,
            ),
        )
    )
    funding = next(batch for batch in empty if batch.data_type is DataKind.FUNDING)
    assert funding.records == ()
    assert funding.coverage is CoverageState.MISSING


def test_source_includes_latest_sparse_seed_once(tmp_path: Path) -> None:
    write_historian_export(tmp_path)
    window = SourceWindow(start=NOW + timedelta(seconds=1), end=END)

    batches = tuple(HistorianExportSource().iter_batches(_verified(tmp_path), window))

    funding = next(batch for batch in batches if batch.data_type is DataKind.FUNDING)
    open_interest = next(batch for batch in batches if batch.data_type is DataKind.OPEN_INTEREST)
    assert [record.funding_time for record in funding.records] == [NOW]
    assert [record.sample_time for record in open_interest.records] == [NOW]


@pytest.mark.parametrize("row_order", [(1, 0), (0, 0)])
def test_source_rejects_out_of_order_or_duplicate_record_identity(
    tmp_path: Path,
    row_order: tuple[int, int],
) -> None:
    manifest = write_historian_export(tmp_path)
    artifact_document = manifest["artifacts"][0]
    artifact = tmp_path / artifact_document["relative_path"]
    original = pq.read_table(artifact)
    first_row = original.to_pylist()[0]
    later_row = dict(first_row)
    later_row["open_time"] = NOW + timedelta(seconds=1)
    later_row["close_time"] = END + timedelta(seconds=1)
    rows = pa.Table.from_pylist((first_row, later_row), schema=original.schema).take(
        pa.array(row_order)
    )
    pq.write_table(rows, artifact, compression="zstd")
    artifact_document["byte_size"] = artifact.stat().st_size
    artifact_document["row_count"] = 2
    artifact_document["sha256"] = sha256(artifact.read_bytes()).hexdigest()
    manifest["selections"][0]["row_count"] = 2
    write_manifest(tmp_path, manifest)

    with pytest.raises(SourceContractError, match="records_not_strictly_ordered"):
        tuple(
            HistorianExportSource().iter_batches(
                _verified(tmp_path),
                SourceWindow(start=NOW, end=END + timedelta(minutes=1)),
                batch_rows=1,
            )
        )


def test_source_batch_partition_is_bounded_and_deterministic(tmp_path: Path) -> None:
    write_historian_export(tmp_path)
    export = _verified(tmp_path)
    source = HistorianExportSource()

    small = tuple(source.iter_batches(export, SourceWindow(start=NOW, end=END), batch_rows=1))
    large = tuple(source.iter_batches(export, SourceWindow(start=NOW, end=END), batch_rows=10))

    assert all(len(batch.records) <= 1 for batch in small)
    assert tuple(record for batch in small for record in batch.records) == tuple(
        record for batch in large for record in batch.records
    )


def test_source_rejects_artifact_changed_after_verification(tmp_path: Path) -> None:
    write_historian_export(tmp_path)
    export = _verified(tmp_path)
    artifact = export.artifacts[0].path
    table = pq.read_table(artifact)
    rows = table.to_pylist()
    rows[0]["close"] = Decimal("100.1")
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), artifact, compression="zstd")
    with pytest.raises(SourceContractError, match="historian_artifact_checksum_mismatch"):
        tuple(HistorianExportSource().iter_batches(export, SourceWindow(start=NOW, end=END)))


def test_verified_export_retains_manifest_bytes(tmp_path: Path) -> None:
    write_historian_export(tmp_path)
    original = (tmp_path / "manifest.json").read_bytes()
    export = _verified(tmp_path)
    (tmp_path / "manifest.json").write_bytes(b"changed")
    assert export.manifest_bytes == original


def test_clipping_gap_does_not_make_it_known_earlier(tmp_path: Path) -> None:
    from predict_engine.features.point_in_time import gap_available_at

    manifest = write_historian_export(tmp_path)
    original_end = END + timedelta(minutes=10)
    manifest["selections"][0]["gaps"] = [
        {"start": NOW.isoformat(), "end": original_end.isoformat(), "reason": "native_gap"}
    ]
    write_manifest(tmp_path, manifest)
    export = _verified(tmp_path)
    batch = next(HistorianExportSource().iter_batches(export, SourceWindow(start=NOW, end=END)))
    assert gap_available_at(batch.gaps[0], batch.source_cutoff, batch.input_source) == original_end


def test_sparse_seed_keeps_older_observation_until_late_newer_one_available(tmp_path: Path) -> None:
    from predict_engine.features.point_in_time import PointInTimeView

    manifest = write_historian_export(tmp_path)
    artifact_document = manifest["artifacts"][1]
    artifact = tmp_path / artifact_document["relative_path"]
    table = pq.read_table(artifact)
    older = table.to_pylist()[0]
    older["received_time"] = NOW + timedelta(seconds=1)
    newer = {
        **older,
        "funding_time": NOW + timedelta(seconds=10),
        "received_time": NOW + timedelta(seconds=40),
        "funding_rate": Decimal("0.0002"),
    }
    pq.write_table(
        pa.Table.from_pylist((older, newer), schema=table.schema), artifact, compression="zstd"
    )
    artifact_document.update(
        byte_size=artifact.stat().st_size,
        row_count=2,
        sha256=sha256(artifact.read_bytes()).hexdigest(),
    )
    manifest["selections"][1]["row_count"] = 2
    write_manifest(tmp_path, manifest)
    source = HistorianExportSource()
    export = _verified(tmp_path)
    whole = tuple(source.iter_batches(export, SourceWindow(start=NOW, end=END), batch_rows=1))
    sliced = tuple(
        source.iter_batches(
            export, SourceWindow(start=NOW + timedelta(seconds=20), end=END), batch_rows=1
        )
    )
    views = (PointInTimeView(), PointInTimeView())
    for view, batches in zip(views, (whole, sliced), strict=True):
        for batch in batches:
            view.ingest(batch)
    instrument = sliced[0].instrument
    for offset in (20, 40):
        records = [
            tuple(
                item.record
                for item in view.records_as_of(
                    instrument, DataKind.FUNDING, NOW + timedelta(seconds=offset)
                )
            )
            for view in views
        ]
        assert records[0] == records[1]
        assert records[1][-1].funding_rate == Decimal("0.0001" if offset == 20 else "0.0002")
