import json
from datetime import timedelta

import pytest

from .conftest import module
from .support import START, row_at, write_dataset


@pytest.mark.parametrize("damage", ["checksum", "schema", "columns", "row_count"])
def test_guard_rejects_checksum_schema_columns_cost_or_row_count_mismatch(tmp_path, damage):
    api = module("dataset")
    root = write_dataset(tmp_path / "data", [row_at(START)])
    assert api.verify_dataset(root).manifest.row_count == 1
    metadata = json.loads((root / "manifest.json").read_text())
    if damage == "checksum":
        (root / "dataset.parquet").write_bytes(b"broken")
    else:
        if damage == "schema":
            metadata["schema_version"] = 3
        elif damage == "columns":
            metadata["columns"].reverse()
        else:
            metadata["row_count"] = 2
        (root / "manifest.json").write_text(json.dumps(metadata))
    with pytest.raises(ValueError):
        api.verify_dataset(root)


def test_reader_rejects_request_touching_locked_interval(tmp_path):
    api = module("dataset")
    lock = START + timedelta(minutes=1)
    ref = api.verify_dataset(write_dataset(tmp_path / "data", [row_at(START), row_at(lock)]))
    reader = api.DevelopmentReader(ref, lock)
    with pytest.raises(ValueError, match="LOCKED_OOS_ACCESS_DENIED"):
        reader.scan(START, lock + timedelta(minutes=1), ("decision_time",))
    assert reader.scan(START, lock, ("decision_time",)).num_rows == 1


def test_boundary_rowgroup_poison_never_reaches_development_consumer(tmp_path):
    api = module("dataset")
    lock = START + timedelta(minutes=1)
    root = write_dataset(tmp_path / "data", [row_at(START), row_at(lock, f__range_1m=float("inf"))])
    reader = api.DevelopmentReader(api.verify_dataset(root), lock)
    table = reader.scan(START, lock, ("decision_time", "f__range_1m"))
    assert table["decision_time"].to_pylist() == [START]
    assert table["f__range_1m"].to_pylist() == [0.08]


def test_reader_rejects_duplicate_base_variant_and_invalid_label_timeline(tmp_path):
    api = module("dataset")
    root = write_dataset(tmp_path / "data", [row_at(START), row_at(START)])
    reader = api.DevelopmentReader(api.verify_dataset(root), START + timedelta(days=1))
    with pytest.raises(ValueError, match="FOLD_LEAKAGE_DETECTED"):
        reader.scan(START, START + timedelta(minutes=1), ("decision_time",))


def install_metadata_materialization_budget(api, monkeypatch):
    """Fault-inject an allocation budget at the real Arrow-to-Python boundary."""
    original = api.ds.dataset

    class MetadataBudget:
        def __init__(self, table):
            self.table = table.combine_chunks()

        def to_pylist(self):
            if self.table.num_rows > 4096:
                raise MemoryError("metadata materialization exceeded4096 rows")
            return self.table.to_pylist()

        def to_batches(self, max_chunksize=None):
            for batch in self.table.to_batches(max_chunksize=max_chunksize):
                if batch.num_rows > 4096:
                    raise MemoryError("metadata materialization exceeded4096 rows")
                yield batch

    class ScannedTable:
        def __init__(self, table):
            self.table = table

        def select(self, columns):
            selected = self.table.select(columns)
            return MetadataBudget(selected) if tuple(columns) == api.KEY_COLUMNS else selected

    class Dataset:
        def __init__(self, *args, **kwargs):
            self.source = original(*args, **kwargs)

        def to_table(self, *args, **kwargs):
            return ScannedTable(self.source.to_table(*args, **kwargs))

    monkeypatch.setattr(api.ds, "dataset", Dataset)


def test_reader_validates_large_population_with_bounded_metadata_and_preserves_order(
    tmp_path, monkeypatch
):
    api = module("dataset")
    rows = [row_at(START + timedelta(minutes=i)) for i in range(8200)]
    lock = START + timedelta(days=10)
    # Poison beyond the predicate must never reach metadata validation.
    root = write_dataset(tmp_path / "data", rows + [row_at(lock, execution_proxy="poison")])
    reader = api.DevelopmentReader(api.verify_dataset(root), lock)
    install_metadata_materialization_budget(api, monkeypatch)
    columns = ("base_example_id", "feature_variant_id", "decision_time")
    actual = reader.scan(START, START + timedelta(minutes=8200), columns)
    assert actual.column_names == list(columns)
    assert actual.num_rows == 8200
    assert actual["base_example_id"].to_pylist() == [r["base_example_id"] for r in rows]
    assert actual["decision_time"].to_pylist() == [r["decision_time"] for r in rows]


@pytest.mark.parametrize(
    "damage, code",
    [
        ("duplicate", "FOLD_LEAKAGE_DETECTED"),
        ("timeline", "DATASET_MANIFEST_MISMATCH"),
        ("variant", "DATASET_MANIFEST_MISMATCH"),
    ],
)
def test_reader_keeps_cross_batch_duplicate_and_metadata_guards(
    tmp_path, monkeypatch, damage, code
):
    api = module("dataset")
    rows = [row_at(START + timedelta(minutes=i)) for i in range(8200)]
    if damage == "duplicate":
        for key in ("base_example_id", "feature_variant_id"):
            rows[4100][key] = rows[0][key]
    elif damage == "timeline":
        rows[4100]["label_end_time"] += timedelta(minutes=1)
    else:
        rows[4100]["missingness_scenario_id"] = "undeclared-simulation"
    root = write_dataset(tmp_path / "data", rows)
    reader = api.DevelopmentReader(api.verify_dataset(root), START + timedelta(days=10))
    install_metadata_materialization_budget(api, monkeypatch)
    with pytest.raises(ValueError, match=code):
        reader.scan(START, START + timedelta(minutes=8200), ("decision_time",))
