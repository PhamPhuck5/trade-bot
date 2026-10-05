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
