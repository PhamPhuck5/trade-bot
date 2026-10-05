from __future__ import annotations

import os
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow.dataset as ds  # type: ignore[import-untyped]

from predict_engine.data.contracts import FrozenModel, UtcDateTime
from predict_engine.datasets.artifacts import _json_bytes
from predict_engine.experiments.contracts import DatasetRef, ExperimentError


class LockedOosSeal(FrozenModel):
    dataset_id: str
    dataset_checksum: str
    start: UtcDateTime
    end: UtcDateTime
    row_count: int
    logical_sha256: str
    state: str = "SEALED/NOT_EVALUATED"


def seal_oos(ref: DatasetRef, start: datetime, end: datetime, output: Path) -> LockedOosSeal:
    if start.tzinfo is None or end.tzinfo is None or start >= end:
        raise ExperimentError("FOLD_LEAKAGE_DETECTED")
    if output.exists():
        seal = LockedOosSeal.model_validate_json(output.read_bytes())
        if (seal.dataset_id, seal.dataset_checksum, seal.start, seal.end, seal.state) != (
            ref.manifest.dataset_id,
            ref.manifest.parquet_sha256,
            start,
            end,
            "SEALED/NOT_EVALUATED",
        ):
            raise ExperimentError("ARTIFACT_ALREADY_EXISTS")
        return seal
    dataset = ds.dataset(ref.root / "dataset.parquet", format="parquet")
    scanner = dataset.scanner(
        filter=(ds.field("decision_time") >= start) & (ds.field("decision_time") < end),
        batch_size=10000,
        use_threads=False,
    )
    digest, count = sha256(), 0
    for batch in scanner.to_batches():
        for row in batch.to_pylist():
            digest.update(_json_bytes(row) + b"\n")
            count += 1
    seal = LockedOosSeal(
        dataset_id=ref.manifest.dataset_id,
        dataset_checksum=ref.manifest.parquet_sha256,
        start=start,
        end=end,
        row_count=count,
        logical_sha256=digest.hexdigest(),
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=output.parent, prefix=".seal-", delete=False) as stream:
        temporary = Path(stream.name)
        stream.write(_json_bytes(seal.model_dump(mode="json")))
        stream.flush()
        os.fsync(stream.fileno())
    try:
        try:
            os.link(temporary, output)
        except OSError as error:
            if os.name != "nt" or getattr(error, "winerror", None) not in (1, 50):
                raise
            # exFAT has no hard links. Windows rename always refuses an existing
            # destination, unlike POSIX rename; both paths publish the same staged bytes.
            os.rename(temporary, output)
    except FileExistsError:
        return seal_oos(ref, start, end, output)
    finally:
        temporary.unlink(missing_ok=True)
    return seal
