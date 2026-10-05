from datetime import timedelta

import pytest

from .conftest import module
from .support import START, row_at, write_dataset


def test_seal_replay_is_exact_and_collision_fails(tmp_path):
    api = module("oos")
    ref = module("dataset").verify_dataset(write_dataset(tmp_path / "data", [row_at(START)]))
    path = tmp_path / "seal.json"
    seal = api.seal_oos(ref, START, START + timedelta(minutes=1), path)
    assert seal.row_count == 1
    assert seal.state == "SEALED/NOT_EVALUATED"
    assert "target" not in seal.model_dump_json()
    assert api.seal_oos(ref, START, START + timedelta(minutes=1), path) == seal
    with pytest.raises(ValueError, match="ARTIFACT_ALREADY_EXISTS"):
        api.seal_oos(ref, START - timedelta(minutes=1), START + timedelta(minutes=1), path)


def test_interrupted_seal_never_publishes_complete_receipt(tmp_path, monkeypatch):
    api = module("oos")
    ref = module("dataset").verify_dataset(write_dataset(tmp_path / "data", [row_at(START)]))
    path = tmp_path / "seal.json"

    def broken_link(*args, **kwargs):
        raise OSError("interrupted publication")

    monkeypatch.setattr(api.os, "link", broken_link)
    with pytest.raises(OSError, match="interrupted publication"):
        api.seal_oos(ref, START, START + timedelta(minutes=1), path)
    assert not path.exists()
    assert not list(tmp_path.glob(".seal-*"))
