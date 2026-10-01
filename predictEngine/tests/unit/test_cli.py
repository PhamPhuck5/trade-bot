from __future__ import annotations

import json
from pathlib import Path
from uuid import UUID

from predict_engine.cli import main
from predict_engine.datasets.preparation import (
    DatasetPreparationReceipt,
    DatasetPreparationService,
)
from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig


def test_cli_parses_local_paths_and_prints_stable_json_receipt(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:  # type: ignore[no-untyped-def]
    config_path = tmp_path / "config.json"
    config_path.write_text(
        DatasetPreparationConfig.canonical().model_dump_json(),
        encoding="utf-8",
    )
    receipt = DatasetPreparationReceipt(
        dataset_id="dataset-1",
        dataset_path=tmp_path / "dataset-1",
        dataset_byte_size=2_000,
        source_export_id=UUID("11111111-1111-1111-1111-111111111111"),
        source_manifest_sha256="a" * 64,
        row_count=3,
        omitted_count=1,
        coverage_sha256="b" * 64,
        available_bytes_after_publish=10_000,
        candidate_decision_count=2,
        variant_count=3,
    )
    monkeypatch.setattr(DatasetPreparationService, "prepare", lambda *args, **kwargs: receipt)

    exit_code = main(
        [
            "--source-export",
            str(tmp_path / "source"),
            "--output-root",
            str(tmp_path / "output"),
            "--config",
            str(config_path),
            "--code-revision",
            "abc123",
        ]
    )

    assert exit_code == 0
    output = capsys.readouterr().out.strip()
    assert json.loads(output) == receipt.model_dump(mode="json")
    assert output == json.dumps(
        receipt.model_dump(mode="json"),
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def test_cli_help_has_no_network_or_historian_credentials(capsys) -> None:  # type: ignore[no-untyped-def]
    assert main(["--help"]) == 0

    help_text = capsys.readouterr().out
    assert "--source-export" in help_text
    assert "--output-root" in help_text
    assert "--url" not in help_text
    assert "api-key" not in help_text.lower()
