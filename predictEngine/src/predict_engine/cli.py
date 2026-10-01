from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import TextIO

from pydantic import ValidationError

from predict_engine.datasets.artifacts import DatasetArtifactError
from predict_engine.datasets.preparation import DatasetPreparationService
from predict_engine.datasets.preparation_contracts import DatasetPreparationConfig
from predict_engine.datasets.streaming_artifacts import DatasetDiskSpaceError


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="predict-engine-prepare-dataset",
        description="Materialize a Phase 3 dataset from a verified local Historian export.",
    )
    parser.add_argument("--source-export", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--code-revision", required=True)
    return parser


def _emit(value: object, *, stream: TextIO | None = None) -> None:
    print(
        json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ),
        file=sys.stdout if stream is None else stream,
    )


def main(argv: Sequence[str] | None = None) -> int:
    try:
        args = _parser().parse_args(argv)
    except SystemExit as error:
        return error.code if isinstance(error.code, int) else 1
    try:
        config = DatasetPreparationConfig.model_validate_json(
            args.config.read_text(encoding="utf-8")
        )
        receipt = DatasetPreparationService().prepare(
            args.source_export,
            args.output_root,
            config,
            code_revision=args.code_revision,
        )
        _emit(receipt.model_dump(mode="json"))
        return 0
    except DatasetDiskSpaceError as error:
        _emit(
            {
                "error": error.code,
                "required_bytes": error.required_bytes,
                "available_bytes": error.available_bytes,
                "shortfall_bytes": error.shortfall_bytes,
            },
            stream=sys.stderr,
        )
    except DatasetArtifactError as error:
        _emit({"error": error.code}, stream=sys.stderr)
    except (OSError, ValueError, ValidationError) as error:
        _emit({"error": str(error)}, stream=sys.stderr)
    return 1
