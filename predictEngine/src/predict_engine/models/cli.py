from __future__ import annotations

import argparse
import json
from pathlib import Path

from predict_engine.experiments.contracts import ExperimentError
from predict_engine.models.runner import run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Phase 5 development-only CPU GBDT candidates")
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--phase04", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--tracking-root", type=Path, required=True)
    parser.add_argument("--stage", choices=("preflight", "freeze", "run", "replay"), default="run")
    args = parser.parse_args(argv)
    try:
        result = run(
            args.dataset,
            args.phase04,
            args.config,
            args.output_root,
            args.tracking_root,
            stage=args.stage,
        )
    except ExperimentError as error:
        print(json.dumps({"status": "FAILED", "reason": error.code}))
        return 1
    print(
        json.dumps({k: v for k, v in result.items() if k not in ("units", "lineage")}, default=str)
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
