from __future__ import annotations

import argparse
import sys
from pathlib import Path

from predict_engine.experiments.contracts import ExperimentError
from predict_engine.experiments.runner import run_experiment


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Offline Phase 4 baseline experiments; OOS stays SEALED/NOT_EVALUATED"
    )
    parser.add_argument("--stage", choices=("review-inputs", "freeze-inputs", "run"), required=True)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--tracking-root", type=Path, required=True)
    parser.add_argument(
        "--review-note",
        help="Required ACCEPT disposition for freeze-inputs, based only on input health",
    )
    args = parser.parse_args(argv)
    try:
        receipt = run_experiment(
            args.dataset,
            args.config,
            args.output_root,
            args.tracking_root,
            args.stage,
            review_note=args.review_note,
        )
    except ExperimentError as error:
        print(error.code, file=sys.stderr)
        return 2
    print(receipt.model_dump_json(indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
