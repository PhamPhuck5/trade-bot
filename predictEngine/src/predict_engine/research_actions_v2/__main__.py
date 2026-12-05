"""Local entry point for the fixed V2 development comparison."""

import argparse
from pathlib import Path

from .experiment import evaluate, fit_folds, verify_setup


def main() -> None:
    root = Path(__file__).resolve().parents[3]
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("dataset", "phase04", "output", "cache"):
        parser.add_argument(f"--{argument}", required=True, type=Path)
    parser.add_argument("--config", type=Path, default=root / "config/action_model_v2.json")
    parser.add_argument("--additional-seal", action="append", type=Path, default=[])
    parser.add_argument("--historian", type=Path)
    parser.add_argument("--prior", type=Path, help="original frozen h5 results.json")
    parser.add_argument("--fit-only", action="store_true")
    args = parser.parse_args()
    if not args.fit_only and (args.historian is None or args.prior is None):
        parser.error("--historian and --prior are required for financial evaluation")
    locations = [args.dataset.resolve(), args.phase04.resolve()]
    if args.historian is not None:
        locations.append(args.historian.resolve())
    if args.prior is not None:
        locations.append(args.prior.resolve().parent)
    targets = (args.cache.resolve(), args.output.resolve())
    if any(target.is_relative_to(source) for source in locations for target in targets):
        parser.error("cache and output must be outside immutable sources")
    if targets[0].is_relative_to(targets[1]) or targets[1].is_relative_to(targets[0]):
        parser.error("cache and output directories must be distinct")
    if not args.fit_only and args.output.exists() and any(args.output.iterdir()):
        parser.error("financial output directory must be new or empty")
    setup = verify_setup(args.dataset, args.phase04, args.cache, args.config, args.additional_seal)
    fits = fit_folds(setup)
    if not args.fit_only:
        from .reporting import publish

        results, audit = evaluate(setup, fits, args.historian, args.prior)
        publish(args.output, results, audit)


if __name__ == "__main__":
    main()
