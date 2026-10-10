from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from pydantic import Field

from predict_engine.data.contracts import FrozenModel, InstrumentKey
from predict_engine.models.bundles import load_horizon_bundle
from predict_engine.runtime.audit import JsonlAuditSink
from predict_engine.runtime.bundles import BundleCatalog, LoadedHorizonBundle
from predict_engine.runtime.config import RuntimePolicy
from predict_engine.runtime.contracts import PredictionRequest
from predict_engine.runtime.requirements import RequirementRequest
from predict_engine.runtime.service import InferenceRuntime


class RuntimeConfiguration(FrozenModel):
    bundle_paths: dict[int, Path]
    policy: RuntimePolicy = Field(default_factory=RuntimePolicy)
    audit_jsonl_path: Path | None = None


def _local(base: Path, path: Path) -> Path:
    return path if path.is_absolute() else base / path


def load_runtime_config(path: Path) -> InferenceRuntime:
    config = RuntimeConfiguration.model_validate_json(path.read_bytes())
    bundles: dict[int, LoadedHorizonBundle] = {}
    failures = {}
    for horizon, relative in config.bundle_paths.items():
        if horizon <= 0:
            raise ValueError("RUNTIME_CONFIG_INVALID")
        try:
            bundle = load_horizon_bundle(
                _local(path.parent, relative),
                allow_primary_only_diagnostics=config.policy.allow_primary_only_diagnostics,
            )
            if bundle.capabilities.horizon_minutes != horizon:
                raise ValueError("MODEL_INPUT_CONTRACT_MISMATCH")
            BundleCatalog.from_loaded(
                (bundle,),
                allow_primary_only_diagnostics=config.policy.allow_primary_only_diagnostics,
            )
            bundles[horizon] = bundle
        except ValueError as exc:
            failures[horizon] = str(exc)
    sink = (
        JsonlAuditSink(_local(path.parent, config.audit_jsonl_path))
        if config.audit_jsonl_path
        else None
    )
    return InferenceRuntime(
        BundleCatalog(bundles, activation_failures=failures), policy=config.policy, audit_sink=sink
    )


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(prog="predict-engine-runtime")
    commands = result.add_subparsers(dest="command", required=True)
    describe = commands.add_parser(
        "describe", help="Describe verified local bundle input requirements"
    )
    describe.add_argument("--runtime-config", required=True, type=Path)
    describe.add_argument("--instrument", required=True)
    describe.add_argument("--horizons", required=True)
    predict = commands.add_parser("predict", help="Predict from a supplied canonical JSON request")
    predict.add_argument("--runtime-config", required=True, type=Path)
    predict.add_argument("--request", required=True, type=Path)
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        runtime = load_runtime_config(args.runtime_config)
        if args.command == "describe":
            exchange, market_type, symbol = args.instrument.split(":")
            instrument = InstrumentKey.model_validate(
                dict(exchange=exchange, market_type=market_type, symbol=symbol)
            )
            horizons = tuple(int(value) for value in args.horizons.split(","))
            payload = runtime.describe_requirements(
                RequirementRequest(instrument=instrument, horizons_minutes=horizons)
            ).model_dump(mode="json")
        else:
            request = PredictionRequest.model_validate_json(args.request.read_bytes())
            payload = runtime.predict(request).model_dump(mode="json")
        print(json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False))
        return 0
    except (OSError, ValueError, KeyError, TypeError):
        print("RUNTIME_CONFIG_INVALID", file=sys.stderr)
        return 2


def entrypoint() -> None:
    raise SystemExit(main())


if __name__ == "__main__":
    entrypoint()
