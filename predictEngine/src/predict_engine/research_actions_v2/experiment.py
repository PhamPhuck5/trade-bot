"""Run the predeclared development experiment with resumable prediction fits."""

import json
import platform
from bisect import bisect_left, bisect_right
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
from math import copysign, fsum, isclose
from operator import attrgetter, itemgetter
from pathlib import Path
from time import perf_counter
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.compute as pc  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
from numpy.typing import NDArray

from predict_engine.datasets.artifacts import _sha256
from predict_engine.models.handoff import Handoff, load_handoff
from predict_engine.simulation.replay_source import execution_bars

from .contracts import AccountState, Decision, Forecast, FundingPayment, MarketBar, PolicyConfig
from .data import (
    HORIZONS,
    INNER_DAYS,
    MAX_ANCHOR_SECONDS,
    MAX_TRAIN_ROWS,
    TRAIN_MINUTES,
    dataset_arrays,
    feature_columns,
    fold_arrays,
    scan_development,
)
from .models import FAMILIES, PARAMETERS, fit_predict, fit_risk
from .policy import choose_target, position_action
from .simulation import DecisionPolicy, simulate


def write_json(path: Path, value: Any) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        json.dumps(value, indent=2, default=_encode, allow_nan=False) + "\n", encoding="utf-8"
    )
    tmp.replace(path)


def _encode(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"cannot encode {type(value).__name__}")


def read_json(path: Path) -> Any:
    return json.loads(path.read_bytes())


@dataclass(frozen=True)
class Setup:
    handoff: Handoff
    config: dict[str, Any]
    lineage: dict[str, Any]
    cache: Path
    start: datetime
    end: datetime


def verify_setup(
    dataset: Path, phase04: Path, cache: Path, config_path: Path, seals: Sequence[Path]
) -> Setup:
    handoff = load_handoff(dataset, phase04)
    config = read_json(config_path)
    folds = handoff.folds.folds
    start, end = folds[0].validation_start, datetime.fromisoformat(config["financial_end"])
    if (
        handoff.ref.manifest.dataset_id != config["dataset_id"]
        or tuple(config["horizons_minutes"]) != HORIZONS
        or len(folds) != 9
        or any(fold.effective_lookahead_minutes != 61 for fold in folds)
        or not start
        < folds[-1].validation_start
        < end
        < folds[-1].validation_end
        < handoff.seal.start
    ):
        raise ValueError("unexpected frozen dataset, fold manifest or financial window")
    seal_paths = tuple(dict.fromkeys((phase04 / "oos-seal.json", *seals)))
    seal_hashes = {str(path.resolve()): _sha256(path) for path in seal_paths}
    if set(seal_hashes.values()) != {config["expected_seal_sha256"]}:
        raise ValueError("source OOS seal hash changed")
    cache.mkdir(parents=True, exist_ok=True)
    lineage: dict[str, Any] = {
        "source": {
            "dataset_path": str(dataset.resolve()),
            "dataset_id": config["dataset_id"],
            "dataset_sha256": handoff.ref.manifest.parquet_sha256,
            "source_manifest_sha256": handoff.ref.manifest.source_manifest_sha256,
            "phase04_path": str(phase04.resolve()),
            "phase04_publication_sha256": _sha256(phase04 / "checksums.json"),
            "fold_manifest_sha256": _sha256(phase04 / "fold-manifest.json"),
            "oos_seal_sha256": seal_hashes,
            "oos_state": handoff.seal.state,
            "locked_oos_start": handoff.seal.start.isoformat(),
            "last_development_feature_scan_end": folds[-1].validation_end.isoformat(),
        },
        "environment": {
            "python": platform.python_version(),
            "os": platform.platform(),
            **{name: version(name) for name in ("numpy", "pyarrow", "scikit-learn", "lightgbm")},
            "estimator_cpu_threads": 1,
        },
        "config_sha256": _sha256(config_path),
        "source_code_sha256": {
            path.name: _sha256(path) for path in sorted(Path(__file__).parent.glob("*.py"))
        },
        "training": {
            "sampling_minutes_utc": TRAIN_MINUTES,
            "max_rows": MAX_TRAIN_ROWS,
            "inner_tail_days": INNER_DAYS,
            "validation_anchor_max_age_seconds": MAX_ANCHOR_SECONDS,
            "feature_columns": list(feature_columns(handoff.ref.manifest.columns)),
        },
    }
    return Setup(handoff, config, lineage, cache, start, end)


def prepare_data(setup: Setup) -> None:
    root = setup.cache
    columns = tuple(setup.lineage["training"]["feature_columns"])
    keys = {
        "source": setup.lineage["source"],
        "columns": list(columns),
        "financial_end": setup.end.isoformat(),
        "data_code_sha256": _sha256(Path(__file__).with_name("data.py")),
    }
    receipt_path = root / "development.json"
    if receipt_path.exists():
        receipt = read_json(receipt_path)
        if keys != receipt["inputs"] or any(
            _sha256(root / name) != digest for name, digest in receipt["files"].items()
        ):
            raise ValueError("development cache does not match the checked inputs")
    else:
        scan_development(setup.handoff, columns, root, setup.end)
        names = ["execution.parquet", *(f"development-h{h}.parquet" for h in HORIZONS)]
        receipt = {"inputs": keys, "files": {name: _sha256(root / name) for name in names}}
        write_json(receipt_path, receipt)
    setup.lineage["development_cache_sha256"] = receipt["files"]


def prediction_paths(setup: Setup, horizon: int, family: str) -> list[Path]:
    return [
        setup.cache / f"{index + 1:02d}-{horizon:02d}-{family}.parquet"
        for index, _ in enumerate(setup.handoff.folds.folds)
    ]


def _checkpoint(path: Path, keys: dict[str, Any]) -> dict[str, Any] | None:
    meta_path = path.with_suffix(".json")
    if not meta_path.exists():
        return None
    receipt = read_json(meta_path)
    if keys != receipt["inputs"] or _sha256(path) != receipt["sha256"]:
        raise ValueError(f"forecast checkpoint differs from expected inputs: {path.name}")
    return dict(receipt["result"])


def fit_folds(setup: Setup) -> list[dict[str, Any]]:
    prepare_data(setup)
    columns = tuple(setup.lineage["training"]["feature_columns"])
    records: list[dict[str, Any] | None] = []
    model_code = _sha256(Path(__file__).with_name("models.py"))
    fit_environment = setup.lineage["environment"]
    for horizon in HORIZONS:
        development_path = setup.cache / f"development-h{horizon}.parquet"
        horizon_keys = {
            "development_sha256": setup.lineage["development_cache_sha256"][development_path.name],
            "data_code_sha256": read_json(setup.cache / "development.json")["inputs"][
                "data_code_sha256"
            ],
            "model_code_sha256": model_code,
            "config_sha256": setup.lineage["config_sha256"],
            "environment": fit_environment,
            "fold_manifest_sha256": setup.lineage["source"]["fold_manifest_sha256"],
        }
        paths = {family: prediction_paths(setup, horizon, family) for family in FAMILIES}
        data = None
        for index, fold in enumerate(setup.handoff.folds.folds):
            results = {
                family: _checkpoint(
                    paths[family][index],
                    {
                        **horizon_keys,
                        "fold_id": fold.fold_id,
                        "family": family,
                    },
                )
                for family in FAMILIES
            }
            pending = [family for family, prior in results.items() if prior is None]
            if pending:
                if data is None:
                    data = dataset_arrays(
                        pq.read_table(development_path, use_threads=False), columns
                    )
                fold_data = fold_arrays(data, fold)
                started = perf_counter()
                vx = fold_data.validation.features
                risk = fit_risk(fold_data.train, vx)
                risk_seconds = perf_counter() - started
                validation = fold_data.validation
                label_end = validation.rows["label_end_time"]
                health = pa.array(validation.health)
                eligible = pc.and_(health, pc.less(label_end, fold.validation_end))
                financial_eligible = pc.and_(eligible, pc.less(label_end, setup.end))
                base = pa.table(
                    {
                        "decision_time": validation.rows["decision_time"],
                        "anchor_time": validation.rows["anchor_time"],
                        "label_end_time": label_end,
                        "quality_ok": health,
                        "diagnostic_eligible": eligible,
                        "financial_diagnostic_eligible": financial_eligible,
                        "target_return": validation.labels.returns,
                        "target_realized_risk": validation.labels.realized_risk,
                    }
                )
                for family in pending:
                    started = perf_counter()
                    pred = fit_predict(family, fold_data.train, vx, risk)
                    output = base.append_column("expected_return", pa.array(pred.mean))
                    output = output.append_column("risk", pa.array(pred.risk))
                    if pred.lower is not None and pred.upper is not None:
                        output = output.append_column("lower_p10", pa.array(pred.lower))
                        output = output.append_column("upper_p90", pa.array(pred.upper))
                    path = paths[family][index]
                    tmp = path.with_suffix(".tmp")
                    pq.write_table(output, tmp)
                    tmp.replace(path)
                    hash_value = _sha256(path)
                    result = {
                        **fold_data.lineage,
                        "horizon": horizon,
                        "family": family,
                        "predictions": path.name,
                        "prediction_sha256": hash_value,
                        "model_code_at_fit_sha256": model_code,
                        "calibration": pred.metadata,
                        "shared_risk_fit_seconds": risk_seconds,
                        "fit_predict_seconds": perf_counter() - started,
                        "validation_rows": output.num_rows,
                    }
                    write_json(
                        path.with_suffix(".json"),
                        {
                            "inputs": {**horizon_keys, "fold_id": fold.fold_id, "family": family},
                            "sha256": hash_value,
                            "result": result,
                        },
                    )
                    results[family] = result
                    print(
                        f"Fitted {family} h{horizon} fold {index + 1}/9 in "
                        f"{result['fit_predict_seconds']:.1f}s",
                        flush=True,
                    )
            records.extend(results[family] for family in FAMILIES)
            if not pending:
                print(f"Reused h{horizon} fold {index + 1}/9 predictions", flush=True)
    if len(records) != 81 or any(result is None for result in records):
        raise ArithmeticError("incomplete forecast grid")
    return [result for result in records if result is not None]


def active_profit(summary: dict[str, Any]) -> bool:
    return bool(summary["complete"] and summary["trade_count"] and summary["net_pnl"] > 0)


def fixed_allocation(forecast: Forecast, account: AccountState, config: PolicyConfig) -> Decision:
    decision = choose_target(forecast, account, config)
    if decision.action in {"WAIT", "HOLD"} or decision.target_exposure == 0:
        return decision
    current = account.position_qty * account.mark_price / account.equity
    if current and copysign(1.0, current) == copysign(1.0, decision.target_exposure):
        return Decision(current, "HOLD", "fixed_allocation_retain_units", 0.0)
    target = copysign(min(0.25, config.max_gross), decision.target_exposure)
    return Decision(target, position_action(current, target), "fixed_allocation_entry", 0.0)


def reconcile(
    result: dict[str, Any], funding: Sequence[FundingPayment], start: datetime, end: datetime
) -> dict[str, Any]:
    """Check the simulator using signed cashflows independent of wallet/trade accounting."""
    fills = result["fills"]
    fee_total = fsum(fill["fee"] for fill in fills)
    signed_fill_cash = fsum(-r["delta_qty"] * r["fill_price"] for r in fills) - fee_total
    qty, index = 0.0, 0
    settlements: list[dict[str, Any]] = []
    for payment in funding:
        if not start <= payment.event_time < end:
            continue
        while index < len(fills) and fills[index]["event_time"] <= payment.event_time:
            qty += fills[index]["delta_qty"]
            index += 1
        pnl = -qty * payment.mark_price * payment.rate
        settlements.append({"event_time": payment.event_time, "position_qty": qty, "cashflow": pnl})
    funding_total = fsum(row["cashflow"] for row in settlements)
    ending_qty = fsum(fill["delta_qty"] for fill in fills)
    marked = ending_qty * (result["equity"][-1]["mark_price"] or 0.0)
    summary = result["summary"]
    balance = fsum((summary["initial"], signed_fill_cash, funding_total, marked))
    error = balance - summary["last_known_equity"]
    if not (
        isclose(error, 0, abs_tol=1e-7)
        and isclose(fee_total, summary["fees"], abs_tol=1e-8)
        and isclose(funding_total, summary["funding_pnl"], abs_tol=1e-8)
        and (not summary["complete"] or isclose(ending_qty, 0, abs_tol=1e-10))
    ):
        raise ArithmeticError("independent signed-fill and funding reconciliation failed")
    for fill in fills:
        if fill["reason"] != "terminal" and not (
            fill["decision_time"] < fill["bar_end_time"] <= fill["event_time"]
        ):
            raise ArithmeticError("nonterminal fill violates next completed bar lineage")
    return {
        "equity_error": error,
        "signed_fill_cash": signed_fill_cash,
        "funding_total": funding_total,
        "funding_events": settlements,
        "ending_qty": ending_qty,
        "ending_market_value": marked,
        "fees": fee_total,
        "verified_ending_equity": balance,
    }


def _historical_funding(
    root: Path, setup: Setup
) -> tuple[list[FundingPayment], list[dict[str, Any]], dict[str, str]]:
    manifest = root / "manifest.json"
    if _sha256(manifest) != setup.handoff.ref.manifest.source_manifest_sha256:
        raise ValueError("Historian manifest differs from the frozen dataset source")
    entries = read_json(manifest)["artifacts"]
    first_slot = datetime(2026, 4, 1, tzinfo=UTC)
    expected = {first_slot + timedelta(hours=8 * index) for index in range(366)}
    checksums = {}
    records = []
    for artifact in entries:
        part = artifact["partition_values"]
        if (
            artifact["data_type"] != "funding"
            or any(
                part.get(key) != value
                for key, value in (
                    ("exchange", "binance"),
                    ("market_type", "usd_m_perpetual"),
                    ("symbol", "BTCUSDT"),
                    ("year", 2026),
                )
            )
            or part["month"] not in (4, 5, 6, 7)
        ):
            continue
        relative = artifact["relative_path"]
        path = root / relative
        if not path.resolve().is_relative_to(root.resolve()) or path.is_symlink():
            raise ValueError("funding artifact escapes the sealed source")
        digest = _sha256(path)
        if digest != artifact["sha256"]:
            raise ValueError("funding artifact checksum mismatch")
        checksums[relative] = digest
        table = pq.ParquetFile(path).read(
            columns=["funding_time", "funding_rate", "mark_price", "received_time"],
            use_threads=False,
        )
        for row in table.to_pylist():
            records.append(
                {
                    "event_time": row["funding_time"],
                    "rate": float(row["funding_rate"]),
                    "mark_price": float(row["mark_price"]),
                    "received_time": row["received_time"],
                    "artifact": relative,
                }
            )
    records.sort(key=lambda row: row["event_time"])
    slots = {
        row["event_time"].replace(
            hour=row["event_time"].hour // 8 * 8,
            minute=0,
            second=0,
            microsecond=0,
        )
        for row in records
    }
    if len(records) != len(expected) or slots != expected:
        raise ValueError("incomplete or duplicate historical funding")
    payments = [
        FundingPayment(row["event_time"], row["rate"], row["mark_price"]) for row in records
    ]
    return payments, records, checksums


def _bars(setup: Setup) -> list[MarketBar]:
    source = pq.ParquetFile(setup.cache / "execution.parquet")
    rows = (row for batch in source.iter_batches(batch_size=8192) for row in batch.to_pylist())
    sealed = setup.handoff.seal.start
    observed = execution_bars(rows, sealed, maximum_start=setup.end - timedelta(minutes=1))
    bars = [
        MarketBar(bar.bar_start + timedelta(minutes=1), bar.available_time, bar.vwap)
        for bar in observed
        if bar.available_time >= setup.start and bar.vwap is not None
    ]
    if not bars or bars[-1].end_time != setup.end:
        raise ValueError("financial window lacks an observable terminal VWAP")
    return bars


def _forecast_stream(
    setup: Setup, horizon: int, family: str
) -> tuple[list[Forecast], list[dict[str, Any]]]:
    forecasts: list[Forecast] = []
    diagnostics = []
    for path, fold in zip(
        prediction_paths(setup, horizon, family), setup.handoff.folds.folds, strict=True
    ):
        rows = pq.read_table(path, use_threads=False)
        actual_rows = rows.filter(pc.less(rows["decision_time"], setup.end))
        forecasts.extend(
            Forecast(time, time, mean, risk, horizon, health)
            for time, mean, risk, health in zip(
                *(
                    actual_rows[column].to_pylist()
                    for column in ("decision_time", "expected_return", "risk", "quality_ok")
                ),
                strict=True,
            )
        )
        left, right = fold.validation_start, min(fold.validation_end, setup.end)
        minutes = int((right - left).total_seconds() // 60)
        diagnostics.append(
            {
                "fold_id": fold.fold_id,
                "financial_start": left,
                "financial_end": right,
                "partial": right < fold.validation_end,
                "anticipated_financial_minutes": minutes,
                "financial_rows": actual_rows.num_rows,
                "unavailable_financial_minutes": minutes - actual_rows.num_rows,
                "quality_rejected_financial_rows": actual_rows.num_rows
                - sum(actual_rows["quality_ok"].to_pylist()),
                "financial": _score(rows, "financial_diagnostic_eligible"),
                "full_validation": _score(rows, "diagnostic_eligible"),
            }
        )
    return forecasts, diagnostics


def _score(rows: Any, mask: str) -> dict[str, Any]:
    eligible = rows.filter(rows[mask])
    if not eligible.num_rows:
        return {"rows": 0}
    mean, risk, actual, realized = (
        eligible[column].to_numpy(zero_copy_only=False)
        for column in ("expected_return", "risk", "target_return", "target_realized_risk")
    )
    error = mean - actual
    result: dict[str, Any] = {
        "rows": len(actual),
        "mean_mae": float(np.mean(np.abs(error))),
        "mean_rmse": float(np.sqrt(np.mean(error**2))),
        "mean_bias": float(np.mean(error)),
        "sign_accuracy": float(np.mean(np.sign(mean) == np.sign(actual))),
        "zero_forecast_mae": float(np.mean(np.abs(actual))),
        "realized_risk_mae": float(np.mean(np.abs(risk - realized))),
        "predicted_risk_mean": float(np.mean(risk)),
        "realized_risk_mean": float(np.mean(realized)),
    }
    if "lower_p10" in eligible.column_names:
        lower, upper = [
            eligible[column].to_numpy(zero_copy_only=False) for column in ("lower_p10", "upper_p90")
        ]
        result.update(
            coverage_p10_p90=float(np.mean((lower <= actual) & (actual <= upper))),
            lower_tail=float(np.mean(actual < lower)),
            upper_tail=float(np.mean(actual > upper)),
            mean_interval_width=float(np.mean(upper - lower)),
        )
    return result


def _distribution(replay: dict[str, Any]) -> dict[str, Any]:
    exposure = np.fromiter(
        (r["exposure"] for r in replay["equity"] if r["exposure"] is not None), dtype=float
    )
    target = np.fromiter((abs(r["target_exposure"]) for r in replay["fills"]), dtype=float)
    turnover = np.fromiter((r["turnover_notional"] for r in replay["fills"]), dtype=float)

    def percentiles(values: NDArray[np.float64]) -> list[float] | None:
        return np.quantile(values, [0.05, 0.5, 0.95, 1.0]).tolist() if values.size else None

    return {
        "quantile_probabilities": [0.05, 0.5, 0.95, 1.0],
        "absolute_exposure_quantiles": percentiles(np.abs(exposure)),
        "long_events": int(np.count_nonzero(exposure > 0)),
        "short_events": int(np.count_nonzero(exposure < 0)),
        "flat_events": int(np.count_nonzero(exposure == 0)),
        "absolute_fill_target_quantiles": percentiles(target),
        "fill_turnover_quantiles_usdt": percentiles(turnover),
        "filled_actions": dict(Counter(row["action"] for row in replay["fills"])),
        "peak_executed_gross": max(
            (abs(row["exposure"] or 0) for row in replay["fills"]), default=0
        ),
    }


def _local_months(start: datetime, end: datetime) -> list[tuple[str, datetime, datetime]]:
    zone = ZoneInfo("Asia/Ho_Chi_Minh")
    months = []
    for month in (4, 5, 6, 7):
        left = datetime(2026, month, 1, tzinfo=zone).astimezone(UTC)
        right = datetime(2026, month + 1, 1, tzinfo=zone).astimezone(UTC)
        months.append((f"2026-{month:02d}", max(start, left), min(end, right)))
    return months


def _periods(
    replay: dict[str, Any], periods: Sequence[tuple[str, datetime, datetime]], end: datetime
) -> list[dict[str, Any]]:
    equity = replay["equity"]
    periods_result = []
    for name, left, right in periods:
        parts = {}
        for field, key in (
            ("equity", "event_time"),
            ("fills", "event_time"),
            ("trades", "exit_time"),
            ("actions", "event_time"),
        ):
            sequence = replay[field]
            i = bisect_left(sequence, left, key=itemgetter(key))
            j = (
                bisect_right(sequence, right, key=itemgetter(key))
                if right == end
                else bisect_left(sequence, right, key=itemgetter(key))
            )
            parts[field] = sequence[i:j]
        i = bisect_left(equity, left, key=itemgetter("event_time"))
        initial = equity[i - 1]["equity"] if i else replay["summary"]["initial"]
        samples = parts["equity"]
        ending = samples[-1]["equity"] if samples else initial
        curve = np.asarray([initial, *(row["equity"] for row in samples)])
        peaks = np.maximum.accumulate(curve)
        fills = parts["fills"]
        reasons = Counter(row["reason"] for row in parts["actions"])
        exposure = [abs(row["exposure"]) for row in samples if row["exposure"] is not None]
        periods_result.append(
            {
                "period": name,
                "start": left,
                "end": right,
                "starting_equity": initial,
                "ending_marked_equity": ending,
                "net_pnl": ending - initial,
                "end_units": samples[-1]["position_qty"] if samples else None,
                "fees": fsum(row["fee"] for row in fills),
                "slippage_cost": fsum(row["slippage_cost"] for row in fills),
                "funding_pnl": fsum(row["funding_pnl"] for row in samples),
                "turnover_notional": fsum(row["turnover_notional"] for row in fills),
                "max_drawdown_pct": 100 * float(np.max((peaks - curve) / peaks)),
                "mean_absolute_exposure": fsum(exposure) / len(exposure) if exposure else 0.0,
                "actions": dict(Counter(row["action"] for row in parts["actions"])),
                "risk_stop_count": reasons["drawdown_stop"],
                "staleness_count": reasons["stale_forecast"],
                "trade_count": len(parts["trades"]),
                "fill_count": len(fills),
            }
        )
    if not isclose(
        fsum(part["net_pnl"] for part in periods_result),
        replay["summary"]["last_known_equity"] - replay["summary"]["initial"],
        abs_tol=1e-8,
    ):
        raise ArithmeticError("continuous period breakdown does not reconcile to equity")
    return periods_result


def _daily_curve(replay: dict[str, Any]) -> list[dict[str, Any]]:
    by_day: dict[Any, dict[str, Any]] = {}
    zone = ZoneInfo("Asia/Ho_Chi_Minh")
    for row in replay["equity"]:
        day = row["event_time"].astimezone(zone).date()
        by_day[day] = {
            "event_time": row["event_time"],
            "equity": row["equity"],
            "drawdown_pct": row["drawdown_pct"],
        }
    return list(by_day.values())


def _window(
    forecasts: list[Forecast],
    bars: list[MarketBar],
    funding: list[FundingPayment],
    profile: PolicyConfig,
    initial: float,
    start: datetime,
    end: datetime,
    *,
    policy: DecisionPolicy = choose_target,
    opening_target: float | None = None,
) -> dict[str, Any]:
    f0 = bisect_left(forecasts, start, key=attrgetter("decision_time"))
    f1 = bisect_left(forecasts, end, key=attrgetter("decision_time"))
    b0 = bisect_left(bars, start, key=attrgetter("end_time"))
    b1 = bisect_right(bars, end, key=attrgetter("end_time"))
    return simulate(
        forecasts[f0:f1],
        bars[b0:b1],
        funding,
        profile,
        initial_cash=initial,
        start=start,
        end=end,
        decision_policy=policy,
        opening_target=opening_target,
    )


def _summary(
    result: dict[str, Any],
    funding: list[FundingPayment],
    start: datetime,
    end: datetime,
) -> dict[str, Any]:
    audit = reconcile(result, funding, start, end)
    distribution = _distribution(result)
    if distribution["peak_executed_gross"] > 1 + 1e-10:
        raise ArithmeticError("executed exposure exceeds 1x equity")
    return {
        **result["summary"],
        "active_net_profit": active_profit(result["summary"]),
        "distributions": distribution,
        "independent_equity_error": audit["equity_error"],
    }


def _audit(
    trial: str,
    replay: dict[str, Any],
    forecasts: list[Forecast],
    funding: list[FundingPayment],
    start: datetime,
    end: datetime,
) -> dict[str, Any]:
    contract = reconcile(replay, funding, start, end)
    active = [row for row in replay["fills"] if row["reason"] != "terminal"][:12]
    decision_times = {row["decision_time"] for row in active}
    forecast_times = {
        row["forecast_decision_time"]
        for row in replay["actions"]
        if row["event_time"] in decision_times
    }
    return {
        "trial": trial,
        "signed_fill_and_funding_reconciliation": contract,
        "all_fills": replay["fills"],
        "directional_trades": replay["trades"],
        "representative_actions": [
            row for row in replay["actions"] if row["event_time"] in decision_times
        ],
        "representative_forecasts": [
            asdict(row) for row in forecasts if row.decision_time in forecast_times
        ],
        "equity_at_representative_fills": [
            row
            for row in replay["equity"]
            if row["event_time"] in {fill["event_time"] for fill in active}
        ],
    }


def evaluate(
    setup: Setup,
    fit_records: list[dict[str, Any]],
    historian: Path,
    prior_path: Path,
) -> tuple[dict[str, Any], dict[str, Any]]:
    started = perf_counter()
    config = setup.config
    initial = float(config["initial_cash"])
    fee, slippage, stress = (
        float(config[field]) for field in ("fee_rate", "slippage", "stress_slippage")
    )
    profiles = [
        PolicyConfig(**profile, fee_rate=fee, slippage=slippage) for profile in config["profiles"]
    ]
    bars = _bars(setup)
    funding, original_funding, funding_sha = _historical_funding(historian, setup)
    start, end = setup.start, setup.end
    months = _local_months(start, end)
    folds = [
        (fold.fold_id, fold.validation_start, min(fold.validation_end, end))
        for fold in setup.handoff.folds.folds
    ]
    prior_all = read_json(prior_path)
    prior = [row for row in prior_all["results"] if row["scenario"] == "full_period_threshold_grid"]
    if (
        len(prior) != 5
        or prior_all["metadata"]["dataset_id"] != config["dataset_id"]
        or any(
            datetime.fromisoformat(row["start"]) != start
            or datetime.fromisoformat(row["end"]) != end
            for row in prior
        )
    ):
        raise ValueError("prior frozen report does not match the comparison window and dataset")
    results: dict[str, Any] = {
        "status": "DEVELOPMENT_RESEARCH_ONLY",
        "generated_at": datetime.now(UTC),
        "financial_start": start,
        "financial_end": end,
        "financial_timezone": "Asia/Ho_Chi_Minh",
        "locked_oos_evaluated": False,
        "production_selection": None,
        "initial_cash": initial,
        "costs": {"fee_per_side": fee, "slippage_base": slippage, "slippage_stress": stress},
        "profiles": [asdict(profile) for profile in profiles],
        "estimator_parameters": PARAMETERS,
        "risk_estimator": {"model": "hgb", "target": "log_risk"},
        "lineage": setup.lineage,
        "frozen_h5": {
            "label": "Original frozen h5 capital report (different policy and fold-boundary exits)",
            "file_sha256": _sha256(prior_path),
            "source": str(prior_path.resolve()),
            "metadata": prior_all["metadata"],
            "rows": prior,
        },
        "fit_records": fit_records,
        "forecast_diagnostics": [],
        "trials": [],
        "references": [],
        "execution": {
            "price": "guarded DevelopmentReader entry/exit VWAP observations; completed minute",
            "observed_bars": len(bars),
            "missing_bars": int((end - start).total_seconds() // 60) + 1 - len(bars),
            "first_bar_end": bars[0].end_time,
            "last_bar_end": bars[-1].end_time,
            "funding_rows": len(original_funding),
            "funding_rows_in_financial_window": sum(
                start <= row.event_time < end for row in funding
            ),
            "funding_sha256": funding_sha,
            "historian_root": str(historian.resolve()),
            "funding_availability": (
                "ex-post cash settlements only; original receipt times in audit"
            ),
        },
    }
    audit: dict[str, Any] = {
        "funding_source_records": original_funding,
        "representative_active": [],
    }
    for name, target in (("cash", None), ("passive-long", 1.0)):
        passive_profile = PolicyConfig(name, 0.0, 1.0, 1.0, fee_rate=fee, slippage=slippage)
        case: dict[str, Any] = {"id": name}
        for mode, price_slippage in (("baseline", slippage), ("stress", stress)):
            profile = replace(passive_profile, slippage=price_slippage)
            replay = _window([], bars, funding, profile, initial, start, end, opening_target=target)
            case[mode] = _summary(replay, funding, start, end)
            if mode == "baseline":
                case.update(
                    daily_curve=_daily_curve(replay),
                    folds=_periods(replay, folds, end),
                    months_continuous=_periods(replay, months, end),
                )
                if name == "passive-long":
                    audit["passive_reference"] = _audit(name, replay, [], funding, start, end)
            del replay
        results["references"].append(case)

    audit_candidates: dict[str, tuple[int, int, PolicyConfig]] = {}
    for horizon in HORIZONS:
        for family in FAMILIES:
            forecasts, diagnostics = _forecast_stream(setup, horizon, family)
            results["forecast_diagnostics"].append(
                {
                    "horizon": horizon,
                    "family": family,
                    "folds": diagnostics,
                }
            )
            for profile in profiles:
                trial_id = f"{family}-h{horizon}-{profile.name}"
                trial: dict[str, Any] = {
                    "id": trial_id,
                    "family": family,
                    "horizon": horizon,
                    "profile": profile.name,
                }
                for mode, profile_config, policy in (
                    ("baseline", profile, choose_target),
                    ("stress", replace(profile, slippage=stress), choose_target),
                    ("fixed_allocation", profile, fixed_allocation),
                    (
                        "fixed_allocation_stress",
                        replace(profile, slippage=stress),
                        fixed_allocation,
                    ),
                ):
                    replay = _window(
                        forecasts, bars, funding, profile_config, initial, start, end, policy=policy
                    )
                    trial[mode] = _summary(replay, funding, start, end)
                    if mode == "baseline":
                        trial.update(
                            daily_curve=_daily_curve(replay),
                            folds=_periods(replay, folds, end),
                            months_continuous=_periods(replay, months, end),
                        )
                        fill_count = int(trial[mode]["fill_count"])
                        if fill_count > audit_candidates.get(family, (0, 0, profile))[0]:
                            audit_candidates[family] = (fill_count, horizon, profile)
                    del replay
                monthly = []
                for month, left, right in months:
                    replay = _window(forecasts, bars, funding, profile, initial, left, right)
                    monthly.append(
                        {
                            "period": month,
                            "start": left,
                            "end": right,
                            **_summary(replay, funding, left, right),
                        }
                    )
                    del replay
                trial["months_reset"] = monthly
                results["trials"].append(trial)
                print(
                    f"Replayed {trial_id}: {trial['baseline']['fill_count']} fills, "
                    f"PnL {trial['baseline']['net_pnl']}; stress {trial['stress']['net_pnl']}",
                    flush=True,
                )
    for family, (_, horizon, profile) in audit_candidates.items():
        stream, _ = _forecast_stream(setup, horizon, family)
        replay = _window(stream, bars, funding, profile, initial, start, end)
        trial_id = f"{family}-h{horizon}-{profile.name}"
        audit["representative_active"].append(_audit(trial_id, replay, stream, funding, start, end))
        del replay, stream

    for path, expected in setup.lineage["source"]["oos_seal_sha256"].items():
        if _sha256(Path(path)) != expected:
            raise ValueError("OOS seal changed during the development experiment")
    results["seal_hashes_verified_after_replay"] = True
    results["evaluation_seconds"] = perf_counter() - started
    return results, audit
