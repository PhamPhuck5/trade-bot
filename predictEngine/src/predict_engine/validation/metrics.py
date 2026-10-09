from __future__ import annotations

from collections import defaultdict
from math import e, isfinite, sqrt
from statistics import NormalDist
from typing import Any

import numpy as np
import pyarrow as pa  # type: ignore[import-untyped]
from scipy.stats import rankdata  # type: ignore[import-untyped]

from predict_engine.experiments.metrics import avg_class, weighted_correlation, weighted_quantile
from predict_engine.simulation.contracts import PolicyConfig, ReplayAuthorization, ReplayInputs
from predict_engine.simulation.ledger import ReplayResult
from predict_engine.simulation.metrics import fold_metrics
from predict_engine.validation.contracts import (
    EvaluationError,
    EvaluationManifest,
    EvaluationPrediction,
    ValidationGateConfig,
)


def _identity(p: EvaluationPrediction) -> tuple[Any, ...]:
    return (
        p.base_example_id,
        p.feature_variant_id,
        p.instrument,
        p.decision_time,
        p.horizon_minutes,
        p.task,
        p.path_id,
    )


def _available(p: EvaluationPrediction, manifest: EvaluationManifest) -> bool:
    reference = (
        p.comparator_id in {c.comparator_id for c in manifest.comparators.comparators}
        or p.comparator_id == "baseline"
    )
    raw_reference = reference and p.prediction_status == "AVAILABLE_RAW_UNCALIBRATED"
    return (
        (p.prediction_status == "AVAILABLE" or raw_reference)
        and p.role != "UNAVAILABLE"
        and p.label_end_time <= manifest.locked_oos.end
        and (
            (
                p.raw_probabilities is not None
                if raw_reference
                else p.calibrated_probabilities is not None
            )
            if p.task == "direction"
            else p.evaluated_regression is not None
        )
    )


def _scores(rows: list[EvaluationPrediction], raw: bool = False) -> dict[str, Any]:
    w = np.asarray([p.sample_weight for p in rows])

    def avg(x: Any) -> float:
        return float(np.average(x, weights=w))

    if rows[0].task == "direction":
        probs = np.asarray(
            [
                p.raw_probabilities
                if raw or p.prediction_status == "AVAILABLE_RAW_UNCALIBRATED"
                else p.calibrated_probabilities
                for p in rows
            ],
            dtype=float,
        )
        if probs.shape != (len(rows), 3) or not np.isfinite(probs).all():
            raise EvaluationError("EVALUATION_MANIFEST_INVALID")
        y = np.asarray([("down", "flat", "up").index(p.target_direction) for p in rows])
        predicted = probs.argmax(1)
        confusion = [
            [float(w[(y == i) & (predicted == j)].sum()) for j in range(3)] for i in range(3)
        ]
        recalls = [avg_class(y, predicted, w, k) for k in range(3)]
        f1 = [
            2 * confusion[k][k] / (sum(confusion[k]) + sum(r[k] for r in confusion))
            if sum(confusion[k]) + sum(r[k] for r in confusion)
            else 0.0
            for k in range(3)
        ]
        reliability = []
        ece = 0.0
        confidence = probs.max(1)
        for b in range(10):
            mask = (confidence >= b / 10) & (
                confidence < (b + 1) / 10 if b < 9 else confidence <= 1
            )
            mass = float(w[mask].sum())
            accuracy = float(np.average((y == predicted)[mask], weights=w[mask])) if mass else None
            mean = float(np.average(confidence[mask], weights=w[mask])) if mass else None
            if mean is not None and accuracy is not None:
                ece += mass / float(w.sum()) * abs(mean - accuracy)
            reliability.append(
                dict(
                    bucket=b,
                    n=int(mask.sum()),
                    weighted_support=mass,
                    accuracy=accuracy,
                    confidence=mean,
                )
            )
        return dict(
            log_loss=avg(-np.log(np.clip(probs[np.arange(len(y)), y], 1e-15, 1))),
            brier=avg(((probs - np.eye(3)[y]) ** 2).sum(1)),
            ece=ece,
            macro_f1=float(np.mean(f1)),
            balanced_accuracy=float(np.mean([v for v in recalls if v is not None]))
            if all(v is not None for v in recalls)
            else None,
            confusion=confusion,
            reliability=reliability,
        )
    y = np.asarray([p.target_value for p in rows], dtype=float)
    values = np.asarray(
        [p.raw_regression if raw else p.evaluated_regression for p in rows], dtype=float
    )
    if (
        not np.isfinite(y).all()
        or not np.isfinite(values).all()
        or (rows[0].task == "realized_risk" and not raw and (values < 0).any())
    ):
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    residual = values - y
    result: dict[str, Any] = dict(
        mae=avg(abs(residual)),
        rmse=sqrt(avg(residual**2)),
        bias=avg(residual),
        median_bias=weighted_quantile(residual, w, 0.5),
        spearman=weighted_correlation(rankdata(y), rankdata(values), w),
        sign_accuracy=avg(np.sign(y) == np.sign(values)),
        residual_q05=weighted_quantile(residual, w, 0.05),
        residual_q95=weighted_quantile(residual, w, 0.95),
        interval_coverage=None,
        interval_status="INTERVAL_NOT_DECLARED",
    )
    high = y >= weighted_quantile(y, w, 0.9)
    result["tail_mae"] = float(np.average(abs(residual[high]), weights=w[high]))
    result["underprediction_rate"] = avg(values < y)
    result["overprediction_rate"] = avg(values > y)
    interval_rows = [
        i
        for i, p in enumerate(rows)
        if p.interval_lower is not None and p.interval_upper is not None
    ]
    if len(interval_rows) == len(rows):
        covered = np.asarray(
            [
                p.interval_lower is not None
                and p.target_value is not None
                and p.interval_upper is not None
                and p.interval_lower <= p.target_value <= p.interval_upper
                for p in rows
            ]
        )
        result["interval_coverage"] = avg(covered)
        result["interval_status"] = "DESCRIPTIVE_FROZEN"
    # Fixed sign buckets do not introduce OOS-fitted boundaries.
    result["prediction_buckets"] = [
        dict(
            bucket=k,
            n=int((np.sign(values) == k).sum()),
            weighted_support=float(w[np.sign(values) == k].sum()),
            observed_mean=float(
                np.average(y[np.sign(values) == k], weights=w[np.sign(values) == k])
            )
            if (np.sign(values) == k).any()
            else None,
        )
        for k in (-1, 0, 1)
    ]
    return result


def predictive_metrics(
    predictions: tuple[EvaluationPrediction, ...], manifest: EvaluationManifest
) -> Any:
    index: dict[tuple[Any, ...], list[EvaluationPrediction]] = defaultdict(list)
    groups: dict[tuple[Any, ...], list[EvaluationPrediction]] = defaultdict(list)
    for p in predictions:
        if (
            p.horizon_minutes not in manifest.horizons
            or p.instrument not in manifest.universe
            or not manifest.locked_oos.start <= p.decision_time < manifest.locked_oos.end
        ):
            raise EvaluationError("EVALUATION_MANIFEST_INVALID")
        index[_identity(p)].append(p)
        groups[
            (p.task, p.horizon_minutes, p.comparator_id, p.role, p.contract_id, p.path_id)
        ].append(p)
    references = {c.comparator_id for c in manifest.comparators.comparators} | {"baseline"}
    records = []
    for key, group in sorted(groups.items(), key=lambda item: str(item[0])):
        task, horizon, comparator, role, contract, path = key
        slices: dict[str, list[EvaluationPrediction]] = {"combined": group}
        for dimension, attr in (
            ("instrument", "instrument"),
            ("condition", "condition"),
            ("class", "material_class"),
            ("period", "period_id"),
            ("market_bucket", "market_bucket"),
            ("quality_tier", "quality_tier"),
            ("gap_profile", "gap_profile"),
            ("variant_kind", "variant_kind"),
        ):
            values = {
                v
                for p in group
                for v in (p.condition if dimension == "condition" else (getattr(p, attr),))
                if v is not None
            }
            if dimension == "class":
                values.update(manifest.request.slices.mandatory_classes)
            if dimension == "period":
                values.update(p.period_id for p in manifest.request.slices.periods)
            if dimension == "market_bucket":
                values.update(b.bucket_id for b in manifest.request.slices.market_buckets)
            if dimension == "instrument":
                values.update(manifest.universe)
            if dimension == "condition" and role == "FALLBACK":
                values.update(
                    c
                    for e in manifest.horizon_evidence
                    if e.horizon_minutes == horizon
                    for c in e.supported_conditions
                )
            for value in sorted(values):
                slices[f"{dimension}={value}"] = (
                    [p for p in group if value in p.condition]
                    if dimension == "condition"
                    or (dimension == "class" and value in manifest.request.slices.mandatory_classes)
                    else [p for p in group if getattr(p, attr) == value]
                )
        for slice_id, selected in slices.items():
            paired = []
            reasons: set[str] = set()
            seen: set[tuple[Any, ...]] = set()
            for p in selected:
                identity = _identity(p)
                if identity in seen:
                    raise EvaluationError("EVALUATION_MANIFEST_INVALID")
                seen.add(identity)
                peers = [
                    q
                    for q in index[identity]
                    if q.role == role
                    and (
                        (q.comparator_id in references)
                        if comparator == "candidate"
                        else q.comparator_id == "candidate"
                    )
                ]
                if comparator not in references and comparator != "candidate":
                    peers = [
                        q
                        for q in index[identity]
                        if q.comparator_id in references
                        and q.role == ("PRIMARY" if role == "DIAGNOSTIC_PRIMARY" else role)
                    ]
                if (
                    len(peers) != 1
                    or not _available(p, manifest)
                    or not _available(peers[0], manifest)
                ):
                    reasons.add("MISSING_PAIRED_PREDICTION")
                    if p.label_end_time > manifest.locked_oos.end:
                        reasons.add("OUTCOME_OUTSIDE_EVALUATION_WINDOW")
                    reasons.update(p.reasons)
                    continue
                q = peers[0]
                if (p.target_direction, p.target_value, p.label_end_time, p.sample_weight) != (
                    q.target_direction,
                    q.target_value,
                    q.label_end_time,
                    q.sample_weight,
                ):
                    raise EvaluationError("EVALUATION_MANIFEST_INVALID")
                paired.append(p)
            supported = len(paired) >= manifest.request.gates.min_slice_examples
            scored_values = _scores(paired) if supported else dict(log_loss=None, mae=None)
            raw_values = _scores(paired, raw=True) if supported else dict(log_loss=None, mae=None)
            record = dict(
                task=task,
                horizon_minutes=horizon,
                comparator_id=comparator,
                role=role,
                contract_id=contract,
                path_id=path,
                slice_id=slice_id,
                source_examples=len(seen),
                paired_examples=len(paired),
                weighted_support=sum(p.sample_weight for p in paired),
                status="PASS" if supported else "INSUFFICIENT_SLICE_SUPPORT",
                reasons=sorted(reasons | (set() if supported else {"INSUFFICIENT_SLICE_SUPPORT"})),
                **scored_values,
            )
            record.update({f"raw_{k}": v for k, v in raw_values.items()})
            records.append(record)
    names = sorted({name for record in records for name in record})
    return pa.table({name: [record.get(name) for record in records] for name in names})


def block_bootstrap(daily: tuple[float, ...], gates: ValidationGateConfig) -> dict[str, Any]:
    values = np.asarray(daily, dtype=float)
    if not np.isfinite(values).all():
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    supported = len(values) >= max(gates.min_calendar_days, gates.bootstrap_block_days, 2)
    result: dict[str, Any] = dict(
        status="PASS" if supported else "INSUFFICIENT_LOCKED_OOS_SUPPORT",
        days=len(values),
        effect=float(values.mean()) if len(values) else None,
        ci_lower=None,
        ci_upper=None,
        confidence=gates.bootstrap_confidence,
        block_days=gates.bootstrap_block_days,
        replicates=gates.bootstrap_replicates,
        seed=gates.bootstrap_seed,
        dispersion=float(values.std()) if len(values) else None,
        worst_period=float(values.min()) if len(values) else None,
        majority_period_win_rate=float((values > 0).mean()) if len(values) else None,
    )
    if supported:
        rng = np.random.default_rng(gates.bootstrap_seed)
        block = gates.bootstrap_block_days
        # Moving blocks preserve local time dependence without circular end/start joins.
        means = []
        for _ in range(gates.bootstrap_replicates):
            starts = rng.integers(
                0, len(values) - block + 1, size=(len(values) + block - 1) // block
            )
            sample = np.concatenate([values[s : s + block] for s in starts])[: len(values)]
            means.append(float(sample.mean()))
        tail = (1 - gates.bootstrap_confidence) / 2
        result["ci_lower"], result["ci_upper"] = (
            float(v) for v in np.quantile(means, [tail, 1 - tail])
        )
    return result


def economic_metrics(
    inputs: ReplayInputs,
    replay: ReplayResult,
    policy: PolicyConfig,
    manifest: EvaluationManifest,
    *,
    authorization: ReplayAuthorization | None = None,
) -> dict[str, Any]:
    result = fold_metrics(inputs, replay, policy, authorization=authorization)
    daily = [v for v in result["daily_net_returns"].values() if v is not None]
    std = float(np.std(daily, ddof=1)) if len(daily) > 1 else 0.0
    downside = sqrt(float(np.mean(np.minimum(daily, 0) ** 2))) if daily else 0.0
    mean = float(np.mean(daily)) if daily else None
    complete = result["economic_complete"]
    annual = manifest.request.gates.annualization_days
    search_count = (
        manifest.request.candidate_experiment_count * manifest.request.policy_experiment_count
    )
    dsr = (
        deflated_sharpe(tuple(daily), search_count)
        if complete
        else dict(value=None, status="INCOMPLETE_ECONOMIC_EVIDENCE")
    )
    result.update(
        gross_pnl=replay.market_pnl,
        net_pnl=replay.net_pnl,
        execution_cost=replay.cost,
        funding_pnl=replay.funding_pnl,
        reconciliation_error=replay.reconciliation_error,
        accounting_status=replay.accounting_status,
        failure_reason_counts=dict(replay.reason_counts),
        annualization_days=annual,
        sharpe=mean / std * sqrt(annual) if complete and mean is not None and std > 0 else None,
        sortino=mean / downside * sqrt(annual)
        if complete and mean is not None and downside > 0
        else None,
        cost_gross_ratio=replay.cost / abs(replay.market_pnl)
        if complete and replay.market_pnl
        else None,
        fee_cost=None,
        spread_cost=None,
        slippage_cost=None,
        cost_component_status="COMBINED_RESEARCH_COST_ONLY",
        deflated_sharpe=dsr["value"],
        deflated_sharpe_status=dsr["status"],
        experiment_count=manifest.request.candidate_experiment_count
        * manifest.request.policy_experiment_count,
    )
    contributions = {
        i: dict(market_pnl=0.0, cost=0.0, funding_pnl=0.0, turnover=0.0) for i in inputs.universe
    }
    for row in replay.ledger:
        if row.instrument in contributions:
            for name in contributions[row.instrument]:
                contributions[row.instrument][name] += getattr(row, name)
    result["instrument_contributions"] = contributions
    open_trade: dict[str, float] = defaultdict(float)
    closed_trades: list[float] = []
    exposure_seconds = 0.0
    previous_time: dict[str, Any] = {}
    for ledger_row in replay.ledger:
        instrument = ledger_row.instrument
        if instrument in previous_time:
            exposure_seconds += (
                abs(ledger_row.q_before)
                * (ledger_row.event_time - previous_time[instrument]).total_seconds()
            )
        previous_time[instrument] = ledger_row.event_time
        open_trade[instrument] += ledger_row.market_pnl + ledger_row.funding_pnl
        reversal = ledger_row.q_before * ledger_row.q_after < 0
        closing = ledger_row.q_before != 0 and (ledger_row.q_after == 0 or reversal)
        opening_cost = ledger_row.cost / 2 if reversal else 0.0
        open_trade[instrument] -= ledger_row.cost - opening_cost
        if closing:
            closed_trades.append(open_trade[instrument])
            open_trade[instrument] = -opening_cost
    supported_trades = (
        complete and len(closed_trades) == replay.completed_trades and bool(closed_trades)
    )
    losses = -sum(value for value in closed_trades if value < 0)
    result.update(
        trade_hit_rate=sum(value > 0 for value in closed_trades) / len(closed_trades)
        if supported_trades
        else None,
        average_trade_net=sum(closed_trades) / len(closed_trades) if supported_trades else None,
        profit_factor=sum(value for value in closed_trades if value > 0) / losses
        if supported_trades and losses > 0
        else None,
        exposure_seconds=exposure_seconds,
        trade_statistics_status="PASS" if supported_trades else "INSUFFICIENT_TRADE_SUPPORT",
    )
    result["leave_one_instrument_out"] = {
        i: sum(
            v["market_pnl"] - v["cost"] + v["funding_pnl"]
            for j, v in contributions.items()
            if i != j
        )
        if complete
        else None
        for i in inputs.universe
    }
    peak = 1.0
    underwater_start = None
    duration = 0.0
    for equity_row in replay.equity:
        if equity_row.equity is None:
            continue
        if equity_row.equity >= peak:
            peak, underwater_start = equity_row.equity, None
        else:
            underwater_start = underwater_start or equity_row.event_time
            duration = max(duration, (equity_row.event_time - underwater_start).total_seconds())
    result["drawdown_duration_seconds"] = duration if complete else None
    return result


def deflated_sharpe(
    daily: tuple[float, ...], experiment_count: int, *, trial_sharpe_variance: float | None = None
) -> dict[str, Any]:
    """Bailey/Lopez de Prado (2014), https://www.davidhbailey.com/dhbpapers/deflated-sharpe.pdf.

    Search variance is distinct from daily return variance. Do not infer it from one
    selected strategy. With multiple declared trials and absent variance, stay unavailable.
    Counts represent independent trials; correlated tournament evidence needs its own freeze.
    """
    values = np.asarray(daily, dtype=float)
    result: dict[str, Any] = dict(
        value=None,
        status="MOMENT_SUPPORT_UNAVAILABLE",
        days=len(values),
        experiment_count=experiment_count,
        trial_sharpe_variance=trial_sharpe_variance,
    )
    if type(experiment_count) is not int or experiment_count < 1 or not np.isfinite(values).all():
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    if len(values) < 4 or float(values.std()) == 0:
        return result
    if experiment_count > 1 and trial_sharpe_variance is None:
        result["status"] = "TRIAL_SHARPE_VARIANCE_UNAVAILABLE"
        return result
    if trial_sharpe_variance is not None and (
        not isfinite(trial_sharpe_variance) or trial_sharpe_variance < 0
    ):
        raise EvaluationError("EVALUATION_MANIFEST_INVALID")
    normalized = (values - values.mean()) / values.std()
    skew, kurtosis = float(np.mean(normalized**3)), float(np.mean(normalized**4))
    sharpe = float(values.mean() / values.std(ddof=1))
    benchmark = 0.0
    normal = NormalDist()
    if experiment_count > 1:
        gamma = 0.5772156649015329
        benchmark = sqrt(trial_sharpe_variance or 0.0) * (
            (1 - gamma) * normal.inv_cdf(1 - 1 / experiment_count)
            + gamma * normal.inv_cdf(1 - 1 / (experiment_count * e))
        )
    variance_term = 1 - skew * sharpe + (kurtosis - 1) * sharpe**2 / 4
    if variance_term <= 0 or not isfinite(variance_term):
        return result
    probability = normal.cdf((sharpe - benchmark) * sqrt(len(values) - 1) / sqrt(variance_term))
    result.update(
        value=probability,
        status="PASS",
        skewness=skew,
        kurtosis=kurtosis,
        daily_sharpe=sharpe,
        benchmark_daily_sharpe=benchmark,
    )
    return result
