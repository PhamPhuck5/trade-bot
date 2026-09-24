from math import log, sqrt

from predict_engine.labels.contracts import (
    CostModelConfig,
    DirectionLabel,
    OutcomeWindow,
    TargetBundle,
)


def generate_targets(
    window: OutcomeWindow,
    costs: CostModelConfig,
) -> TargetBundle:
    forward_decimal = window.exit_price / window.entry_price - 1
    threshold_decimal = costs.direction_threshold_return
    if forward_decimal > threshold_decimal:
        direction = DirectionLabel.UP
    elif forward_decimal < -threshold_decimal:
        direction = DirectionLabel.DOWN
    else:
        direction = DirectionLabel.FLAT
    forward_return = float(forward_decimal)
    threshold = float(threshold_decimal)
    adjacent_returns = (
        log(float(current / previous))
        for previous, current in zip(
            window.prices,
            window.prices[1:],
            strict=False,
        )
    )
    realized_risk = sqrt(sum(value * value for value in adjacent_returns))
    return TargetBundle(
        horizon_minutes=window.horizon_minutes,
        direction=direction,
        forward_return=forward_return,
        realized_risk=realized_risk,
        direction_threshold_return=threshold,
        entry_price=window.entry_price,
        exit_price=window.exit_price,
        label_end_time=window.label_end_time,
        proxy=window.proxy,
    )
