from datetime import datetime, timedelta
from decimal import Decimal

from predict_engine.data import InstrumentKey
from predict_engine.features.minute_bars import MinuteBar
from predict_engine.labels.contracts import (
    ExecutionProxy,
    LabelConfig,
    OutcomeWindow,
)


class OutcomeUnavailable(ValueError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class OutcomeSeries:
    def __init__(self, instrument: InstrumentKey, bars: tuple[MinuteBar, ...]) -> None:
        self.instrument = instrument
        starts = [bar.start for bar in bars]
        if starts != sorted(starts) or len(starts) != len(set(starts)):
            raise ValueError("outcome_bars_must_be_strictly_ordered")
        if any(bar.end - bar.start != timedelta(minutes=1) for bar in bars):
            raise ValueError("outcome_bars_must_be_one_minute")
        self._bars = {bar.start: bar for bar in bars}
        self._last_start = starts[-1] if starts else None

    def window(
        self,
        decision_time: datetime,
        horizon_minutes: int,
        config: LabelConfig,
    ) -> OutcomeWindow:
        expected_starts = tuple(
            decision_time + timedelta(minutes=offset)
            for offset in range(horizon_minutes + 1)
        )
        if self._last_start is None or self._last_start < expected_starts[-1]:
            raise OutcomeUnavailable("outcome_tail_incomplete")
        bars: list[MinuteBar] = []
        for start in expected_starts:
            bar = self._bars.get(start)
            if bar is None:
                raise OutcomeUnavailable("outcome_bar_missing")
            if bar.coverage_ratio < config.minimum_outcome_coverage:
                raise OutcomeUnavailable("outcome_coverage_insufficient")
            bars.append(bar)
        prices = tuple(self._price(bar, config.execution_proxy) for bar in bars)
        return OutcomeWindow(
            decision_time=decision_time,
            horizon_minutes=horizon_minutes,
            label_end_time=bars[-1].end,
            prices=prices,
            entry_price=prices[0],
            exit_price=prices[-1],
            proxy=config.execution_proxy,
        )

    @staticmethod
    def _price(bar: MinuteBar, proxy: ExecutionProxy) -> Decimal:
        if proxy is ExecutionProxy.NEXT_MINUTE_CLOSE_V1:
            return bar.close
        if bar.vwap is None:
            raise OutcomeUnavailable("execution_price_missing")
        return bar.vwap
