from datetime import UTC, datetime, timedelta

import numpy as np

from predict_engine.research_actions_v2.contracts import AccountState, Forecast, PolicyConfig
from predict_engine.research_multiframe_v3.common import minute
from predict_engine.research_targets_v4.multi_range import MODELS, training_rows
from predict_engine.research_targets_v4.range_actions import expiry_policy
from predict_engine.research_targets_v4.range_diagnostics import ranking_diagnostic


def test_expiry_does_not_extend_on_a_new_same_side_forecast():
    start = datetime(2026, 1, 1, tzinfo=UTC)
    config = PolicyConfig('test', 1., 1., .1)
    flat = AccountState(1000., 0., 100., 1000.)
    long = AccountState(1000., 8., 100., 1000.)
    choose = expiry_policy()

    def forecast(offset):
        now = start + timedelta(minutes=offset)
        return Forecast(now, now, .05, .01, 60)

    assert choose(forecast(0), flat, config).action == 'OPEN_LONG'
    assert choose(forecast(55), long, config).target_exposure > 0
    assert choose(forecast(60), long, config).reason == 'original_horizon_expiry'
    assert choose(forecast(65), flat, config).action == 'OPEN_LONG'


def test_rolling_and_expanding_respect_horizon_and_calibration_boundary():
    end = datetime(2026, 5, 1, tzinfo=UTC)
    start = end - timedelta(days=100)
    times = np.arange(minute(start), minute(end), 5)
    fold = {'train_start': start.isoformat(), 'train_end': end.isoformat(), 'prior_embargo_windows': []}
    labels = np.ones(len(times))
    fit, tail = training_rows(times, labels, fold, 1440)
    rolled_fit, rolled_tail = training_rows(times, labels, fold, 1440, rolling=True)
    assert len(rolled_fit) < len(fit)
    np.testing.assert_array_equal(rolled_tail, tail)
    assert times[rolled_fit[0]] == minute(end) - 60 * 1440
    assert times[fit[-1]] + 1441 < minute(end) - 14 * 1440
    assert times[tail[-1]] + 1441 < minute(end)


def test_ranking_matches_counts_even_when_one_model_is_flat():
    size = 500
    reg = np.full(size, 'range_low_vol')
    data = {'fold': np.repeat([2, 3], size // 2), 'mature': np.ones(size, dtype=bool),
            'payoff': np.tile([.001, -.003], (size, 1))}
    for i, name in enumerate(MODELS):
        data[name] = np.column_stack([np.arange(size, dtype=float) * i, np.full(size, -1.)])
    result = ranking_diagnostic(data, reg)
    assert all([a['count'] for a in values] == [4, 24, 50] for values in result.values())
    assert all(np.isclose(a['matched_lift'], 0.) for values in result.values() for a in values)
