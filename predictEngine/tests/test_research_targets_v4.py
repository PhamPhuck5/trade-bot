"""Economic targets: causal scale, executable exits and exact unit cashflows."""
import numpy as np
import pytest


def test_trailing_scale_cannot_read_future_and_requires_complete_window():
    from predict_engine.research_targets_v4.targets import trailing_scale

    clock = np.arange(20)
    prices = np.exp(np.arange(20) * 0.01)
    scale = trailing_scale(np.array([6, 10]), clock, prices, 5)
    changed = prices.copy()
    changed[11:] *= 3
    np.testing.assert_allclose(
        scale, trailing_scale(np.array([6, 10]), clock, changed, 5)
    )
    np.testing.assert_allclose(scale, np.sqrt(5) * 0.01)
    prices[8] = np.nan
    assert np.isnan(trailing_scale(np.array([10]), clock, prices, 5)[0])


def test_barrier_trigger_fills_next_minute_and_payoff_includes_costs():
    from predict_engine.research_targets_v4.targets import barrier_targets

    # t=0, entry=1, TP observed=2; actual exit at 3 (not the barrier price).
    clock = np.arange(8)
    prices = np.array([100., 100., 103., 101., 102., 102., 102., 102.])
    result = barrier_targets(np.array([0]), clock, prices, np.array([0.01]),
                             horizon=5, tp=1.5, sl=1., fee=.0005, slip=.0001)
    assert result['end'][0, 0] == 3
    assert result['reason'][0, 0] == 1  # TP.
    entry, exit_ = 100 * 1.0001, 101 * .9999
    expected = exit_ / entry - 1 - .0005 * (1 + exit_ / entry)
    assert result['payoff'][0, 0] == pytest.approx(expected)
    assert result['end'][0, 1] == 3
    assert result['reason'][0, 1] == -1  # Short SL.


def test_barrier_funding_uses_post_fill_position_and_excludes_exit():
    from predict_engine.research_targets_v4.targets import barrier_targets

    clock = np.arange(8)
    prices = np.full(8, 100.)
    funding = [(1, .001, 100.), (4, .002, 100.), (6, .004, 100.)]
    result = barrier_targets(np.array([0]), clock, prices, np.array([.01]),
                             horizon=5, tp=1.5, sl=1., fee=0., slip=0., funding=funding)
    assert result['end'][0, 0] == 6
    assert result['payoff'][0, 0] == pytest.approx(-.003)
    assert result['payoff'][0, 1] == pytest.approx(.003)
    assert result['reason'][0, 0] == 0


def test_barrier_requires_entire_path_and_does_not_use_future_sigma():
    from predict_engine.research_targets_v4.targets import barrier_targets

    clock = np.arange(12)
    prices = np.full(12, 100.)
    prices[3] = np.nan
    result = barrier_targets(np.array([0, 6, 9]), clock, prices, np.array([.01] * 3),
                             horizon=4)
    assert np.isnan(result['payoff'][0]).all()
    assert np.isfinite(result['payoff'][1]).all()
    assert np.isnan(result['payoff'][2]).all()


def test_continuous_entry_sizing_depends_on_edge_and_risk():
    from predict_engine.research_targets_v4.barrier import entry_exposure
    from predict_engine.research_actions_v2.contracts import PolicyConfig

    pc = PolicyConfig('balanced', 20, .02, .10)
    assert entry_exposure(-.001, .01, 0., pc) == 0
    small = entry_exposure(.0005, .01, 0., pc)
    large = entry_exposure(.001, .01, 0., pc)
    assert 0 < small < large <= 1
    assert entry_exposure(.001, .02, 0., pc) < large
    assert entry_exposure(.001, .01, .10, pc) == 0


def test_logged_training_selects_tail_loss_and_preserves_return_units():
    from predict_engine.research_targets_v4.training import train_logged, predict

    rng = np.random.default_rng(42)
    x = rng.normal(size=(160, 4)).astype('float32')
    y = .002 + .001 * x[:, 0]
    model, transform, curves = train_logged(
        x, y, np.arange(100), np.arange(100, 160),
        {'device': 'cpu', 'tree_method': 'hist', 'max_depth': 2,
         'eta': .1, 'nthread': 1, 'seed': 42, 'max_bin': 32}, 20, 4)
    assert set(curves) == {'train', 'tail'}
    losses = curves['tail']['rmse']
    assert transform['rounds'] == int(np.argmin(losses)) + 1
    assert len(losses) <= 20
    mu = predict(model, x, transform)
    assert np.mean((mu - y) ** 2) < np.mean(y ** 2)


@pytest.mark.parametrize('side', [1, -1])
def test_full_path_barrier_replay_matches_one_trade_label(side):
    from predict_engine.research_targets_v4.targets import barrier_targets
    from predict_engine.research_targets_v4.barrier import replay
    from predict_engine.research_actions_v2.contracts import PolicyConfig

    clock = np.arange(8)
    prices = np.array([100., 100., 103., 101., 102., 102., 102., 102.])
    funding = [(1, .001, 100.), (3, .002, 101.)]
    pc = PolicyConfig('test', 20, .02, .5)
    pred = {'time': np.array([0]), 'long': np.array([.0005 if side > 0 else -.001]),
            'short': np.array([.0005 if side < 0 else -.001]),
            'risk': np.array([.01]), 'sigma': np.array([.01])}
    rep = replay(clock, prices, pred, funding, pc, 0, 7, horizon=5)
    labels = barrier_targets(np.array([0]), clock, prices, np.array([.01]),
                             horizon=5, funding=funding)
    trade = rep['trades'][0]
    entry = rep['fills'][0]
    assert trade['exit_minute'] == labels['end'][0, 0 if side > 0 else 1]
    assert trade['net_pnl'] / entry['turnover_notional'] == pytest.approx(
        labels['payoff'][0, 0 if side > 0 else 1], abs=1e-12)
    assert rep['summary']['reconciliation_error'] == pytest.approx(0, abs=1e-9)


def test_barrier_new_forecasts_do_not_extend_position_lifetime():
    from predict_engine.research_targets_v4.barrier import replay
    from predict_engine.research_actions_v2.contracts import PolicyConfig

    clock = np.arange(16)
    pred = {'time': np.arange(0, 11, 2), 'long': np.full(6, .0005),
            'short': np.full(6, -.001), 'risk': np.full(6, .01),
            'sigma': np.full(6, .01)}
    rep = replay(clock, np.full(16, 100.), pred, [],
                 PolicyConfig('test', 20, .02, .5), 0, 15, horizon=5)
    assert rep['trades'][0]['exit_minute'] == 6
    assert rep['trades'][0]['exit_reason'] == 'timeout'


def test_fractional_funding_clock_is_preserved_for_risk_close():
    from predict_engine.research_targets_v4.barrier import replay
    from predict_engine.research_actions_v2.contracts import PolicyConfig

    pred = {'time': np.array([0]), 'long': np.array([.0005]),
            'short': np.array([-.001]), 'risk': np.array([.01]), 'sigma': np.array([.01])}
    rep = replay(np.arange(8), np.full(8, 100.), pred, [(2.5, .3, 100.)],
                 PolicyConfig('test', 20, .02, .02), 0, 7, horizon=5)
    assert rep['trades'][0]['exit_reason'] == 'drawdown_stop'
    assert rep['fills'][1]['decision_minute'] == 2.5
    assert rep['trades'][0]['exit_minute'] == 3


def test_barrier_hit_on_last_observation_retains_hit_reason():
    from predict_engine.research_targets_v4.barrier import replay
    pred = {'time': np.array([0]), 'long': np.array([.0005]),
            'short': np.array([-.001]), 'risk': np.array([.01]), 'sigma': np.array([.01])}
    from predict_engine.research_actions_v2.contracts import PolicyConfig
    rep = replay(np.arange(8), np.array([100., 100., 100., 100., 100., 103., 102., 102.]),
                 pred, [], PolicyConfig('test', 20, .02, .5), 0, 7, horizon=5)
    assert rep['trades'][0]['exit_reason'] == 'take_profit'
    assert rep['trades'][0]['exit_minute'] == 6
