"""Predeclared feature ablations cannot inspect labels or reorder columns."""
import numpy as np


def test_feature_groups_follow_definition_and_preserve_input_order():
    from predict_engine.research_targets_v4.ablation import feature_columns
    names = ['BTC.return_1m', 'ETH.return_1m', 'BTC.aggregate_flow_60m',
             'BTC.ema_distance_1440m', 'SOL.btc_corr_10080m', 'BTC.relative_volume_5m',
             'BTC.range_60m', 'BTC.log_quote_per_min_1m']
    np.testing.assert_array_equal(feature_columns(names, 'full'), np.arange(len(names)))
    np.testing.assert_array_equal(feature_columns(names, 'btc_only'), [0, 2, 3, 5, 6, 7])
    np.testing.assert_array_equal(feature_columns(names, 'no_flow'), [0, 1, 3, 4, 6])
    np.testing.assert_array_equal(feature_columns(names, 'no_long'), [0, 1, 2, 5, 6, 7])


def test_shallow_control_changes_only_depth_and_does_not_mutate_original():
    from predict_engine.research_targets_v4.ablation import model_params
    params = {'max_depth': 6, 'eta': .03, 'min_child_weight': 30, 'lambda': 10}
    shallow = model_params(params, 'shallow')
    assert shallow == {**params, 'max_depth': 3}
    assert params['max_depth'] == 6
    assert model_params(params, 'no_flow') == params


def test_opportunity_metrics_choose_side_before_reading_outcome():
    from predict_engine.research_targets_v4.ablation_evaluate import opportunity_metrics
    predictions = np.array([[.002, -.001], [-.001, .003], [-.002, -.001]])
    actual = np.array([[-.01, .01], [-.02, .005], [.03, .04]])
    r = opportunity_metrics(predictions, actual, np.ones(3, dtype=bool))
    assert r['signal_count'] == 2
    assert r['mean_net_label'] == (-.01 + .005) / 2
    assert r['win_fraction'] == .5
