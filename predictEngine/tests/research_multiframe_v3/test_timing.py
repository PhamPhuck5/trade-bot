import numpy as np
import pandas as pd

from predict_engine.research_multiframe_v3.features import closed_sequence, static_pack
from predict_engine.research_multiframe_v3.targets import labels, split_rows


def test_future_mutation_and_completed_sequences():
    n = 1500
    time = pd.date_range("2026-01-01 00:01", periods=n, freq="min", tz="UTC")
    close = np.linspace(100, 140, n)
    data = pd.DataFrame({k: close.copy() for k in ["open","high","low","close","base_volume","quote_volume","trade_count","taker_buy_quote_volume","aggregate_event_count","underlying_trade_count","max_notional","trade_quote","trade_buy","trade_sell"]}, index=time)
    points = time[4::5]
    before = static_pack(data, points)
    later = data.copy()
    later.iloc[900:] *= 2
    pd.testing.assert_frame_equal(before.loc[:time[899]], static_pack(later, points).loc[:time[899]])
    seq = closed_sequence(data, 15)
    assert seq.index[0] == time[14]
    pd.testing.assert_frame_equal(seq.loc[:time[899]], closed_sequence(later,15).loc[:time[899]])


def test_target_entry_exit_purge_and_missing():
    times = np.arange(20000, 70000)
    p = 100 + np.sin(times / 13)
    t = times[::5]
    y, r = labels(t, times, p, (60, 240, 1440))
    assert np.isclose(y[0,0], p[61]/p[1]-1)
    assert np.isclose(r[0,0], np.sqrt(np.sum(np.diff(np.log(p[1:62]))**2)))
    p[23] = np.nan
    assert np.isnan(labels(t,times,p,(60,))[0][0,0])
    outer, inner, tail = split_rows(t, 20000, 68000, [(31000,31500)])
    assert (t[outer]+1441 < 68000).all()
    assert (t[inner]+1441 < 68000-14*1440).all()
    assert (t[tail] >= 68000-14*1440).all()
    assert not np.any((t[outer]>=31000) & (t[outer]<31500))
