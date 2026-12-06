"""Causal volatility scales and next-observation barrier payoff labels."""
import numpy as np


def trailing_scale(times, clock, prices, horizon=60):
    if np.any(np.diff(clock) != 1):
        raise ValueError('minute clock must be dense')
    delta = np.diff(np.log(prices), prepend=np.nan)
    good = np.isfinite(delta)
    sums = np.r_[0., np.cumsum(np.where(good, delta ** 2, 0.))]
    counts = np.r_[0, np.cumsum(good)]
    ix = times - clock[0]
    out = np.full(len(times), np.nan)
    possible = np.flatnonzero((ix >= horizon) & (ix < len(prices)))
    end = ix[possible] + 1
    start = end - horizon
    valid = counts[end] - counts[start] == horizon
    out[possible[valid]] = np.maximum(
        np.sqrt(np.maximum(0., sums[end[valid]] - sums[start[valid]])), .0001
    )
    return out


def barrier_targets(times, clock, prices, sigma, *, horizon=60, tp=1.5, sl=1.,
                    fee=.0005, slip=.0001, funding=()):
    """LONG/SHORT unit-notional payoff; a crossed mark fills one minute later.

    Entry is t+1. A timeout decision is at t+h and fills at t+h+1.
    Funding applies to post-fill quantity, so [entry, exit) settlements count.
    The whole conservative maximum path must exist even for an early hit.
    """
    if np.any(np.diff(clock) != 1):
        raise ValueError('minute clock must be dense')
    n = len(times)
    entry = times + 1 - clock[0]
    result = {k: np.full((n, 2), np.nan) for k in ('payoff', 'mae', 'mfe')}
    result.update(end=np.full((n, 2), -1, dtype=np.int64),
                  reason=np.zeros((n, 2), dtype=np.int8))
    missing = np.r_[0, np.cumsum(~np.isfinite(prices))]
    possible = np.flatnonzero((entry >= 0) & (entry + horizon < len(prices))
                              & np.isfinite(sigma) & (sigma > 0))
    ix = possible[missing[entry[possible] + horizon + 1] == missing[entry[possible]]]
    e = entry[ix]
    for col, side in enumerate((1., -1.)):
        p_entry = prices[e] * (1 + side * slip)
        end_offset = np.full(len(ix), horizon, dtype=np.int64)
        reason = np.zeros(len(ix), dtype=np.int8)
        for j in range(1, horizon):
            move = side * (prices[e + j] / p_entry - 1)
            active = reason == 0
            take = active & (move >= tp * sigma[ix])
            stop = active & (move <= -sl * sigma[ix])
            hit = take | stop
            end_offset[hit] = j + 1
            reason[take], reason[stop] = 1, -1
        exit_ix = e + end_offset
        p_exit = prices[exit_ix] * (1 - side * slip)
        payoff = side * (p_exit / p_entry - 1) - fee * (1 + p_exit / p_entry)
        for minute, rate, mark in funding:
            held = (clock[e] <= minute) & (minute < clock[exit_ix])
            payoff[held] -= side * mark * rate / p_entry[held]
        mae, mfe = np.zeros(len(ix)), np.zeros(len(ix))
        for j in range(horizon + 1):
            move = side * (prices[e + j] / p_entry - 1)
            inside = j <= end_offset
            mae[inside] = np.minimum(mae[inside], move[inside])
            mfe[inside] = np.maximum(mfe[inside], move[inside])
        result['payoff'][ix, col] = payoff
        result['mae'][ix, col], result['mfe'][ix, col] = mae, mfe
        result['end'][ix, col], result['reason'][ix, col] = clock[exit_ix], reason
    return result
