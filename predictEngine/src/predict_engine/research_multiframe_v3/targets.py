import numpy as np


def labels(t, clock, prices, horizons):
    """Clock denotes completion. Require all h+1 observed prices for a target."""
    if np.any(np.diff(clock)!=1):
        raise ValueError("execution clock must be dense")
    entry = t + 1 - clock[0]
    delta = np.diff(np.log(prices),prepend=np.nan)
    ss = np.r_[0.0,np.cumsum(np.nan_to_num(delta)**2)]
    missing = np.r_[0,np.cumsum(~np.isfinite(prices))]
    y, risk = (np.full((len(t),len(horizons)),np.nan) for _ in range(2))
    for j,h in enumerate(horizons):
        exit_ = entry+h
        possible = np.flatnonzero((entry>=0) & (exit_<len(prices)))
        i = possible[missing[exit_[possible]+1]==missing[entry[possible]]]
        y[i,j] = prices[exit_[i]]/prices[entry[i]]-1
        risk[i,j] = np.sqrt(np.maximum(0,ss[exit_[i]+1]-ss[entry[i]+1]))
    return y,risk


def split_rows(t, start, end, embargo):
    keep = (t>=start) & (t+1441<end)
    for a,b in embargo:
        keep &= (t<a) | (t>=b)
    boundary = end-14*1440
    return tuple(np.flatnonzero(mask) for mask in (keep,keep & (t+1441<boundary),keep & (t>=boundary)))
