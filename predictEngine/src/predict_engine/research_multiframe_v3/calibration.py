import numpy as np


def calibrate(raw, y, risk):
    """Tail-only linear shrinkage and robust multiplicative log-risk correction."""
    mask = np.isfinite(y) & np.isfinite(risk)
    y, risk = y[mask],risk[mask]
    mean, log_r = raw[mask].T
    center = mean.mean()
    slope = np.clip(np.mean((mean-center)*(y-y.mean())) / max(np.var(mean),1e-14),0,1)
    return {"slope":float(slope),"offset":float(y.mean()-slope*center),"log_risk_offset":float(np.median(np.log(np.maximum(risk,1e-7))-log_r))}


def apply(raw,cal):
    return np.column_stack((raw[:,0]*cal["slope"]+cal["offset"], np.exp(np.clip(raw[:,1]+cal["log_risk_offset"],-16,1))))
