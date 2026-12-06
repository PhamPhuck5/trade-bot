"""Static trailing-minute windows, and strictly completed UTC sequence bars."""
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.signal import lfilter

from .common import CONFIG, HORIZONS, SYMBOLS, read, write
from .targets import labels

WINDOWS = (1,5,15,60,240,1440,10080)
BRANCHES = ((1,96),(15,96),(240,42))


def ratio(a,b):
    return a/b.replace(0,np.nan)


def trailing_ema(s,n):
    decay = np.exp(-3/n)
    smooth = lfilter([1-decay],[1,-decay],s.fillna(0).to_numpy())
    smooth[n:] -= decay**n * smooth[:-n].copy()
    return pd.Series(smooth/(1-decay**n),index=s.index).where(s.rolling(n).count()==n)


def static_pack(df, points):
    out = {}
    c, o, hi, lo = (df[k] for k in ["close","open","high","low"])
    q, v, count, buy = (df[k] for k in ["quote_volume","base_volume","trade_count","taker_buy_quote_volume"])
    # Within-bar first increment (open->close), then close-to-close increments.
    delta = np.log(c).diff()
    for n in WINDOWS:
        def put(name, value):
            out[f"{name}_{n}m"] = value.reindex(points).to_numpy(dtype=np.float32)
        first, high, low = o.shift(n-1),hi.rolling(n).max(),lo.rolling(n).min()
        body = np.log(c/first)
        quote, volume = q.rolling(n).sum(),v.rolling(n).sum()
        put("return", np.expm1(body))
        rv = np.log(c.shift(n-1)/first)**2
        if n>1:
            rv = rv + delta.pow(2).rolling(n-1).sum()
        put("realized_vol",np.sqrt(rv))
        put("range",np.log(high/low))
        put("upper_wick",np.log(high/np.maximum(c,first)))
        put("lower_wick",np.log(np.minimum(c,first)/low))
        put("location",ratio(c-low,high-low))
        put("vwap_distance",ratio(c,ratio(quote,volume))-1)
        put("taker_imbalance",2*ratio(buy.rolling(n).sum(),quote)-1)
        put("log_quote_per_min",np.log1p(quote/n))
        put("log_trades_per_min",np.log1p(count.rolling(n).mean()))
        tq = df.trade_quote.rolling(n).sum()
        events = df.aggregate_event_count.rolling(n).sum()
        put("log_mean_event_notional",np.log1p(ratio(tq,events)))
        put("largest_event_share",ratio(df.max_notional.rolling(n).max(),tq))
        put("trades_per_aggregate",ratio(df.underlying_trade_count.rolling(n).sum(),events))
        tb,ts = df.trade_buy.rolling(n).sum(),df.trade_sell.rolling(n).sum()
        put("aggregate_flow",ratio(tb-ts,tb+ts))
        if n>1:
            fast=max(1,n//4)
            put("relative_volume",ratio(q.rolling(fast).mean(),q.rolling(n).mean())-1)
            put("relative_intensity",ratio(count.rolling(fast).mean(),count.rolling(n).mean())-1)
            put("ema_distance",ratio(c,trailing_ema(c,n))-1)
            short_var = np.log(c/o).pow(2).rolling(fast).mean()
            put("vol_compression",ratio(short_var,np.log(c/o).pow(2).rolling(n).mean()))
            put("breakout",ratio(c,hi.shift(1).rolling(n-1).max())-1)
    return pd.DataFrame(out,index=points).replace([np.inf,-np.inf],np.nan)


def closed_sequence(df,n):
    groups = df.resample(f"{n}min",label="right",closed="right",origin="epoch")
    agg = groups.agg({"open":"first","high":"max","low":"min","close":"last","quote_volume":"sum","base_volume":"sum","trade_count":"sum","taker_buy_quote_volume":"sum","aggregate_event_count":"sum","trade_quote":"sum","max_notional":"max"})
    agg = agg.where(groups.count()[agg.columns] == n)
    o,h,l,c,q,v,k,b,e,tq,m = (agg[k] for k in agg)
    out = pd.DataFrame({"body":np.log(c/o),"range":np.log(h/l),"location":ratio(c-l,h-l),"vwap_distance":ratio(c,ratio(q,v))-1,"log_quote":np.log1p(q/n),"log_intensity":np.log1p(k/n),"taker_flow":2*ratio(b,q)-1,"event_share":ratio(m,tq),"log_event_size":np.log1p(ratio(tq,e))},index=agg.index)
    return out.loc[(out.index>=df.index[0]) & (out.index<=df.index[-1])].replace([np.inf,-np.inf],np.nan)


def build(cache, out):
    datafile = lambda sym: cache / f"minutes-{sym}.parquet"
    base = pd.read_parquet(datafile("BTC"))
    start,end = base.index.min(),pd.Timestamp(read(CONFIG)["financial_end"])
    clock = pd.date_range(start,end,freq="min")
    points = clock[(clock.minute%5==0) & (clock<end)]
    static,seqs,returns = [], {n:[] for n,_ in BRANCHES}, {}
    for sym in SYMBOLS:
        d = (base if sym=="BTC" else pd.read_parquet(datafile(sym))).reindex(clock)
        returns[sym]=np.log(d.close/d.open)
        block = static_pack(d,points)
        if sym != "BTC":
            for n in (15,60,240,1440,10080):
                block[f"btc_relative_return_{n}m"] = block[f"return_{n}m"]-static[0][f"BTC.return_{n}m"]
                block[f"btc_corr_{n}m"] = returns[sym].rolling(n).corr(returns["BTC"]).reindex(points).astype("float32")
        static.append(block.add_prefix(sym+"."))
        for n,_ in BRANCHES:
            seqs[n].append(closed_sequence(d,n).add_prefix(sym+"."))
    frame = pd.concat(static,axis=1)
    x = frame.to_numpy(dtype="float32")
    t = points.as_unit("s").asi8//60
    np.save(cache/"static.npy",x)
    np.save(cache/"times.npy",t)
    def describe(df):
        return {"features":list(df.columns),"observed_fraction":{k:float(v) for k,v in df.notna().mean().items()}}
    inventory={"static":describe(frame),"branches":{},"scales_minutes":WINDOWS,"representation":"NaN in static trees; TCN has an additional explicit observed-mask channel for each static/sequence feature. Missing closed candles/trades are not filled with observations.","source_fields":["open","high","low","close","base_volume","quote_volume","trade_count","taker_buy_quote_volume","trades.aggregate_event_count","trades.underlying_trade_count","trades.max_notional","trades.quote_volume","trades.taker_buy_base_volume","trades.taker_sell_base_volume"],"market_assumption":"completed-minute availability; archive receipt and imports in lineage; verified complete trade-family cutoff <= end. Ex-post funding is settlement-only.","history_limit_minutes":10080,"decision_rows":len(t)}
    for n,depth in BRANCHES:
        seq = pd.concat(seqs[n],axis=1)
        inventory["branches"][str(n)]={**describe(seq),"length":depth,"first_end_minute":int(seq.index[0].timestamp()//60),"rows":len(seq)}
        np.save(cache/f"seq-{n}.npy",seq.to_numpy(dtype="float32"))
    p=np.load(cache/"prices.npz")
    y,r=labels(t,p["time"],p["price"],HORIZONS)
    ref=read(cache/"lineage.json")["reference_h60"]
    checks=[]
    for tm,fy,fr in ref:
        i=np.searchsorted(t,tm)
        if i<len(t) and t[i]==tm and np.isfinite(y[i,0]):
            checks.append((abs(y[i,0]-fy),abs(r[i,0]-fr)))
    if not checks or np.max(checks)>1e-7:
        raise ValueError(f"60m label parity {checks[:4]}")
    inventory["h60_original_label_parity"]={"rows":len(checks),"max_abs_return_risk_error":np.max(checks,axis=0).tolist()}
    np.savez(cache/"labels.npz",y=y,r=r)
    write(out/"feature-inventory.json",inventory)
    print("features",x.shape,"label parity",inventory["h60_original_label_parity"],flush=True)


if __name__=="__main__":
    import sys
    build(*map(Path,sys.argv[1:]))
