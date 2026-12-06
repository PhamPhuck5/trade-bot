"""Replay exact V2 accounting over precomputed, label-independent OOF decisions."""
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import numpy as np
from predict_engine.models.handoff import load_handoff
from predict_engine.research_actions_v2.contracts import Forecast, MarketBar, PolicyConfig
from predict_engine.research_actions_v2.experiment import (
    Setup, _window, _summary, _periods, _local_months, _daily_curve,
    _historical_funding, reconcile,
)
from .common import CONFIG, HORIZONS, read, write, sha, utc, minute


def diagnostics(t,pred,y,r,end,h):
    use=(t+h+1<end)&np.isfinite(y)&np.isfinite(r)
    actual,mu,risk=y[use],pred[use,0],pred[use,1]
    valid_corr=bool(np.ptp(mu)>1e-12 and np.ptp(actual)>1e-12)
    return {"forecast_rows":len(t),"matured_rows":len(mu),"mae_return":float(np.mean(np.abs(mu-actual))),"zero_forecast_mae":float(np.mean(np.abs(actual))),"mean_predicted_return":float(mu.mean()),"mean_return":float(actual.mean()),"sign_accuracy":float(np.mean(np.sign(mu)==np.sign(actual))),"return_correlation":float(np.corrcoef(mu,actual)[0,1]) if valid_corr else None,"risk_mae":float(np.mean(np.abs(risk-r[use]))),"mean_risk":float(risk.mean())}


def audit_fields(rep, funding, start, end):
    check=reconcile(rep,funding,start,end)
    nonzero=[r for r in check.pop("funding_events") if abs(r["cashflow"])>0]
    fills=rep["fills"]
    chosen={}
    for f in fills:
        key=f["action"]+"/"+f["reason"]
        if key not in chosen:
            chosen[key]=f
    decisions={f["decision_time"] for f in chosen.values()}
    return {"reconciliation":check,"representative_fills":list(chosen.values()),"actions":[r for r in rep["actions"] if r["event_time"] in decisions],"nonzero_settlements":len(nonzero),"representative_funding":nonzero[:4]}


def run(cache,out,mode):
    cfg=read(CONFIG)
    hand=load_handoff(Path(cfg["dataset"]),Path(cfg["phase4"]))
    if sha(Path(cfg["phase4"])/"oos-seal.json")!=cfg["seal_sha256"]:
        raise ValueError("seal changed")
    start,end=hand.folds.folds[0].validation_start,datetime.fromisoformat(cfg["financial_end"])
    months=_local_months(start,end)
    folds=[(f.fold_id,f.validation_start,min(end,f.validation_end)) for f in hand.folds.folds]
    p=np.load(cache/"prices.npz")
    keep=(p["time"]>=minute(start))&(p["time"]<=minute(end))&np.isfinite(p["price"])
    bars=[MarketBar(utc(t),utc(t),float(px)) for t,px in zip(p["time"][keep],p["price"][keep])]
    if bars[-1].end_time!=end:
        raise ValueError("terminal mark unavailable")
    setup=Setup(hand,cfg,{},cache,start,end)
    funding,settlements,checks=_historical_funding(Path(cfg["historian"]),setup)
    unit_dir=cache/"finances"
    unit_dir.mkdir(exist_ok=True)
    freeze=sha(out/"fit-freeze.json")
    ledger_sha={p.name:sha(p) for p in Path(__import__("predict_engine.research_actions_v2",fromlist=[""]).__file__).parent.glob("*.py") if p.name in ("experiment.py","simulation.py","policy.py","contracts.py","account.py")}
    write(out/"execution-lineage.json",{"development_freeze_sha":freeze,"accounting_code":ledger_sha,"financial_code":sha(Path(__file__)),"observed_minutes":len(bars),"missing_minutes":minute(end)-minute(start)+1-len(bars),"first":bars[0].end_time,"last":bars[-1].end_time,"decision_cadence_minutes":5,"funding_artifacts":checks,"funding_settlements":settlements})
    labels=np.load(cache/"labels.npz")
    all_t=np.load(cache/"times.npy")
    inv=read(out/"feature-inventory.json")
    static=np.load(cache/"static.npy",mmap_mode="r")
    btc_now=inv["static"]["features"].index("BTC.return_1m")
    def evaluate(name,base,forecasts,opening,extra):
        path=unit_dir/(name+".json")
        if path.exists():
            return
        row={"id":name,**extra}
        for label,profile in [("baseline",base),("stress",replace(base,slippage=cfg["stress"]))]:
            rep=_window(forecasts,bars,funding,profile,cfg["initial_cash"],start,end,opening_target=opening)
            row[label]=_summary(rep,funding,start,end)
            if label=="baseline":
                row["daily_curve"]=_daily_curve(rep)
                row["months_continuous"]=_periods(rep,months,end)
                row["folds"]=_periods(rep,folds,end)
                row["audit"]=audit_fields(rep,funding,start,end)
            del rep
        row["months_reset"]=[]
        for month,left,right in months:
            rep=_window(forecasts,bars,funding,base,cfg["initial_cash"],left,right,opening_target=opening)
            row["months_reset"].append({"period":month,**_summary(rep,funding,left,right)})
            del rep
        write(path,row)
        print(name,"net",row["baseline"]["net_pnl"],"stress",row["stress"]["net_pnl"],"fills",row["baseline"]["fill_count"],flush=True)
    if mode in ("all","references"):
        for name,opening in [("cash",None),("passive-long",1.0)]:
            profile=PolicyConfig(name,0,1,1,fee_rate=cfg["fee"],slippage=cfg["slippage"])
            evaluate(name,profile,[],opening,{"kind":"reference"})
    if mode=="references":
        return
    for family in ("xgboost","lightgbm","tcn"):
        if mode not in ("all",family):
            continue
        for j,h in enumerate(HORIZONS):
            all_p=[]
            for k,(_,left,right) in enumerate(folds,1):
                unit=f"{family}-fold{k:02d}"+("" if family=="tcn" else f"-h{h}")
                info=read(cache/(unit+".json"))
                file=cache/(unit+".npz")
                if info["freeze"]!=freeze or sha(file)!=info["prediction_sha256"]:
                    raise ValueError("prediction provenance mismatch")
                a=np.load(file)
                t=a["time"]
                pred=a["pred"][:,j,:] if family=="tcn" else a["pred"]
                if np.any(np.diff(t)!=5) or t[0]<minute(left) or t[-1]>=minute(right):
                    raise ValueError("irregular OOF decision clock")
                idx=np.searchsorted(all_t,t)
                d=diagnostics(t,pred,labels["y"][idx,j],labels["r"][idx,j],minute(right),h)
                all_p.append((t,pred,d))
            times=np.concatenate([f[0] for f in all_p])
            pred=np.concatenate([f[1] for f in all_p])
            idx=np.searchsorted(all_t,times)
            valid=np.isfinite(static[idx,btc_now])
            forecasts=[Forecast(utc(t),utc(t),float(mu),float(r),h,bool(ok)) for t,(mu,r),ok in zip(times,pred,valid)]
            for profile in cfg["profiles"]:
                pc=PolicyConfig(**profile,fee_rate=cfg["fee"],slippage=cfg["slippage"])
                evaluate(f"{family}-h{h}-{pc.name}",pc,forecasts,None,{"family":family,"horizon":h,"profile":pc.name,"diagnostics_per_fold":[f[2] for f in all_p],"eligible_forecasts":int(valid.sum())})


if __name__=="__main__":
    import argparse
    ap=argparse.ArgumentParser()
    ap.add_argument("cache",type=Path)
    ap.add_argument("out",type=Path)
    ap.add_argument("--mode",choices=("all","references","lightgbm","xgboost","tcn"),default="all")
    a=ap.parse_args()
    run(a.cache,a.out,a.mode)
