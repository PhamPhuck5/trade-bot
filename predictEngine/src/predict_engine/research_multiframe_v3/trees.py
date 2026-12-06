"""Native tree heads. Fit the mean and log-risk in train-standardized units."""
from pathlib import Path
import numpy as np

from .calibration import calibrate, apply
from .common import read, write


def train_head(family, cfg, x, target, fit, tail, rounds):
    mu,sd = float(target[fit].mean()),max(float(target[fit].std()),1e-7)
    val = None if tail is None else ((x[tail],(target[tail]-mu)/sd))
    if family=="lightgbm":
        import lightgbm as lgb
        args = cfg[family]
        tr = lgb.Dataset(x[fit],label=(target[fit]-mu)/sd,params={"max_bin":args["max_bin"]})
        sets = [lgb.Dataset(val[0],label=val[1],reference=tr)] if val is not None else []
        model = lgb.train({**args,"objective":"regression","metric":"l2"},tr,num_boost_round=rounds,valid_sets=sets,callbacks=[lgb.early_stopping(cfg["rounds"]["patience"],verbose=False)] if sets else [])
        best = model.best_iteration or model.current_iteration()
    else:
        import xgboost as xgb
        args = cfg[family]
        tr=xgb.QuantileDMatrix(x[fit],(target[fit]-mu)/sd,max_bin=args["max_bin"],nthread=cfg["threads"])
        sets = [(xgb.QuantileDMatrix(val[0],val[1],max_bin=args["max_bin"],ref=tr,nthread=cfg["threads"]),"tail")] if val is not None else []
        model=xgb.train({**args,"objective":"reg:squarederror","eval_metric":"rmse"},tr,num_boost_round=rounds,evals=sets,early_stopping_rounds=cfg["rounds"]["patience"] if sets else None,verbose_eval=False)
        best = model.best_iteration+1 if sets else rounds
        if sets:
            model=model[:best]
        # Native tree structure is independent of the training device.
        model.set_param({"device":"cpu","nthread":1})
    return model, {"mean":mu,"sd":sd,"rounds":int(best)}


def predict(model, x, transform, family):
    if family=="lightgbm":
        z = model.predict(x,num_threads=1)
    else:
        z = model.inplace_predict(x)
    return z*transform["sd"]+transform["mean"]


def fit(family, cfg, data, split, valid, folder, j):
    x,y,r = data["x"],data["y"][:,j],data["r"][:,j]
    outer,inner,tail = [idx[np.isfinite(y[idx]) & np.isfinite(r[idx])] for idx in split]
    raw_tail,raw_valid,heads = [],[],[]
    for name, target, rounds in [("mean",y,cfg["rounds"][family]),("logrisk",np.log(np.maximum(r,1e-7)),cfg["rounds"]["risk"])]:
        model, tr = train_head(family,cfg,x,target,inner,tail,rounds)
        raw_tail.append(predict(model,x[tail],tr,family))
        del model
        model, tr = train_head(family,cfg,x,target,outer,None,tr["rounds"])
        raw_valid.append(predict(model,x[valid],tr,family))
        filename=name+(".txt" if family=="lightgbm" else ".ubj")
        model.save_model(str(folder/filename))
        heads.append({"file":filename,**tr})
        del model
    cal = calibrate(np.column_stack(raw_tail),y[tail],r[tail])
    meta={"family":family,"horizon":cfg["horizons"][j],"heads":heads,"calibration":cal,"rows":[len(outer),len(inner),len(tail)]}
    write(folder/"model.json",meta)
    return apply(np.column_stack(raw_valid),cal), meta


def load(folder):
    meta=read(folder/"model.json")
    family=meta["family"]
    heads=[]
    for tr in meta["heads"]:
        if family=="lightgbm":
            import lightgbm as lgb
            model=lgb.Booster(model_file=str(folder/tr["file"]))
        else:
            import xgboost as xgb
            model=xgb.Booster(model_file=str(folder/tr["file"]))
            model.set_param({"device":"cpu","nthread":1})
        heads.append((model,tr))
    def inference(payload):
        return apply(np.column_stack([predict(model,payload["static"],tr,family) for model,tr in heads]),meta["calibration"])
    return inference
