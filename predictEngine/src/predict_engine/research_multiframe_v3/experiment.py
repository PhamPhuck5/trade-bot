"""Freeze native producer lineage, fit one unit at a time, checkpoint OOF scores."""
import argparse
from datetime import datetime
import importlib.metadata
from pathlib import Path
import time
import numpy as np
from .common import CONFIG, HORIZONS, read, write, sha, minute
from .features import BRANCHES
from .sequences import extract
from .targets import split_rows
from .serve import load_model,checked_input


def data_arrays(cache,out):
    inv=read(out/"feature-inventory.json")
    label=np.load(cache/"labels.npz")
    return {"x":np.load(cache/"static.npy",mmap_mode="r"),"t":np.load(cache/"times.npy"),"y":label["y"],"r":label["r"],"seq":{n:(np.load(cache/f"seq-{n}.npy",mmap_mode="r"),inv["branches"][str(n)]["first_end_minute"]) for n,_ in BRANCHES}}


def freeze(cache,out):
    src=Path(__file__).parent
    producer=("common","source","features","targets","calibration","sequences","trees","tcn","experiment","serve")
    code={name:sha(src/(name+".py")) for name in producer}
    data={p.name:sha(p) for p in sorted(cache.iterdir()) if p.suffix in (".npz",".npy",".parquet") or p.name=="lineage.json"}
    result={"producer_sha256":code,"config_sha256":sha(CONFIG),"config":read(CONFIG),"feature_inventory_sha256":sha(out/"feature-inventory.json"),"inputs_sha256":data,"versions":{k:importlib.metadata.version(k) for k in ("torch","xgboost","lightgbm","numpy","pandas","pyarrow","scipy")}}
    path=out/"fit-freeze.json"
    if path.exists() and read(path)!=result:
        raise ValueError("frozen producer or train artifacts differ")
    if not path.exists():
        write(path,result)
        write(out/"source-lineage.json",read(cache/"lineage.json"))
    return sha(path)


def fit_all(cache,out,families):
    cfg=read(CONFIG)
    freeze_id=freeze(cache,out)
    data=data_arrays(cache,out)
    t=data["t"]
    fold_data=read(Path(cfg["phase4"])/"fold-manifest.json")["folds"]
    inv=read(out/"feature-inventory.json")
    for k,fold in enumerate(fold_data,1):
        tm=lambda d:minute(datetime.fromisoformat(d))
        split=split_rows(t,tm(fold["train_start"]),tm(fold["train_end"]),[(tm(a),tm(b)) for a,b in fold["prior_embargo_windows"]])
        valid=np.flatnonzero((t>=tm(fold["validation_start"])) & (t<tm(fold["validation_end"])))
        for family in families:
            from . import trees
            for j in (range(3) if family!="tcn" else [None]):
                name=f"{family}-fold{k:02d}"+("" if j is None else f"-h{HORIZONS[j]}")
                folder=out/"models"/name
                folder.mkdir(parents=True,exist_ok=True)
                checkpoint=cache/(name+".json")
                if checkpoint.exists():
                    record=read(checkpoint)
                    if record["freeze"]!=freeze_id or sha(cache/(name+".npz"))!=record["prediction_sha256"]:
                        raise ValueError("checkpoint mismatch")
                    continue
                started=time.perf_counter()
                print("fit",name,"split",*[len(idx) for idx in split],flush=True)
                if family=="tcn":
                    from . import tcn
                    pred,meta=tcn.fit(cfg,data,split,valid,folder)
                else:
                    pred,meta=trees.fit(family,cfg,data,split,valid,folder,j)
                if not np.isfinite(pred).all():
                    raise ValueError("nonfinite OOF forecasts")
                schema={"static":{"names":inv["static"]["features"]}}
                if family=="tcn":
                    for n,depth in BRANCHES:
                        schema[f"seq{n}"]={"names":inv["branches"][str(n)]["features"],"shape":[depth]}
                write(folder/"schema.json",schema)
                ids=np.linspace(0,len(valid)-1,3,dtype=int)
                payload=extract(data,valid[ids])
                example=folder/"example.npz"
                np.savez_compressed(example,**{key:payload[key] for key in schema},**{key+"_names":schema[key]["names"] for key in schema},decision_minutes=t[valid[ids]])
                ready=checked_input(folder,example)
                assert all(np.array_equal(v,payload[key],equal_nan=True) for key,v in ready.items())
                fn=load_model(folder)
                online=fn(ready)
                err=float(np.max(np.abs(online-pred[ids])))
                # GPU convolution, CPU convolution and native tree floats may round differently.
                if not np.allclose(online,pred[ids],atol=2e-6,rtol=2e-5):
                    raise ValueError(f"CPU reload diverged: {name} {err}")
                write(folder/"example-output.json",{"decision_minutes":t[valid[ids]].tolist(),"horizons_minutes":list(HORIZONS) if j is None else [HORIZONS[j]],"output_columns":["calibrated_arithmetic_return","calibrated_realized_risk"],"prediction":online.tolist(),"expected_offline":pred[ids].tolist(),"feature_parity_verified":True})
                np.savez_compressed(cache/(name+".npz"),time=t[valid],pred=pred)
                record={"unit":name,"fold":k,"fold_id":fold["fold_id"],"train_cutoff":fold["train_end"],"validation":[fold["validation_start"],fold["validation_end"]],"last_training_decision_minute":int(t[split[0][-1]]),"family":family,"horizons":list(HORIZONS) if j is None else [HORIZONS[j]],"metadata":meta,"freeze":freeze_id,"cpu_reload_max_error":err,"validation_rows":len(valid),"seconds":time.perf_counter()-started,"prediction_sha256":sha(cache/(name+".npz")),"artifact_bytes":sum(p.stat().st_size for p in folder.iterdir() if p.name not in ("example.npz","example-output.json"))}
                write(checkpoint,record)
                print("saved",name,"seconds",round(record["seconds"],1),"rows",len(valid),"reload",err,flush=True)


if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("cache",type=Path)
    ap.add_argument("out",type=Path)
    ap.add_argument("--families",nargs="+",choices=["xgboost","lightgbm","tcn"],default=["xgboost","lightgbm","tcn"])
    a=ap.parse_args()
    fit_all(a.cache,a.out,a.families)
