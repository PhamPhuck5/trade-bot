"""Check a fresh raw-history request against actual frozen offline tensors and forecasts."""
from datetime import datetime,UTC
from pathlib import Path
import subprocess
import sys
from time import perf_counter
import numpy as np
import pandas as pd
from .build_request import request
from .common import HORIZONS,read,write
from .serve import load_model,checked_input


def audit(cache,out,fold):
    folder=out/"models"/f"tcn-fold{fold:02d}"
    saved=np.load(folder/"example.npz",allow_pickle=False)
    timestamp=pd.Timestamp(datetime.fromtimestamp(int(saved["decision_minutes"][1])*60,UTC))
    started=perf_counter()
    payload=request(cache,timestamp,read(folder/"schema.json"))
    seconds=perf_counter()-started
    diffs={}
    for key in ("static","seq1","seq15","seq240"):
        before=saved[key][1:2]
        now=payload[key]
        if not np.array_equal(np.isnan(before),np.isnan(now)):
            raise ValueError(f"serving missingness differs {key}")
        diffs[key]=float(np.nanmax(np.abs(before-now)))
        if not np.allclose(now,before,equal_nan=True,atol=5e-6,rtol=1e-5):
            raise ValueError(f"serving feature differs {key}: {diffs}")
    actual=out/"raw-rebuilt-example.npz"
    np.savez_compressed(actual,**payload)
    report={"fold":fold,"decision":timestamp.to_pydatetime(),"raw_history_minutes":10080,"raw_build_seconds":seconds,"feature_abs_error":diffs,"families":[]}
    for name in [f"{family}-fold{fold:02d}-h{h}" for family in ("xgboost","lightgbm") for h in HORIZONS]+[folder.name]:
        model=out/"models"/name
        result=load_model(model)(checked_input(model,actual))
        expected=np.asarray(read(model/"example-output.json")["expected_offline"])[1:2]
        if not np.allclose(result,expected,atol=2e-6,rtol=2e-5):
            raise ValueError(f"rebuilt inference differs {name}")
        proc=subprocess.run([sys.executable,"-m","predict_engine.research_multiframe_v3.serve",str(model),str(actual),"--benchmark"],capture_output=True,text=True)
        if proc.returncode:
            raise RuntimeError(proc.stderr)
        report["families"].append({"unit":name,"native_artifact_bytes":sum(p.stat().st_size for p in model.iterdir() if p.suffix in (".pt",".txt",".ubj") or p.name in ("preprocessing.npz","model.json","schema.json")),"raw_rebuild_prediction_abs_error":float(np.max(np.abs(result-expected))),**read(model/"cpu-benchmark.json")})
    write(out/"serving-audit.json",report)


if __name__=="__main__":
    audit(Path(sys.argv[1]),Path(sys.argv[2]),int(sys.argv[3]))
