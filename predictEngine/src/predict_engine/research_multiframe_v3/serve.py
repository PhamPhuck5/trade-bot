"""CPU-only serving of precomputed closed-market feature packs, without labels."""
import argparse
from pathlib import Path
import time
import numpy as np
from .common import read


def load_model(folder):
    if read(folder/"model.json")["family"]=="tcn":
        from .tcn import load
    else:
        from .trees import load
    return load(folder)


def checked_input(folder, example):
    schema=read(folder/"schema.json")
    with np.load(example,allow_pickle=False) as data:
        payload={}
        for key,item in schema.items():
            if data[f"{key}_names"].tolist()!=item["names"]:
                raise ValueError(f"feature order differs for {key}")
            arr=np.asarray(data[key],dtype=np.float32)
            expected=tuple(item.get("shape",[]))+(len(item["names"]),)
            if arr.shape[1:]!=expected:
                raise ValueError(f"input shape differs for {key}")
            payload[key]=arr
    return payload


def main():
    import psutil
    parser=argparse.ArgumentParser()
    parser.add_argument("model",type=Path)
    parser.add_argument("example",type=Path)
    parser.add_argument("--benchmark", action="store_true")
    args=parser.parse_args()
    process=psutil.Process()
    start_mem=process.memory_info().rss
    pred=load_model(args.model)
    payload=checked_input(args.model,args.example)
    result=pred(payload)
    print(result.tolist(),flush=True)
    if args.benchmark:
        from .common import write
        sample={k:v[:1] for k,v in payload.items()}
        pred(sample)
        times=[]
        for _ in range(50):
            start=time.perf_counter_ns()
            pred(sample)
            times.append((time.perf_counter_ns()-start)/1e6)
        mem=process.memory_info()
        write(args.model/"cpu-benchmark.json",{"single_request_p50_ms":float(np.median(times)),"single_request_p95_ms":float(np.quantile(times,.95)),"repetitions":len(times),"cpu_threads":1,"process_rss_bytes":mem.rss,"rss_increase_over_imported_python_bytes":mem.rss-start_mem,"peak_process_bytes":getattr(mem,"peak_wset",mem.rss),"input":"one ready feature tensor; excludes raw-bar transforms and I/O"})

if __name__=="__main__":
    main()
