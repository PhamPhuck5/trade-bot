"""Construct a CPU inference request from read-only historical completed minutes."""
import argparse
from pathlib import Path
import numpy as np
import pandas as pd
from .common import SYMBOLS,read
from .features import BRANCHES,closed_sequence,static_pack
import pyarrow.parquet as pq


def request(minutes_folder,timestamp,schema):
    if timestamp.tzinfo is None or timestamp.second or timestamp.microsecond or timestamp.minute%5:
        raise ValueError("expected a timezone-aware five-minute decision boundary")
    timestamp=timestamp.tz_convert("UTC")
    clock=pd.date_range(end=timestamp,periods=10080,freq="min")
    points=pd.DatetimeIndex([timestamp])
    returns={}
    blocks=[]
    sequences={n:[] for n,_ in BRANCHES}
    for sym in SYMBOLS:
        p=minutes_folder/f"minutes-{sym}.parquet"
        clock_column = pq.ParquetFile(p).schema_arrow.pandas_metadata["index_columns"][0]
        source=pd.read_parquet(p,filters=[(clock_column,">=",clock[0]),(clock_column,"<=",timestamp)])
        d=source.reindex(clock)
        block=static_pack(d,points)
        returns[sym]=np.log(d.close/d.open)
        if sym!="BTC":
            for n in (15,60,240,1440,10080):
                block[f"btc_relative_return_{n}m"]=block[f"return_{n}m"]-blocks[0][f"BTC.return_{n}m"]
                block[f"btc_corr_{n}m"]=returns[sym].rolling(n).corr(returns["BTC"]).reindex(points).astype("float32")
        blocks.append(block.add_prefix(sym+"."))
        for n,depth in BRANCHES:
            if f"seq{n}" not in schema:
                continue
            seq=closed_sequence(d,n).add_prefix(sym+".")
            last=timestamp.floor(f"{n}min")
            grid=pd.date_range(end=last,periods=depth,freq=f"{n}min")
            seq=seq.reindex(grid)
            seq.loc[grid-pd.Timedelta(minutes=n)<timestamp-pd.Timedelta(days=7),:]=np.nan
            sequences[n].append(seq)
    frames={"static":pd.concat(blocks,axis=1)}
    frames.update({f"seq{n}":pd.concat(blocks,axis=1) for n,blocks in sequences.items() if blocks})
    payload={}
    for key,frame in frames.items():
        if list(frame.columns)!=schema[key]["names"]:
            raise ValueError("feature schema mismatch")
        v=frame.to_numpy(dtype="float32")
        payload[key]=v if key=="static" else v[None]
        payload[key+"_names"]=frame.columns.to_numpy(dtype=str)
    payload["decision_minutes"]=[int(timestamp.timestamp()//60)]
    return payload


if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("minutes_folder",type=Path)
    ap.add_argument("model_folder",type=Path)
    ap.add_argument("timestamp",type=pd.Timestamp)
    ap.add_argument("output",type=Path)
    a=ap.parse_args()
    np.savez_compressed(a.output,**request(a.minutes_folder,a.timestamp,read(a.model_folder/"schema.json")))
