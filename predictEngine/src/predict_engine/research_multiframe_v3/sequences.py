"""Gather just the requested sequence windows. Missing history stays explicit."""
import numpy as np
from .features import BRANCHES


def bounds(t,first,n,depth):
    end=(t-first)//n
    # Exclude a coarse bar whose opening minute precedes the seven-day budget.
    lower=(t-10080+n-first+n-1)//n
    start=np.maximum(end-depth+1,lower)
    return start,end


def extract(data,indices):
    t=data["t"][indices]
    payload={"static":data["x"][indices]}
    for n,depth in BRANCHES:
        arr,first=data["seq"][n]
        start,end=bounds(t,first,n,depth)
        idx=end[:,None]-np.arange(depth-1,-1,-1)
        v=arr[np.clip(idx,0,len(arr)-1)].copy()
        v[(idx<np.maximum(start,0)[:,None]) | (idx>=len(arr))] = np.nan
        payload[f"seq{n}"]=v
    return payload


def moments(x):
    count=np.isfinite(x).sum(axis=0)
    mu=np.nansum(x,axis=0,dtype=np.float64)/np.maximum(count,1)
    sd=np.sqrt(np.nansum((x-mu)**2,axis=0)/np.maximum(count,1))
    return np.asarray(mu,dtype="float32"),np.asarray(np.maximum(sd,1e-6),dtype="float32")


def preprocess(data,idx):
    transforms={}
    for name,values in [("static",data["x"][idx])]:
        transforms[name]=moments(values)
    for n,d in BRANCHES:
        arr,first=data["seq"][n]
        start,end=bounds(data["t"][idx],first,n,d)
        delta=np.zeros(len(arr)+1,dtype=int)
        keep=(end>=0)&(start<len(arr))&(start<=end)
        np.add.at(delta,np.maximum(start[keep],0),1)
        np.add.at(delta,np.minimum(end[keep]+1,len(arr)),-1)
        transforms[f"seq{n}"]=moments(arr[np.cumsum(delta)[:-1]>0])
    return transforms
