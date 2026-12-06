"""Three causal residual branches and pooled static context; GPU fit, CPU serve."""
import numpy as np
import torch
from torch import nn
from torch.nn import functional as F
from .calibration import calibrate, apply
from .common import write, read
from .features import BRANCHES
from .sequences import preprocess,bounds


class Branch(nn.Module):
    def __init__(self,width,config):
        super().__init__()
        c=config["channels"]
        self.project=nn.Conv1d(width,c,1)
        self.convs=nn.ModuleList([nn.Conv1d(c,c,config["kernel"],dilation=d) for d in config["dilations"]])
        self.drop=nn.Dropout(config["dropout"])

    def forward(self,x):
        x=self.project(x.transpose(1,2))
        for conv in self.convs:
            pad=(conv.kernel_size[0]-1)*conv.dilation[0]
            x=x+self.drop(F.gelu(conv(F.pad(x,(pad,0)))))
        return torch.cat((x[:,:,-1],x.mean(dim=2)),dim=1)


class Network(nn.Module):
    def __init__(self,widths,cfg):
        super().__init__()
        self.branches=nn.ModuleList([Branch(widths[f"seq{n}"]*2,cfg) for n,_ in BRANCHES])
        self.static=nn.Sequential(nn.Linear(widths["static"]*2,64),nn.LayerNorm(64),nn.GELU(),nn.Dropout(cfg["dropout"]))
        self.head=nn.Sequential(nn.Linear(64+6*cfg["channels"],64),nn.GELU(),nn.Dropout(cfg["dropout"]),nn.Linear(64,6))

    def forward(self,static,*seqs):
        parts=[self.static(static)]
        parts.extend(b(seq) for b,seq in zip(self.branches,seqs))
        return self.head(torch.cat(parts,dim=1))


def transform(x, pair):
    mu,sd=pair
    valid=torch.isfinite(x)
    return torch.cat((torch.where(valid,((x-mu)/sd).clamp(-12,12),0),valid.to(x.dtype)),dim=-1)


def batches(data,trans,device):
    """Keep only base grids on device, gathering 256 decisions per iteration."""
    ts=torch.as_tensor(data["t"].copy(),device=device)
    tables={}
    for name,pair in trans.items():
        a=data["x"] if name=="static" else data["seq"][int(name[3:])][0]
        x=torch.as_tensor(np.array(a), device=device)
        tables[name]=transform(x,tuple(torch.as_tensor(v,device=device) for v in pair))
    offsets={n:torch.arange(d-1,-1,-1,device=device) for n,d in BRANCHES}
    def get(idx):
        times=ts[idx]
        output=[tables["static"][idx]]
        for n,d in BRANCHES:
            arr=tables[f"seq{n}"]
            first=data["seq"][n][1]
            end=(times-first)//n
            lower=(times-10080+n-first+n-1)//n
            start=torch.maximum(end-d+1,lower)
            loc=end[:,None]-offsets[n]
            valid=(loc>=0)&(loc>=start[:,None])&(loc<len(arr))
            x=arr[loc.clamp(0,len(arr)-1)]
            output.append(x*valid[:,:,None])
        return output
    return get


def run_training(data,cfg,idx,tail,epochs):
    torch.manual_seed(42)
    torch.cuda.manual_seed_all(42)
    device=torch.device("cuda")
    trans=preprocess(data,idx)
    widths={k:len(v[0]) for k,v in trans.items()}
    network=Network(widths,cfg).to(device)
    get=batches(data,trans,device)
    target=np.column_stack((data["y"],np.log(np.maximum(data["r"],1e-7))))
    mu=np.nanmean(target[idx],axis=0)
    sd=np.maximum(np.nanstd(target[idx],axis=0),1e-7)
    y=torch.as_tensor((target-mu)/sd,device=device,dtype=torch.float32)
    optimizer=torch.optim.AdamW(network.parameters(),lr=cfg["lr"],weight_decay=cfg["weight_decay"])
    rng=np.random.default_rng(42)
    def loss_for(out,target):
        ok=torch.isfinite(target)
        return torch.where(ok,F.smooth_l1_loss(out,torch.nan_to_num(target),reduction="none"),0).sum()/ok.sum().clamp_min(1)
    def infer(indices):
        network.eval()
        with torch.inference_mode():
            return np.concatenate([network(*get(torch.as_tensor(group,device=device))).cpu().numpy() for group in np.array_split(indices,max(1,int(np.ceil(len(indices)/cfg["batch"]))))])*sd+mu
    best_loss=float("inf")
    best_epoch=epochs
    best_tail=None
    for e in range(1,epochs+1):
        network.train()
        perm=rng.permutation(idx)
        for offset in range(0,len(perm),cfg["batch"]):
            loc=torch.as_tensor(perm[offset:offset+cfg["batch"]],device=device)
            optimizer.zero_grad(set_to_none=True)
            loss=loss_for(network(*get(loc)),y[loc])
            loss.backward()
            torch.nn.utils.clip_grad_norm_(network.parameters(),2)
            optimizer.step()
        if tail is not None:
            pred=infer(tail)
            residual=np.abs((pred-target[tail])/sd)
            metric=np.nanmean(np.where(residual<=1,0.5*residual**2,residual-.5))
            if metric<best_loss:
                best_epoch,best_loss,best_tail=e,metric,pred
            if e-best_epoch>=cfg["patience"]:
                break
        print("TCN epoch",e,"rows",len(idx),"selection" if tail is not None else "refit",flush=True)
    return network,trans,mu,sd,best_epoch,best_tail,infer


def fit(cfg,data,split,valid,folder):
    config=cfg["tcn"]
    outer,inner,tail=[i[np.isfinite(data["y"][i]).any(axis=1)] for i in split]
    first=run_training(data,config,inner,tail,config["epochs"])
    best,raw_tail=first[4:6]
    del first
    cal=[calibrate(raw_tail[:,[j,j+3]],data["y"][tail,j],data["r"][tail,j]) for j in range(3)]
    net,trans,mu,sd,_,_,infer=run_training(data,config,outer,None,best)
    raw=infer(valid)
    pred=np.stack([apply(raw[:,[j,j+3]],cal[j]) for j in range(3)],axis=1)
    torch.save({k:v.detach().cpu() for k,v in net.state_dict().items()},folder/"weights.pt")
    np.savez(folder/"preprocessing.npz",**{k:np.stack(v) for k,v in trans.items()})
    meta={"family":"tcn","architecture":config,"selected_epochs":best,"rows":[len(outer),len(inner),len(tail)],"label_means":mu.tolist(),"label_sd":sd.tolist(),"calibration":cal}
    write(folder/"model.json",meta)
    return pred,meta


def load(folder):
    torch.set_num_threads(1)
    meta=read(folder/"model.json")
    with np.load(folder/"preprocessing.npz") as p:
        transforms={k:tuple(torch.from_numpy(v) for v in p[k]) for k in p.files}
    net=Network({k:len(pair[0]) for k,pair in transforms.items()},meta["architecture"])
    net.load_state_dict(torch.load(folder/"weights.pt",map_location="cpu",weights_only=True))
    net.eval()
    def inference(payload):
        with torch.inference_mode():
            inputs=[transform(torch.from_numpy(payload[k]),transforms[k]) for k in ("static","seq1","seq15","seq240")]
            raw=net(*inputs).numpy()*meta["label_sd"]+meta["label_means"]
        return np.stack([apply(raw[:,[j,j+3]],meta["calibration"][j]) for j in range(3)],axis=1)
    return inference
