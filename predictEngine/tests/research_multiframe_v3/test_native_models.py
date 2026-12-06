from datetime import UTC, datetime, timedelta
import numpy as np
import pytest

from predict_engine.research_multiframe_v3.common import CONFIG, read
from predict_engine.research_multiframe_v3.sequences import extract
from predict_engine.research_multiframe_v3.serve import load_model
from predict_engine.research_actions_v2.contracts import Forecast, MarketBar, FundingPayment, PolicyConfig
from predict_engine.research_actions_v2.experiment import _window, reconcile


@pytest.mark.parametrize("family",["lightgbm","xgboost","tcn"])
def test_native_reload(family,tmp_path):
    rng=np.random.default_rng(42)
    t=np.arange(500,4000,5)
    x=rng.normal(size=(len(t),10)).astype("float32")
    y=rng.normal(0,.01,size=(len(t),3))
    r=np.abs(y)+.001
    data={"t":t,"x":x,"y":y,"r":r,"seq":{n:(rng.normal(size=(4000//n+2,4)).astype("float32"),0) for n in (1,15,240)}}
    split=[np.arange(550),np.arange(400),np.arange(450,550)]
    valid=np.arange(550,556)
    cfg=read(CONFIG)
    cfg["rounds"]={"xgboost":3,"lightgbm":3,"risk":2,"patience":2}
    if family=="tcn":
        import torch
        if not torch.cuda.is_available():
            pytest.skip("CUDA required to test actual GPU training")
        from predict_engine.research_multiframe_v3 import tcn
        cfg["tcn"].update(epochs=1)
        pred,_=tcn.fit(cfg,data,split,valid,tmp_path)
    else:
        from predict_engine.research_multiframe_v3 import trees
        pred,_=trees.fit(family,cfg,data,split,valid,tmp_path,0)
    assert np.allclose(load_model(tmp_path)(extract(data,valid)),pred,atol=2e-6,rtol=2e-5)


def test_signed_fills_and_funding():
    start=datetime(2026,4,1,tzinfo=UTC)
    bars=[MarketBar(start+timedelta(minutes=i),start+timedelta(minutes=i),100+i) for i in range(7)]
    timing=lambda i:start+timedelta(minutes=i)
    forecasts=[Forecast(start,start,.05,.001,60),Forecast(timing(3),timing(3),-.05,.001,60)]
    funding=[FundingPayment(timing(2),.001,102)]
    replay=_window(forecasts,bars,funding,PolicyConfig("active",5,.04,.2),1000,start,timing(6))
    checked=reconcile(replay,funding,start,timing(6))
    assert checked["funding_total"] < 0 and checked["fees"]>0
    assert abs(checked["equity_error"])<1e-7
