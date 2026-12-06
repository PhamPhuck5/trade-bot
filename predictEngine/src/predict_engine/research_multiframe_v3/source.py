"""Verify lineage and project bounded market data before materialization."""
from datetime import datetime, timedelta
from pathlib import Path
import json

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from predict_engine.models.handoff import load_handoff
from predict_engine.research_actions_v2.data import MARKET_FIELDS
from .common import CONFIG, SYMBOLS, read, write, sha, minute

CANDLE = ("open","high","low","close","base_volume","quote_volume","trade_count","taker_buy_quote_volume")
TRADES = ("aggregate_event_count","underlying_trade_count","max_notional","quote_volume","taker_buy_base_volume","taker_sell_base_volume")
T_NAMES = (*TRADES[:3], "trade_quote", "trade_buy", "trade_sell")


def read_market(root, item, start, end):
    path = root / item["relative_path"]
    if sha(path) != item["sha256"]:
        raise ValueError(f"market source hash mismatch {path}")
    candles = item["data_type"] == "candles"
    clock = "open_time" if candles else "start_time"
    received = "received_time" if candles else "computed_at"
    pred = (ds.field(clock) >= start) & (ds.field(clock) < end)
    pred &= ds.field("is_closed" if candles else "is_final") == True
    cols = [clock, received, *(("close_time", *CANDLE) if candles else ("end_time", "coverage_json","features_json"))]
    parts, imports = [], set()
    first = last = None
    scan = ds.dataset(path, format="parquet").scanner(columns=cols,filter=pred,batch_size=1024,use_threads=False,batch_readahead=1,fragment_readahead=1)
    for b in scan.to_batches():
        if not b.num_rows:
            continue
        ends = pd.DatetimeIndex(b[clock].to_pandas()) + pd.Timedelta(minutes=1)
        lo, hi = pc.min(b[received]).as_py(), pc.max(b[received]).as_py()
        first, last = min(first or lo, lo), max(last or hi, hi)
        if candles:
            if not np.all((b["close_time"].to_pandas().array <= ends) & (b["close_time"].to_pandas().array >= ends-pd.Timedelta(milliseconds=1))):
                raise ValueError("unexpected candle completion")
            frame = pd.DataFrame({k: b[k].cast(pa.float64()).to_numpy(zero_copy_only=False) for k in CANDLE}, index=ends)
        else:
            vals = np.full((len(ends),len(TRADES)), np.nan)
            if not np.all(b["end_time"].to_pandas().array == ends):
                raise ValueError("non-minute statistics")
            for i, (raw, payload) in enumerate(zip(b["coverage_json"].to_pylist(), b["features_json"].to_pylist())):
                c = json.loads(raw).get("trades") or {}
                if c.get("complete") and c.get("state") == "verified" and c.get("source_cutoff") and datetime.fromisoformat(c["source_cutoff"]) <= ends[i]:
                    row = json.loads(payload).get("trades") or {}
                    vals[i] = [np.nan if row.get(k) is None else float(row[k]) for k in TRADES]
                    imports.update(c.get("archive_import_ids", []))
            frame = pd.DataFrame(vals, index=ends, columns=T_NAMES)
        parts.append(frame)
    return pd.concat(parts), {"source":item["relative_path"],"sha256":item["sha256"],"receipt_field":received,"receipt_min":first,"receipt_max":last,"trade_import_ids":sorted(imports)}


def prepare(cache):
    cfg = read(CONFIG)
    root = Path(cfg["historian"])
    phase = Path(cfg["phase4"])
    hand = load_handoff(Path(cfg["dataset"]), phase)
    if sha(phase/"oos-seal.json") != cfg["seal_sha256"] or sha(root/"manifest.json") != hand.ref.manifest.source_manifest_sha256:
        raise ValueError("frozen manifest/seal mismatch")
    folds = hand.folds.folds
    end = datetime.fromisoformat(cfg["financial_end"])
    start = folds[0].train_start.replace(hour=0,minute=0)
    support = end + timedelta(minutes=1441)
    if support + timedelta(minutes=61) >= hand.seal.start:
        raise ValueError("development support reaches seal")
    cache.mkdir(parents=True, exist_ok=True)
    market = read(root / "manifest.json")["artifacts"]
    lineage = []
    for sym in SYMBOLS:
        frames = {}
        for kind in ("candles","market_statistics"):
            months = []
            for item in market:
                part = item["partition_values"]
                if item["data_type"] != kind or part["symbol"] != sym+"USDT" or datetime.fromisoformat(item["min_event_time"]) >= end:
                    continue
                frame, source = read_market(root,item,start,end)
                months.append(frame)
                lineage.append(source)
            frames[kind] = pd.concat(months).sort_index()
        data = frames["candles"].join(frames["market_statistics"], how="outer",validate="one_to_one")
        data.to_parquet(cache/f"minutes-{sym}.parquet")
        print("market", sym, len(data), flush=True)
    clock = np.arange(minute(start),minute(support)+1)
    prices = np.full(len(clock),np.nan)
    date = folds[0].train_start
    reference = []
    fields = (*MARKET_FIELDS,"exchange","market_type","variant_kind","target_forward_return","target_realized_risk")
    while date < support:
        stop = min(date+timedelta(days=7),support)
        rows = hand.reader.scan(date,stop,fields)
        rows = rows.filter(pc.and_kleene(pc.and_kleene(pc.equal(rows["symbol"],"BTCUSDT"),pc.equal(rows["exchange"],"binance")),pc.and_kleene(pc.equal(rows["market_type"],"usd_m_perpetual"),pc.not_equal(rows["variant_kind"],"simulated_gap"))))
        df = rows.to_pandas()
        t = df.decision_time.array.as_unit("s").asi8//60
        for k, shift in [("entry_price",1),("exit_price",1+df.horizon_minutes.to_numpy())]:
            idx = t + shift - clock[0]
            px = pd.to_numeric(df[k],errors="coerce").to_numpy(dtype=float)
            keep = (idx >= 0) & (idx<len(prices)) & np.isfinite(px) & (px>0)
            part = pd.DataFrame({"idx":idx[keep],"px":px[keep]}).groupby("idx").px.agg(["min","max"])
            loc = part.index.to_numpy()
            value = part["min"].to_numpy()
            if (part["max"]!=part["min"]).any() or np.any(np.isfinite(prices[loc]) & (prices[loc]!=value)):
                raise ValueError("conflicting execution VWAP")
            prices[loc] = value
        sample = (df.horizon_minutes == 60).to_numpy() & (t%5==0)
        reference.extend(zip(t[sample][:3].tolist(), df.target_forward_return[sample][:3].tolist(),df.target_realized_risk[sample][:3].tolist()))
        date = stop
    np.savez(cache/"prices.npz", time=clock, price=prices)
    write(cache/"lineage.json", {"source_files":lineage,"dataset_hash":hand.ref.manifest.parquet_sha256,"historian_manifest":sha(root/"manifest.json"),"phase_manifest":sha(phase/"experiment-manifest.json"),"fold_sha256":sha(phase/"fold-manifest.json"),"seal_sha256":sha(phase/"oos-seal.json"),"seal_start":hand.seal.start,"execution_support_until":support,"reference_h60":reference})
    print("execution", np.isfinite(prices).sum(), flush=True)


if __name__ == "__main__":
    import sys
    prepare(Path(sys.argv[1]))
