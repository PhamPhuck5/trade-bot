"""Vietnamese development report and a standalone comparison chart."""
from pathlib import Path
from html import escape
import json
import shutil
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from .common import CONFIG,HORIZONS,read,write,sha


def chart(trials,references,path):
    fig,axs=plt.subplots(1,3,figsize=(15.3,6.1),sharex=True,sharey=True)
    labels=[f"{f.upper() if f=='tcn' else {'lightgbm':'LightGBM','xgboost':'XGBoost'}[f]} · {h} phút" for f in ("lightgbm","xgboost","tcn") for h in HORIZONS]
    for ax,profile,title in zip(axs,("conservative","balanced","opportunistic"),("Thận trọng","Cân bằng","Chấp nhận rủi ro cao")):
        rows=[next(x for x in trials if (x["family"],x["horizon"],x["profile"])==(f,h,profile)) for f in ("lightgbm","xgboost","tcn") for h in HORIZONS]
        for i,x in enumerate(rows):
            a,b=x["baseline"]["net_pnl"],x["stress"]["net_pnl"]
            ax.plot([a,b],[i,i],color="#aeb8bd",lw=2)
            ax.scatter(a,i,color="#087d78",s=56,zorder=3,label="Cơ sở" if i==0 else None)
            ax.scatter(b,i,color="#c75e36",s=44,marker="x",zorder=4,label="Trượt giá cao" if i==0 else None)
        ax.axvline(0,color="#666",lw=1)
        ax.set_title(title,loc="left",fontweight="bold",fontsize=13)
        ax.set_yticks(range(9),labels)
        ax.grid(axis="x",alpha=.2)
        ax.spines[["top","right","left"]].set_visible(False)
        ax.tick_params(axis="y",length=0)
        ax.set_xlabel("Lãi/lỗ ròng (USDT)")
    axs[0].invert_yaxis()
    axs[2].legend(loc="upper right",bbox_to_anchor=(1,1.22),frameon=False,ncol=2)
    fig.suptitle("Lãi/lỗ sau phí của 27 cấu hình",x=.11,y=.98,ha="left",fontsize=20,fontweight="bold")
    fig.text(.11,.91,"Vốn đầu kỳ 1.000 USDT · Quyết định mỗi 5 phút · Tháng 4 đến tháng 7 năm 2026",fontsize=11)
    fig.subplots_adjust(top=.79,bottom=.13,left=.16,right=.98,wspace=.13)
    fig.savefig(path,dpi=145,bbox_inches="tight",facecolor="white")
    plt.close(fig)


def table(head,rows):
    def cell(v):
        return escape(str(v))
    return '<div class="scroll"><table><thead><tr>'+''.join(f'<th>{cell(v)}</th>' for v in head)+'</tr></thead><tbody>'+''.join('<tr>'+''.join(f'<td>{cell(v)}</td>' for v in row)+'</tr>' for row in rows)+'</tbody></table></div>'


def f(n):
    return f"{n:,.2f}"


def render(cache,out,prior_path):
    paths=sorted((cache/"finances").glob("*.json"))
    all_rows=[read(p) for p in paths]
    trials=[x for x in all_rows if "family" in x]
    refs=[x for x in all_rows if "family" not in x]
    fits=[read(p) for p in sorted(cache.glob("*-fold*.json"))]
    if (len(trials),len(refs),len(fits))!=(27,2,63):
        raise ValueError("incomplete model/financial coverage")
    for row in all_rows:
        if len(row["months_reset"])!=4 or any(not row[k]["complete"] for k in ("baseline","stress")):
            raise ValueError("incomplete account")
    prior=read(prior_path)
    cfg=read(CONFIG)
    if prior["financial_end"]!=cfg["financial_end"] or prior["financial_start"]!="2026-04-01T02:01:00+00:00":
        # V2 may have emitted equivalent +07:00 timestamps.
        from datetime import datetime
        if datetime.fromisoformat(prior["financial_end"])!=datetime.fromisoformat(cfg["financial_end"]) or datetime.fromisoformat(prior["financial_start"])!=datetime.fromisoformat("2026-04-01T02:01:00+00:00"):
            raise ValueError("old reference time mismatch")
    old=[{"id":x["id"],"pnl":x["baseline"]["net_pnl"],"stress":x["stress"]["net_pnl"],"fills":x["baseline"]["fill_count"]} for x in prior["trials"]]
    audit={x["id"]:x.pop("audit") for x in all_rows}
    for row in trials:
        family,h=row["family"],row["horizon"]
        lookup={}
        for k in range(1,10):
            name=f"{family}-fold{k:02d}"+("" if family=="tcn" else f"-h{h}")
            a=np.load(cache/(name+".npz"))
            values=a["pred"][:,HORIZONS.index(h),:] if family=="tcn" else a["pred"]
            for action in audit[row["id"]]["actions"]:
                from datetime import datetime
                at=action["forecast_decision_time"]
                if at is None:
                    continue
                tm=int(datetime.fromisoformat(at).timestamp()//60)
                idx=np.searchsorted(a["time"],tm)
                if idx<len(values) and a["time"][idx]==tm:
                    lookup[at]={"return":float(values[idx,0]),"risk":float(values[idx,1]),"native_unit":name}
        audit[row["id"]]["representative_forecasts"]=lookup
    write(out/"account-audit.json",audit)
    seal=sha(Path(cfg["phase4"])/"oos-seal.json")
    if seal!=cfg["seal_sha256"]:
        raise ValueError("OOS seal changed")
    serving=read(out/"serving-audit.json")
    results={"status":"DEVELOPMENT_RESEARCH_ONLY","financial_start":prior["financial_start"],"financial_end":prior["financial_end"],"seal_sha256_after":seal,"oos_evaluated":False,"fit_freeze_sha256":sha(out/"fit-freeze.json"),"original_v2_results_sha256":sha(prior_path),"initial_usdt":1000,"costs":{"fee":cfg["fee"],"baseline_slippage":cfg["slippage"],"stress_slippage":cfg["stress"]},"fold_units":fits,"references":refs,"trials":trials,"previous_v2":old,"serving":serving}
    # Compact JSON keeps all continuous/monthly/action counts and costs.
    (out/"results.json").write_text(json.dumps(results,ensure_ascii=False,separators=(",",":"),allow_nan=False),encoding="utf-8")
    chart(trials,refs,out/"pnl-comparison.png")
    good=sum(x["baseline"]["net_pnl"]>0 and x["baseline"]["fill_count"]>0 for x in trials)
    quiet=sum(x["baseline"]["fill_count"]==0 for x in trials)
    stress_good=sum(x["stress"]["net_pnl"]>0 and x["stress"]["fill_count"]>0 for x in trials)
    rank=sorted(trials,key=lambda x:x["baseline"]["net_pnl"],reverse=True)
    best,worst=rank[0],rank[-1]
    active=[x for x in rank if x["baseline"]["fill_count"]>0]
    desc= (f"Cấu hình giao dịch có lãi/lỗ cao nhất là <b>{active[0]['id']}</b>, đạt {f(active[0]['baseline']['net_pnl'])} USDT sau chi phí. " if active else "")
    inv=read(out/"feature-inventory.json")
    exe=read(out/"execution-lineage.json")
    passive=next(x for x in refs if x["id"]=="passive-long")["baseline"]["net_pnl"]
    doc=['''<!doctype html><html lang="vi"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Thử nghiệm dự báo đa khung thời gian</title><style>body{font:16px/1.55 system-ui,sans-serif;color:#182829;background:#f8f8f4;max-width:1220px;margin:auto;padding:36px 4vw}main{background:white;padding:clamp(15px,4vw,54px);border-top:6px solid #087d78}h1{font-size:clamp(32px,5vw,52px);line-height:1.08;margin:10px 0 20px;max-width:900px}h2{font-size:26px;margin:38px 0 8px}h3{margin:26px 0 5px}.intro{font-size:21px}table{border-collapse:collapse;font-size:14px;width:100%;font-variant-numeric:tabular-nums}th{background:#e4eeeb;text-align:right}th:first-child,td:first-child{text-align:left}td{text-align:right}td,th{padding:7px 9px;border-bottom:1px solid #dde3df;white-space:nowrap}tr:nth-child(even){background:#f7f9f7}.scroll{overflow-x:auto}a{color:#006c66}img{display:block;width:100%;height:auto}.small{font-size:14px;color:#49605c}code{word-break:break-word}details{margin:16px 0}summary{cursor:pointer;font-weight:600}p{max-width:96ch}</style><main>''',
    '<h1>Dự báo Bitcoin từ bảy ngày dữ liệu BTC, ETH và SOL</h1>',
    f'<p class="intro">{good}/27 cấu hình tạo lãi ròng với giao dịch thực hiện trong mô phỏng cơ sở. {quiet} cấu hình đứng ngoài thị trường. Khi tăng trượt giá, {stress_good}/27 cấu hình còn lãi.</p>',
    f'<p>{desc}Giữ tiền mặt có lãi/lỗ 0,00 USDT. Mua và giữ BTC có lãi/lỗ {f(passive)} USDT. Mỗi cấu hình khởi đầu với 1.000 USDT. Kết quả tốt nhất được nhận diện sau khi quan sát cùng giai đoạn phát triển.</p>',
    '<img src="pnl-comparison.png" alt="Lãi lỗ cơ sở và trượt giá cao cho ba mô hình, ba kỳ hạn và ba cấu hình quản trị rủi ro.">',
    '<h2>Tài khoản liên tục</h2><p>Từ 09:01 ngày 01/04 đến 00:00 ngày 01/08/2026, giờ Việt Nam. Tại các mốc UTC chia hết cho 5 phút, mô hình dự báo lợi suất và rủi ro của BTC. Tín hiệu đầu tiên được phép lúc 09:05 ngày 01/04. Hạch toán khớp lệnh bằng VWAP phút hoàn tất kế tiếp, đánh dấu mỗi phút, điều chỉnh quy mô theo vốn, chi phí, biến động và sụt giảm. Phí mỗi chiều 5 điểm cơ bản. Trượt giá mỗi chiều 1 điểm cơ bản ở kịch bản cơ sở và 3 ở kịch bản căng thẳng. Mức trượt giá mới tham gia cả quyết định giao dịch và giá khớp.</p>',
    table(["Cấu hình","Lãi/lỗ USDT","Căng thẳng","Sụt giảm %","Phí USDT","Trượt giá USDT","Funding USDT","Lần khớp","Vị thế đã đóng","Quy mô khớp |p50|"],[(x["id"],f(x["baseline"]["net_pnl"]),f(x["stress"]["net_pnl"]),f(x["baseline"]["max_drawdown_pct"]),f(x["baseline"]["fees"]),f(x["baseline"]["slippage_cost"]),f(x["baseline"]["funding_pnl"]),x["baseline"]["fill_count"],x["baseline"]["trade_count"],f((x["baseline"]["distributions"]["absolute_fill_target_quantiles"] or [0,0])[1])) for x in refs+rank]),
    '<h2>Kết quả theo tháng</h2><p>Mỗi cột ghi lãi/lỗ USDT. Dòng liên tục mang vị thế và vốn qua ranh giới tháng. Dòng tái lập mở tài khoản mới với 1.000 USDT đầu từng tháng, đóng theo giá cuối tháng. Tháng 4 bắt đầu tại mốc phát triển đầu tiên.</p>',
    table(["Cấu hình","Chế độ","Tháng 4","Tháng 5","Tháng 6","Tháng 7"],[(x["id"],label,*[f(m["net_pnl"]) for m in x[k]]) for x in refs+rank for k,label in (("months_continuous","Liên tục"),("months_reset","Tái lập"))]),
    '<h2>Dữ liệu và kiểm tra thời gian</h2>',
    f'<p>Ba chuỗi tài sản cung cấp {len(inv["static"]["features"])} biến tĩnh theo các cửa sổ 1, 5, 15, 60, 240, 1.440 và 10.080 phút. Mỗi nhánh TCN nhận 27 biến từ ba tài sản, kèm mặt nạ hiện diện, theo 96 nến một phút, 96 nến 15 phút và 42 nến bốn giờ. Nhánh bốn giờ loại nến mở trước giới hạn bảy ngày tại thời điểm dự báo. Cây dùng nhánh thiếu tự nhiên. Dữ liệu nến, khối lượng taker và thống kê giao dịch tổng hợp có dấu thời gian riêng. Funding chỉ đi vào dòng tiền quyết toán.</p>',
    f'<p>Chín cửa sổ huấn luyện mở rộng. Mỗi lượt giữ lại 14 ngày cuối của phần huấn luyện để chọn số cây hoặc số epoch và hiệu chỉnh độ chệch, độ co, rủi ro. Khoảng cách tối thiểu 1.441 phút và các cửa sổ embargo cũ áp dụng trước thời điểm cắt. Dự báo không phụ thuộc việc nhãn tương lai có sẵn. Lợi suất là tỷ lệ VWAP thoát/vào trừ một, rủi ro là căn tổng bình phương biến động log giữa các VWAP phút đã hoàn tất. Đối chiếu {inv["h60_original_label_parity"]["rows"]} nhãn gốc 60 phút, sai số lớn nhất {max(inv["h60_original_label_parity"]["max_abs_return_risk_error"]):.2e}. Có {exe["observed_minutes"]:,} phút có VWAP thực thi, thiếu {exe["missing_minutes"]} trong cửa sổ tài chính.</p>',
    '<h2>Độ chính xác dự báo</h2><p>Thống kê dưới đây lấy trung bình theo số nhãn đã hoàn tất trong từng cửa sổ kiểm tra. MAE và sai số rủi ro tính bằng điểm cơ bản. Mốc so sánh dự báo lợi suất bằng 0.</p>']
    diag=[]
    for x in trials:
        if x["profile"]!="balanced":
            continue
        ds=x["diagnostics_per_fold"]
        weights=[d["matured_rows"] for d in ds]
        def avg(key):
            return np.average([d[key] for d in ds],weights=weights)
        diag.append((x["family"],x["horizon"],sum(weights),f(avg("mae_return")*10000),f(avg("zero_forecast_mae")*10000),f(avg("risk_mae")*10000),f(avg("sign_accuracy")*100)))
    doc.append(table(["Họ mô hình","Phút","Nhãn","MAE","MAE mốc 0","MAE rủi ro","Đúng dấu %"],diag))
    doc.extend(['<h2>Mô hình đã lưu và phép đo CPU</h2><p>LightGBM có tối đa 600 cây và 63 lá, XGBoost dùng CUDA với tối đa 800 cây sâu 6. Hai họ này có đầu dự báo riêng cho lợi suất và log rủi ro. TCN có ba nhánh nhân quả 32 kênh, độ giãn 1/2/4/8, phép gộp theo thời gian và sáu đầu ra chung. Tất cả 63 gói mô hình đều được nạp lại trên CPU và so sánh với dự báo ngoại mẫu phát triển. Benchmark một mẫu đã chuẩn bị, 50 lần gọi sau làm nóng, một luồng CPU. RSS là bộ nhớ của toàn bộ tiến trình, gồm thư viện.</p>',
    table(["Gói được đo","Kích thước MiB","CPU p50 ms","CPU p95 ms","RSS MiB","Sai số từ lịch sử thô"],[(d["unit"],f(d["native_artifact_bytes"]/1048576),f(d["single_request_p50_ms"]),f(d["single_request_p95_ms"]),f(d["process_rss_bytes"]/1048576),f'{d["raw_rebuild_prediction_abs_error"]:.2e}') for d in serving["families"]]),
    f'<p>Dựng lại từ đúng bảy ngày nến và thống kê đã kiểm tra cho một thời điểm thật mất {serving["raw_build_seconds"]:.2f} giây trên máy này. Dữ liệu đầu vào khi phục vụ phải theo đúng thứ tự cột và mốc kết thúc nến. Phép đo chưa bao gồm mạng, hàng đợi hoặc thời gian chờ nhà cung cấp.</p>',
    '<h2>So với thí nghiệm V2</h2><p>Kết quả V2 bên dưới lấy nguyên từ báo cáo trước, cùng cửa sổ tài chính và vốn. V2 dùng tập đặc trưng ngắn, các kỳ hạn 5/15/60 phút và lịch ra quyết định khác. Vì nhiều yếu tố thay đổi đồng thời, so sánh này không cô lập tác động của riêng mô hình hoặc riêng độ dài lịch sử.</p>',
    '<details><summary>Xem 27 cấu hình V2</summary>'+table(["Cấu hình V2","Lãi/lỗ cơ sở","Căng thẳng","Lần khớp"],[(x["id"],f(x["pnl"]),f(x["stress"]),x["fills"]) for x in old])+'</details>',
    '<h2>Phạm vi sử dụng</h2><p>Đây là phát lại lịch sử với giả định giá và thống kê giao dịch được biết ngay khi phút hoàn tất. Bản lưu trữ được nhập sau kỳ mô phỏng. Thời điểm nhập, kiểm tra nguồn và dòng tiền funding thực tế được ghi riêng. Tài khoản sử dụng quy mô liên tục, chưa mô hình hóa hàng đợi khớp lệnh, độ trễ thực hoặc quy tắc sàn về bước khối lượng. Dữ liệu OOS vẫn niêm phong. Chưa có xác nhận vận hành paper/live.</p>',
    '<p><a href="results.json">Kết quả đầy đủ</a> · <a href="account-audit.json">Đối soát lệnh và funding</a> · <a href="feature-inventory.json">Biến và độ phủ</a> · <a href="fit-freeze.json">Cấu hình đóng băng</a> · <a href="serving-audit.json">Số đo phục vụ</a> · <a href="serving.md">Dùng mô hình cục bộ</a> · <a href="deferred.md">Công việc hoãn lại</a></p></main></html>'])
    (out/"report-vi.html").write_text(''.join(doc),encoding="utf-8")
    print("report",good,stress_good,quiet,"best",best["id"],best["baseline"]["net_pnl"],"worst",worst["id"],worst["baseline"]["net_pnl"],flush=True)


if __name__=="__main__":
    import sys
    render(*map(Path,sys.argv[1:]))
