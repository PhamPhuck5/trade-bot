"""Package the exact CPU reader and raw-request builder beside native artifacts."""
from pathlib import Path
from importlib.metadata import version
import shutil
from .common import read,sha,write


def bundle(out):
    src=Path(__file__).parent
    lib=out/"serving-code"/"predict_engine"/src.name
    lib.mkdir(parents=True,exist_ok=True)
    (lib.parent/"__init__.py").write_text("",encoding="utf-8")
    for name in ("__init__","common","calibration","trees","features","targets","sequences","tcn","serve","build_request"):
        shutil.copyfile(src/(name+".py"),lib/(name+".py"))
    requirements="\n".join(k+"=="+version(k) for k in ("numpy","scipy","pandas","pyarrow","lightgbm","xgboost","psutil","torch"))
    (out/"serving-code"/"requirements-measured.txt").write_text(requirements+"\n",encoding="utf-8")
    audit=read(out/"serving-audit.json")
    write(out/"serving-code"/"checksums.json",{p.name:sha(p) for p in sorted(lib.glob("*.py"))})
    doc="""# Chạy dự báo cục bộ

Trong PowerShell, mở thư mục chứa báo cáo này. Dùng Python trong môi trường predictEngine hoặc môi trường có các thư viện trong `serving-code/requirements-measured.txt`. Bản đo dùng PyTorch có CUDA khi huấn luyện. Đường nạp mô hình dưới đây chỉ dùng CPU.

```powershell
$env:PYTHONPATH = (Resolve-Path ./serving-code).Path
python -m predict_engine.research_multiframe_v3.serve ./models/tcn-fold01 ./raw-rebuilt-example.npz
python -m predict_engine.research_multiframe_v3.serve ./models/xgboost-fold01-h60 ./raw-rebuilt-example.npz
python -m predict_engine.research_multiframe_v3.serve ./models/lightgbm-fold01-h1440 ./raw-rebuilt-example.npz
```

Mỗi thư mục mô hình bao gồm `schema.json` quy định thứ tự trường, `model.json` chứa tham số và hiệu chỉnh, `example.npz` chứa ba yêu cầu đã dùng để xác minh, và `example-output.json` chứa kết quả tham chiếu. Các đầu ra lần lượt là lợi suất số học và rủi ro thực hiện dự báo, đều ở đơn vị tỷ lệ. TCN xuất ba cặp theo thứ tự 60, 240, 1.440 phút. Các cây trả một cặp cho kỳ hạn ghi trên tên gói.

Để dựng yêu cầu mới, dùng ba tệp parquet `minutes-BTC.parquet`, `minutes-ETH.parquet`, `minutes-SOL.parquet` từ thư mục dữ liệu đã chuẩn hóa. Chỉ mục thời gian của parquet là thời điểm kết thúc phút UTC. Tên trường nguồn đã chuẩn hóa gồm open, high, low, close, base_volume, quote_volume, trade_count, taker_buy_quote_volume, aggregate_event_count, underlying_trade_count, max_notional, trade_quote, trade_buy, trade_sell. Dữ liệu giao dịch tổng hợp phải tuân theo kiểm tra độ phủ và thời gian của nguồn đã mô tả trong báo cáo. Công cụ chọn tối đa bảy ngày quá khứ bằng bộ lọc parquet và giữ nguyên mặt nạ dữ liệu thiếu.

```powershell
python -m predict_engine.research_multiframe_v3.build_request <thu-muc-ba-tep-phut> ./models/tcn-fold01 2026-04-08T02:00:00Z ./yeu-cau.npz
python -m predict_engine.research_multiframe_v3.serve ./models/tcn-fold01 ./yeu-cau.npz
```

`raw-rebuilt-example.npz` được dựng độc lập từ một cửa sổ lịch sử thật. Kết quả đối chiếu CPU, thời gian chuẩn bị dữ liệu, bộ nhớ tiến trình và độ trễ nằm trong `serving-audit.json`. Các thư viện nạp từ môi trường cục bộ. Việc dự báo từ yêu cầu đã chuẩn bị không cần đọc bộ dữ liệu huấn luyện hoặc nhãn tương lai. Các gói được gắn với cửa sổ phát triển tương ứng và chưa qua xác nhận vận hành thật.
"""
    (out/"serving.md").write_text(doc,encoding="utf-8")
    (out/"deferred.md").write_text("""# Công việc hoãn lại

- Đánh giá triển khai luồng thị trường trực tiếp, độ trễ nạp thực, khối lượng tối thiểu, bước giá và ảnh hưởng tới khả năng khớp lệnh.
- Theo dõi độ trễ khi có nhiều yêu cầu đồng thời và chi phí cập nhật đặc trưng từ bộ nhớ đệm trực tuyến.
- Đánh giá lại khi có bộ dữ liệu độc lập và quy trình lựa chọn đã đóng băng. OOS hiện vẫn được niêm phong.
- Các vấn đề giao diện báo cáo, cơ chế cache, kiểm tra lưới cấu hình tổng quát của V2 và đánh giá toàn kho mã được giữ trong tồn đọng cũ.
- Chưa chạy ablation giữ nguyên mô hình nhưng chỉ dùng các đặc trưng ngắn. So sánh V2/V3 thay đổi đồng thời mô hình, dữ liệu và lịch quyết định.
""",encoding="utf-8")


if __name__=="__main__":
    import sys
    bundle(Path(sys.argv[1]))
