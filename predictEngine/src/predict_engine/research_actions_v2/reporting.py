"""Vietnamese report and reproducible tables for the completed experiment."""

import csv
from collections.abc import Iterable, Sequence
from datetime import datetime
from html import escape
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import matplotlib

from .experiment import write_json

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
from matplotlib import pyplot as plt  # noqa: E402

FAMILY_LABELS = {"ridge": "Ridge", "hgb": "HistGradientBoosting", "lightgbm": "LightGBM"}
PROFILE_LABELS = {
    "conservative": "Thận trọng",
    "balanced": "Cân bằng",
    "opportunistic": "Chấp nhận rủi ro",
}
PROFILE_COLORS = {"conservative": "#146f75", "balanced": "#98551e", "opportunistic": "#5538a1"}
LOCAL = ZoneInfo("Asia/Ho_Chi_Minh")


def _local(time: datetime) -> str:
    return time.astimezone(LOCAL).strftime("%d/%m/%Y %H:%M")


def _amount(value: float | None) -> str:
    return "—" if value is None else f"{value:,.2f}"


def _table(headers: Sequence[str], rows: Iterable[Sequence[Any]]) -> str:
    head = "".join(f"<th scope='col'>{escape(header)}</th>" for header in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(str(cell))}</td>" for cell in row) + "</tr>" for row in rows
    )
    return (
        f"<div class='table'><table><thead><tr>{head}</tr></thead>"
        f"<tbody>{body}</tbody></table></div>"
    )


def _trial_label(row: dict[str, Any]) -> str:
    return (
        f"{FAMILY_LABELS[row['family']]} · {row['horizon']} phút · {PROFILE_LABELS[row['profile']]}"
    )


def _outcome(summary: dict[str, Any]) -> str:
    if not summary["complete"]:
        return "Chưa chốt được số dư"
    if not summary["fill_count"]:
        return "Không giao dịch"
    if not summary["trade_count"]:
        return "Chưa có giao dịch hoàn tất"
    return "Lãi ròng" if summary["active_net_profit"] else "Không có lãi ròng"


def _record(label: str, row: dict[str, Any]) -> list[Any]:
    return [
        label,
        _amount(row["net_pnl"]),
        _amount(row["gross_pnl"]),
        _amount(row["fees"]),
        _amount(row["slippage_cost"]),
        _amount(row["funding_pnl"]),
        _amount(row["max_drawdown_pct"]),
        _amount(row["turnover_notional"]),
        row["fill_count"],
        row["trade_count"],
    ]


def _chart(results: dict[str, Any], path: Path) -> None:
    fig, axes = plt.subplots(3, 3, figsize=(15.5, 9.2), sharex=True, layout="constrained")
    for row_index, family in enumerate(FAMILY_LABELS):
        for col_index, horizon in enumerate((5, 15, 60)):
            ax = axes[row_index][col_index]
            ax.axhline(1000, color="#6d7783", linewidth=1, linestyle="--", label="Tiền mặt")
            for trial in results["trials"]:
                if trial["family"] != family or trial["horizon"] != horizon:
                    continue
                curve = trial["daily_curve"]
                ax.plot(
                    [r["event_time"].astimezone(LOCAL) for r in curve],
                    [r["equity"] for r in curve],
                    color=PROFILE_COLORS[trial["profile"]],
                    linewidth=1.65,
                    label=PROFILE_LABELS[trial["profile"]],
                )
            ax.set_title(f"{FAMILY_LABELS[family]} · {horizon} phút", loc="left", fontsize=11)
            ax.xaxis.set_major_locator(mdates.MonthLocator(tz=LOCAL))  # type: ignore[no-untyped-call]
            formatter = mdates.DateFormatter("%m/%Y", tz=LOCAL)  # type: ignore[no-untyped-call]
            ax.xaxis.set_major_formatter(formatter)
            ax.yaxis.set_major_formatter("{x:,.1f}")
            ax.grid(axis="y", alpha=0.22)
            ax.spines[["top", "right"]].set_visible(False)
    axes[0][0].legend(loc="best", fontsize=8, frameon=False)
    fig.suptitle("BTCUSDT V2 · Vốn đánh dấu theo thị trường", fontsize=20, fontweight="bold")
    fig.supylabel("Vốn cuối ngày (USDT)")
    fig.supxlabel("Thời gian Việt Nam · Vốn ban đầu 1.000 USDT · Tài khoản liên tục theo fold")
    fig.savefig(path, dpi=150, facecolor="white")
    plt.close(fig)


def _period_csv(results: dict[str, Any], path: Path) -> None:
    fields = (
        "trial",
        "basis",
        "period",
        "start",
        "end",
        "net_pnl",
        "fees",
        "slippage_cost",
        "funding_pnl",
        "turnover_notional",
        "max_drawdown_pct",
        "fill_count",
        "trade_count",
        "risk_stop_count",
        "staleness_count",
    )
    with path.open("w", newline="", encoding="utf-8-sig") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for record in (*results["trials"], *results["references"]):
            for label in ("folds", "months_continuous", "months_reset"):
                for row in record.get(label, []):
                    writer.writerow(
                        {
                            **{key: row[key] for key in fields[2:]},
                            "trial": record["id"],
                            "basis": label,
                        }
                    )


def _details(results: dict[str, Any]) -> str:
    lines = []
    for trial in results["trials"]:
        lines.append(f"<details><summary>{escape(_trial_label(trial))}</summary>")
        for heading, key in (
            ("Fold liên tục", "folds"),
            ("Tháng liên tục", "months_continuous"),
            ("Tháng khởi tạo lại 1.000 USDT", "months_reset"),
        ):
            rows = trial[key]
            lines.append(f"<h4>{heading}</h4>")
            lines.append(
                _table(
                    (
                        "Kỳ",
                        "Bắt đầu",
                        "Kết thúc",
                        "Lãi/lỗ",
                        "Sụt giảm %",
                        "Phí",
                        "Trượt giá",
                        "Funding",
                        "Lệnh khớp",
                        "Giao dịch",
                    ),
                    (
                        (
                            f"{i + 1} · một phần"
                            if key == "folds" and i == 8
                            else i + 1
                            if key == "folds"
                            else row["period"],
                            _local(row["start"]),
                            _local(row["end"]),
                            _amount(row["net_pnl"]),
                            _amount(row["max_drawdown_pct"]),
                            _amount(row["fees"]),
                            _amount(row["slippage_cost"]),
                            _amount(row["funding_pnl"]),
                            row["fill_count"],
                            row["trade_count"],
                        )
                        for i, row in enumerate(rows)
                    ),
                )
            )
        summary = trial["baseline"]
        distribution = summary["distributions"]
        lines.append("<h4>Hành động và tỷ trọng vị thế</h4>")
        lines.append(
            _table(
                ("Hành động lúc quyết định", "Số lần", "Số lần khớp"),
                (
                    (action, count, distribution["filled_actions"].get(action, 0))
                    for action, count in sorted(summary["action_counts"].items())
                ),
            )
        )
        lines.append(
            "<p>Phân vị 5/50/95/100 của tỷ trọng tuyệt đối: "
            + escape(str(distribution["absolute_exposure_quantiles"]))
            + f". Dừng do sụt giảm: {summary['risk_stop_count']}. "
            + f"Đóng do dự báo quá hạn: {summary['staleness_count']}.</p></details>"
        )
    return "\n".join(lines)


def _forecast_diagnostics(results: dict[str, Any]) -> str:
    lines = []
    columns = (
        "Mô hình",
        "Phút",
        "Fold",
        "N",
        "MAE (bp)",
        "MAE dự báo 0 (bp)",
        "RMSE (bp)",
        "Sai lệch (bp)",
        "Đúng dấu %",
        "MAE rủi ro (bp)",
        "Phủ P10–P90 %",
    )
    for case in results["forecast_diagnostics"]:
        for index, row in enumerate(case["folds"], 1):
            metric = row["financial"]
            coverage = metric.get("coverage_p10_p90")
            lines.append(
                (
                    FAMILY_LABELS[case["family"]],
                    case["horizon"],
                    f"{index} · một phần" if row["partial"] else index,
                    metric["rows"],
                    _amount(10000 * metric["mean_mae"]),
                    _amount(10000 * metric["zero_forecast_mae"]),
                    _amount(10000 * metric["mean_rmse"]),
                    _amount(10000 * metric["mean_bias"]),
                    _amount(100 * metric["sign_accuracy"]),
                    _amount(10000 * metric["realized_risk_mae"]),
                    _amount(100 * coverage if coverage is not None else None),
                )
            )
    return _table(columns, lines)


def _html(results: dict[str, Any], audit: dict[str, Any]) -> str:
    trials = results["trials"]
    active = sum(row["baseline"]["trade_count"] > 0 for row in trials)
    positive = sum(row["baseline"]["active_net_profit"] for row in trials)
    stress_positive = sum(row["stress"]["active_net_profit"] for row in trials)
    checks = len(audit["representative_active"])
    prior = results["frozen_h5"]["rows"]
    starting, ending = map(_local, (results["financial_start"], results["financial_end"]))
    headlines = (
        "Kịch bản",
        "Lãi/lỗ ròng",
        "Lãi/lỗ trước chi phí và funding",
        "Phí",
        "Trượt giá",
        "Funding",
        "Sụt giảm %",
        "Vòng quay",
        "Lệnh khớp",
        "Giao dịch",
    )
    outcomes = _table(
        (*headlines, "Lãi/lỗ khi trượt giá cao", "Trạng thái"),
        (
            [
                *_record(_trial_label(row), row["baseline"]),
                _amount(row["stress"]["net_pnl"]),
                _outcome(row["baseline"]),
            ]
            for row in trials
        ),
    )
    fixed = _table(
        (*headlines, "Lãi/lỗ khi trượt giá cao"),
        (
            [
                *_record(_trial_label(row), row["fixed_allocation"]),
                _amount(row["fixed_allocation_stress"]["net_pnl"]),
            ]
            for row in trials
        ),
    )
    refs = _table(
        headlines,
        (
            _record(label, row["baseline"])
            for label, row in zip(
                ("Giữ tiền mặt", "Mua và giữ, mở với 1× vốn"),
                results["references"],
                strict=True,
            )
        ),
    )
    previous = _table(
        ("Ngưỡng điểm", "Lãi/lỗ ròng", "Phí", "Trượt giá", "Funding", "Giao dịch"),
        (
            (
                row["threshold"],
                _amount(row["net_pnl"]),
                _amount(row["fees"]),
                _amount(row["slippage_cost"]),
                _amount(row["funding_pnl"]),
                row["completed_trades"],
            )
            for row in prior
        ),
    )
    return f"""<!doctype html>
<html lang="vi"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Thử nghiệm BTCUSDT V2</title>
<style>
:root {{ color:#172632;background:#f5f7f8;font:16px/1.55 system-ui,sans-serif; }}
main {{ width:min(1500px,calc(100% - 2rem));margin:3rem auto; }}
h1,h2,h3,h4 {{ line-height:1.2; }}
h1 {{ font-size:clamp(2.1rem,5vw,4rem);margin:.1rem 0 1rem; }}
header,section {{ background:white;padding:clamp(1rem,2vw,2rem);border-radius:14px;margin:1rem 0; }}
p {{ max-width:92ch; }}
a {{ color:#135f75; }}
figure {{ margin:1rem 0; }}
img {{ display:block;width:100%;height:auto; }}
.table {{ overflow:auto; }}
table {{ border-collapse:collapse;width:100%;font-size:.87rem;font-variant-numeric:tabular-nums; }}
td,th {{ text-align:right; padding:.6rem .55rem; border-bottom:1px solid #e0e7ed; }}
td:first-child, th:first-child {{ text-align:left; min-width:12rem; }}
th {{ background:#eaf1f5;vertical-align:bottom; }}
details {{ margin:.6rem 0; padding:.45rem .6rem; border:1px solid #dde5ec; }}
summary {{ cursor:pointer;font-weight:600; }}
</style>
<main>
<header>
<h1>Thử nghiệm BTCUSDT V2</h1>
<p>{starting} đến {ending}, giờ Việt Nam · Hợp đồng vĩnh cửu USD-M · Vốn đầu kỳ 1.000 USDT</p>
<p><strong>{active}/27 phương án có giao dịch hoàn tất.</strong> {positive}/27 có lãi ròng
và có giao dịch ở kịch bản cơ sở. Ở kịch bản trượt giá cao, con số là {stress_positive}/27.
Các số này chỉ mô tả dữ liệu phát triển đã dùng cho nghiên cứu. Tập OOS vẫn niêm phong.
Kết quả không xác nhận hiệu quả trên tài khoản giấy hay tài khoản thực.</p>
<p>Mỗi lần khớp dùng VWAP của phút hoàn tất tiếp theo. Mức phí giả định là 0,05% mỗi chiều.
Trượt giá bất lợi là 0,01% mỗi chiều và tăng lên 0,03% khi kiểm tra độ nhạy. Mức phí thực tế
còn phụ thuộc bậc phí của tài khoản. Funding lịch sử được hạch toán vào đúng thời điểm
thanh toán. Tín hiệu không nhận khoản thanh toán được cung cấp sau thời điểm dự báo.</p>
<figure><img src="equity.png"
alt="Đồ thị vốn BTCUSDT theo mô hình, chân trời và cấu hình rủi ro"></figure>
</header>
<section><h2>Toàn bộ 27 phương án</h2>
<p>Tài khoản giữ nguyên vốn và vị thế qua các fold. Kịch bản trượt giá cao tính lại cả
quyết định và lệnh khớp. Lãi/lỗ, phí, funding và vòng quay tính bằng USDT.</p>{outcomes}</section>
<section><h2>Đối chứng</h2>{refs}
<p>Đối chứng mua và giữ mở vị thế với tỷ trọng 1×. Khi biến động vốn hoặc funding đẩy
tỷ trọng vượt 1×, cơ chế an toàn chỉ giảm vị thế. Bảng đếm cả các lần giảm này.</p>
<h3>Cùng dự báo, quy mô vào vị thế cố định 25%</h3>
<p>Đối chứng lấy dấu từ quyết định của V2 trên trạng thái tài khoản riêng. Khi mở hoặc đảo
vị thế, mục tiêu là 25% vốn tại lúc khớp. Khi quyết định vẫn cùng chiều, vị thế giữ nguyên số
BTC. Đóng tự nguyện, dừng do sụt giảm, đóng khi tín hiệu quá hạn và giới hạn 1× đều
đi qua cùng cơ chế khớp và hạch toán. Quy mô V2 được tối ưu liên tục theo dự báo và rủi ro.</p>
{fixed}
<h3>Báo cáo h5 cố định trước đây</h3>
<p>Báo cáo cũ dùng mô hình và ngưỡng điểm khác, với vị thế đóng ở ranh giới fold.
Nhóm đối chứng 25% phía trên ghép cùng dự báo và cùng quy trình khớp lệnh để đối chiếu quy mô.</p>
{previous}</section>
<section><h2>Theo fold và theo tháng</h2>
<p>Fold 9 chỉ tính đến {ending}. Kỳ liên tục đo thay đổi vốn đánh dấu theo thị trường,
kể cả khi vị thế còn mở. Kỳ tháng khởi tạo lại 1.000 USDT bắt đầu từ tiền mặt.</p>
{_details(results)}</section>
<section><h2>Kiểm tra dự báo</h2><details><summary>81 dòng mô hình × chân trời × fold</summary>
<p>Chỉ đánh giá các dự báo đủ điều kiện với kết quả đã đến hạn trước khi kỳ đánh giá kết thúc.
P10–P90 là độ phủ quan sát được của khoảng dự báo LightGBM. 1 bp bằng 0,01 điểm phần trăm.</p>
{_forecast_diagnostics(results)}</details>
<p>Dữ liệu huấn luyện lấy mẫu 5 phút theo UTC. Khâu hiệu chỉnh dùng đuôi huấn luyện 14 ngày.
Các đặc trưng được chọn trước, và nhãn tương lai không tham gia huấn luyện hay quyết định cho fold
đang chấm. Dự báo chạy mỗi phút có hàng đặc trưng nguồn trong cửa sổ kiểm định.</p></section>
<section><h2>Dữ liệu và đối soát</h2>
<p>{results["execution"]["observed_bars"]:,} VWAP phút, thiếu {results["execution"]["missing_bars"]}
phút. Có {results["execution"]["funding_rows_in_financial_window"]} lần thanh toán funding
trong kỳ tài chính. Tệp kiểm toán có {checks} trường hợp V2 hoạt động đại diện, đối chứng mua
và giữ, thời gian nhận bản ghi funding và phép đối soát độc lập về vốn.</p>
<p>Mô phỏng dùng BTC phân số và giá khớp đại diện từ dữ liệu phút. Hàng chờ lệnh, khớp một phần,
quy mô lệnh tối thiểu và thanh lý trên sàn chưa được mô hình hóa.</p>
<p><a href="results.json">Toàn bộ kết quả JSON</a>
· <a href="period-metrics.csv">Kỳ tháng/fold CSV</a>
· <a href="audit-traces.json">Dấu vết kiểm toán JSON</a>
· <a href="equity.png">Biểu đồ PNG</a></p></section>
</main></html>"""


def publish(output: Path, results: dict[str, Any], audit: dict[str, Any]) -> None:
    output.mkdir(parents=True, exist_ok=True)
    write_json(output / "results.json", results)
    write_json(output / "audit-traces.json", audit)
    _period_csv(results, output / "period-metrics.csv")
    _chart(results, output / "equity.png")
    (output / "report.html").write_text(_html(results, audit), encoding="utf-8")
