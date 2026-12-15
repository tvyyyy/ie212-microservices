"""Generate upgraded 300-DPI Vietnamese figures and system diagrams for the UIT Word report.

Writes exclusively to docs/assets/figures_vi/ (never modifies protected reports/figures/).
"""
from __future__ import annotations

import csv
from pathlib import Path

import duckdb
import matplotlib
import numpy as np
from matplotlib.figure import Figure
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch
from PIL import Image, ImageDraw, ImageFont

matplotlib.use("Agg")

ROOT = Path(__file__).resolve().parents[1]
FIG_SRC = ROOT / "reports/figures"
TABLES = ROOT / "reports/tables"
ART = ROOT / "artifacts/full12h"
OUT = ROOT / "docs/assets/figures_vi"

NAVY = "#1B365D"
TEAL = "#0E7490"
ORANGE = "#C85A17"
GREEN = "#15803D"
CRIMSON = "#B91C1C"
SLATE = "#475569"
BORDER = "#CBD5E1"
BG_BLUE = "#EFF6FF"
BG_TEAL = "#ECFEFF"
BG_AMBER = "#FFFBEB"
BG_GREEN = "#F0FDF4"
BG_GRAY = "#F8FAFC"


def _vn(val: float, dec: int = 2) -> str:
    s = f"{val:,.{dec}f}"
    return s.replace(",", "_").replace(".", ",").replace("_", ".")


def _save(fig: Figure, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=300, bbox_inches="tight", facecolor="white")
    return path


def _box(ax, x, y, w, h, title, body, fill, edge, title_color=NAVY, title_sz=8.8, body_sz=7.4, ls="-"):
    patch = FancyBboxPatch(
        (x, y), w, h,
        boxstyle="round,pad=0.004,rounding_size=0.014",
        facecolor=fill, edgecolor=edge, linewidth=1.35, linestyle=ls, zorder=3,
    )
    ax.add_patch(patch)
    ax.text(x + w / 2, y + h * 0.77, title, ha="center", va="center",
            fontsize=title_sz, fontweight="bold", color=title_color, zorder=4)
    ax.text(x + w / 2, y + h * 0.34, body, ha="center", va="center",
            fontsize=body_sz, color="#1E293B", linespacing=1.30, zorder=4)


def _arrow(ax, p0, p1, color=SLATE, ls="-", rad=0.0):
    arr = FancyArrowPatch(
        p0, p1,
        connectionstyle=f"arc3,rad={rad}",
        arrowstyle="-|>,head_width=3.6,head_length=5.8",
        linewidth=1.35, linestyle=ls, color=color, zorder=5,
        shrinkA=2, shrinkB=2,
    )
    ax.add_patch(arr)


def render_fig4_1_architecture() -> Path:
    """Modern left-to-right Hybrid Data Lakehouse architecture diagram (single-host 15.39 GiB RAM)."""
    fig = Figure(figsize=(12.0, 5.4), dpi=300)
    ax = fig.add_subplot(111)
    ax.set_xlim(0.0, 1.0)
    ax.set_ylim(0.0, 1.0)
    ax.axis("off")

    ax.text(
        0.50, 0.968,
        "Kiến trúc hệ thống Hybrid Data Lakehouse trên một nút đơn (AMD Ryzen 7 5700U · 15,39 GiB RAM)",
        ha="center", va="center", fontsize=11.0, fontweight="bold", color=NAVY,
    )

    cols = [
        (0.012, 0.210, "1. NGUỒN DỮ LIỆU (12 GIỜ)", "#E0F2FE", TEAL),
        (0.256, 0.242, "2. LƯU TRỮ LAKEHOUSE", "#E8EFF7", NAVY),
        (0.532, 0.222, "3. XỬ LÝ & PHÂN TÍCH", "#FEF3C7", ORANGE),
        (0.788, 0.200, "4. KẾT QUẢ & DEMO", "#DCFCE7", GREEN),
    ]
    for x, w, title, hdr_fill, edge in cols:
        bg = FancyBboxPatch(
            (x, 0.048), w, 0.885,
            boxstyle="round,pad=0.004,rounding_size=0.014",
            facecolor="#FAFCFF", edgecolor=BORDER, linewidth=1.1, zorder=1,
        )
        ax.add_patch(bg)
        hdr = FancyBboxPatch(
            (x + 0.006, 0.865), w - 0.012, 0.058,
            boxstyle="round,pad=0.003,rounding_size=0.010",
            facecolor=hdr_fill, edgecolor=edge, linewidth=1.2, zorder=2,
        )
        ax.add_patch(hdr)
        ax.text(x + w / 2, 0.894, title, ha="center", va="center",
                fontsize=8.2, fontweight="bold", color=edge, zorder=3)

    # Column 1: Sources
    _box(ax, 0.022, 0.49, 0.190, 0.32,
         "Alibaba OSS Telemetry",
         "38 tệp nén · 35,89 GiB\n• Node (30 s)\n• MSResource (30 s)\n• MSRTQps (60 s · 380,8M dòng)",
         BG_TEAL, TEAL, TEAL, title_sz=8.4, body_sz=7.1)
    _box(ax, 0.022, 0.10, 0.190, 0.32,
         "CASPER Shuffled v2021",
         "200 / 1.999 phân vùng\nseed = 1217 (~0,5% tải thực)\n• 99,72M dòng lời gọi thô\n• 2,08M trace · 0 cắt vùng",
         BG_TEAL, TEAL, TEAL, title_sz=8.4, body_sz=7.1)

    # Column 2: Bronze -> Silver -> Gold
    _box(ax, 0.267, 0.635, 0.220, 0.195,
         "Bronze (Bất biến)",
         "Parquet nén ZSTD · 238 tệp\nKiểm kê SHA-256 · Giữ nguyên gốc",
         BG_BLUE, NAVY, NAVY, title_sz=8.4, body_sz=7.1)
    _box(ax, 0.267, 0.355, 0.220, 0.225,
         "Silver (Chuẩn hóa & Kiểm toán)",
         "Iceberg REST + MinIO (mẫu 10p, 8 bảng)\nParquet 12h: 70,37M lời gọi chính tắc\nGom 30s→60s · Tách nhóm mơ hồ",
         BG_BLUE, NAVY, NAVY, title_sz=8.1, body_sz=6.9)
    _box(ax, 0.267, 0.085, 0.220, 0.215,
         "Gold (Bảng phân tích)",
         "Cạnh dịch vụ (35.259 dòng)\nChuỗi phút & nhãn t+1 (627.414 mẫu)\nMa trận 5 bậc A → C (76 biến)",
         BG_BLUE, NAVY, NAVY, title_sz=8.4, body_sz=7.0)

    _arrow(ax, (0.377, 0.630), (0.377, 0.585), NAVY)
    _arrow(ax, (0.377, 0.350), (0.377, 0.305), NAVY)

    # Column 3: Compute & Analytics Engines
    _box(ax, 0.543, 0.615, 0.200, 0.215,
         "Phân tích đồ thị (RQ1)",
         "NetworKit 11.3 · SciPy\nPageRank, Betweenness, K-core\nMLE Burr XII rời rạc (99%)",
         BG_AMBER, ORANGE, ORANGE, title_sz=8.3, body_sz=7.0)
    _box(ax, 0.543, 0.350, 0.200, 0.215,
         "Dự báo nhân quả (RQ2)",
         "LightGBM · Scikit-learn\nThang A → C · Common Cohort\nWilcoxon–Holm · Bootstrap 15p",
         BG_AMBER, ORANGE, ORANGE, title_sz=8.3, body_sz=7.0)
    _box(ax, 0.543, 0.085, 0.200, 0.215,
         "Kiểm chuẩn cô lập (RQ3)",
         "PySpark 4.1.4 · DuckDB 2.0.1\nPandas 2.3.3 · Trần 6 GiB/worker\nQuy mô 10–100% · Lõi 1–8",
         BG_AMBER, ORANGE, ORANGE, title_sz=8.3, body_sz=7.0)

    # Column 4: Outputs & Demo
    _box(ax, 0.799, 0.615, 0.178, 0.215,
         "Kết quả RQ1",
         "12.647 đỉnh · Gini 0,9690\nĐối chiếu 1.047 dịch vụ\nSo sánh Luo & 3 nghiên cứu",
         BG_GREEN, GREEN, GREEN, title_sz=8.3, body_sz=7.0)
    _box(ax, 0.799, 0.350, 0.178, 0.215,
         "Kết quả RQ2 & P95",
         "14 cấu hình (MAE 4,32 ms)\n68 siêu dịch vụ P95\nKiểm định cặp không rò rỉ",
         BG_GREEN, GREEN, GREEN, title_sz=8.3, body_sz=7.0)
    _box(ax, 0.799, 0.085, 0.178, 0.215,
         "Kết quả RQ3 & Demo",
         "52 cấu hình · 12/12 tương đương\nDashboard Streamlit 4 tab\nChạy ngoại tuyến trên 8 GB RAM",
         BG_GREEN, GREEN, GREEN, title_sz=8.2, body_sz=6.9)

    # Clean left-to-right arrows strictly in the inter-column gutters
    _arrow(ax, (0.216, 0.68), (0.262, 0.74), TEAL)
    _arrow(ax, (0.216, 0.30), (0.262, 0.69), TEAL)
    _arrow(ax, (0.491, 0.24), (0.539, 0.71), NAVY)
    _arrow(ax, (0.491, 0.20), (0.539, 0.45), NAVY)
    _arrow(ax, (0.491, 0.45), (0.539, 0.23), NAVY, ls="--")
    _arrow(ax, (0.491, 0.16), (0.539, 0.16), NAVY)

    _arrow(ax, (0.747, 0.72), (0.794, 0.72), ORANGE)
    _arrow(ax, (0.747, 0.455), (0.794, 0.455), ORANGE)
    _arrow(ax, (0.747, 0.19), (0.794, 0.19), ORANGE)

    ax.text(
        0.50, 0.018,
        "Lưu ý: Đường nét liền là luồng sản xuất 12 giờ trên Parquet ZSTD; đường nét đứt là nhánh nạp dữ liệu Bronze/Silver vào kiểm chuẩn RQ3.",
        ha="center", va="center", fontsize=7.6, style="italic", color=SLATE,
    )
    return _save(fig, OUT / "fig4_1_system_architecture.png")


def render_fig4_2_rq2_pipeline() -> Path:
    """Dedicated RQ2 Causal Forecasting Pipeline: 12h timeline + Common Cohort funnel + 5-rung ladder."""
    fig = Figure(figsize=(12.0, 5.8), dpi=300)
    ax = fig.add_subplot(111)
    ax.set_xlim(0.0, 1.0)
    ax.set_ylim(0.0, 1.0)
    ax.axis("off")

    ax.text(
        0.50, 0.968,
        "Quy trình dự báo độ trễ nhân quả RQ2: Chia theo thời gian, Phễu Common Cohort và Thang 5 bậc đặc trưng",
        ha="center", va="center", fontsize=10.6, fontweight="bold", color=NAVY,
    )

    ax.text(0.015, 0.905, "(a) Phân chia theo trục thời gian (cửa sổ 12 giờ · 721 mốc phút, không xáo trộn ngẫu nhiên)",
            ha="left", va="center", fontsize=8.8, fontweight="bold", color=NAVY)

    segs = [
        (0.015, 0.195, "Khởi động (Warm-up)\n180 phút đầu (0–180p)\nLoại khỏi đánh giá", "#E2E8F0", SLATE),
        (0.222, 0.348, "Tập Huấn luyện (Train · 70%)\n505 phút · 378.492 dòng (1.201 DV)\nCập nhật đồ thị tiền-t mỗi 60 phút", "#DBEAFE", NAVY),
        (0.582, 0.196, "Validation (15%)\n108 phút · 125.296 dòng\nChọn tham số & P95", "#FEF3C7", ORANGE),
        (0.790, 0.195, "Kiểm thử (Test · 15%)\n108 mốc / 107p có nhãn\n123.626 dòng · 1.187 DV", "#DCFCE7", GREEN),
    ]
    for x, w, text, fill, edge in segs:
        p = FancyBboxPatch((x, 0.745), w, 0.135, boxstyle="round,pad=0.004,rounding_size=0.012",
                           facecolor=fill, edgecolor=edge, linewidth=1.35, zorder=3)
        ax.add_patch(p)
        ax.text(x + w / 2, 0.812, text, ha="center", va="center",
                fontsize=7.3, fontweight="bold" if edge != SLATE else "normal", color="#0F172A", linespacing=1.28, zorder=4)

    # Bottom-left: Common Cohort Funnel
    ax.text(0.015, 0.690, "(b) Phễu lọc đồng nhất tập mẫu (Common Cohort)",
            ha="left", va="center", fontsize=8.8, fontweight="bold", color=NAVY)
    funnel = [
        (0.015, 0.585, 0.420, "1. Lưới dịch vụ–phút ban đầu: 939.463 dòng (1.303 DV)", "#EFF6FF", NAVY),
        (0.030, 0.470, 0.390, "2. Có nhãn hợp lệ y(s, t+1): 841.215 dòng (1.213 DV)", "#E0F2FE", TEAL),
        (0.045, 0.355, 0.360, "3. Sau loại 180 phút khởi động: 630.602 dòng (1.206 DV)", "#FEF9C3", ORANGE),
        (0.060, 0.240, 0.330, "4. Đủ đặc trưng A → C: 627.414 dòng (1.203 DV)", "#DCFCE7", GREEN),
    ]
    for i, (x, y, w, label, fill, edge) in enumerate(funnel):
        p = FancyBboxPatch((x, y), w, 0.080, boxstyle="round,pad=0.004,rounding_size=0.012",
                           facecolor=fill, edgecolor=edge, linewidth=1.3, zorder=3)
        ax.add_patch(p)
        ax.text(x + w / 2, y + 0.040, label, ha="center", va="center",
                fontsize=7.3, fontweight="bold", color="#0F172A", zorder=4)
        if i < len(funnel) - 1:
            _arrow(ax, (0.225, y - 0.004), (0.225, funnel[i + 1][1] + 0.084), SLATE)

    _box(ax, 0.015, 0.045, 0.420, 0.155,
         "Kiểm soát chống rò rỉ & Đối sánh công bằng",
         "• 14 cấu hình cùng dự báo trên 123.626 khóa Test\n• Tổng 1.730.764 dự báo · 11.133 phút đột biến\n  (ngưỡng Val-P95 = 9,01% tập Test)",
         BG_GRAY, SLATE, NAVY, title_sz=7.9, body_sz=6.9)

    # Bottom-right: 5-Rung Nested Feature Ladder + Models & Tests
    ax.text(0.468, 0.690, "(c) Thang đặc trưng lồng nhau 5 bậc (A ⊂ A_id ⊂ B ⊂ B_dynamic ⊂ C)",
            ha="left", va="center", fontsize=8.8, fontweight="bold", color=NAVY)

    rungs = [
        ("Bậc A (47 biến)", "Lịch sử nội tại: độ trễ, MCR, CPU/RAM, lag 1–15p, rolling 5/15/30p", BG_BLUE, NAVY),
        ("Bậc A_id (52 biến)", "+ Mã định danh dịch vụ & 4 thống kê tiên nghiệm trên tập Train", BG_TEAL, TEAL),
        ("Bậc B (60 biến)", "+ 8 chỉ số trung tâm NetworKit trên đồ thị tiền-t (10 snapshot 60p)", "#EDE9FE", "#6D28D9"),
        ("Bậc B_dynamic (67 biến)", "+ Lan truyền tải thượng nguồn & độ trễ hạ nguồn 1-hop tại phút t", BG_AMBER, ORANGE),
        ("Bậc C (76 biến)", "+ Tải máy chủ & tranh chấp đồng trú của container dịch vụ khác", BG_GREEN, GREEN),
    ]
    for idx, (rtitle, rbody, fill, edge) in enumerate(rungs):
        y = 0.585 - idx * 0.102
        p = FancyBboxPatch((0.468, y), 0.517, 0.078, boxstyle="round,pad=0.004,rounding_size=0.011",
                           facecolor=fill, edgecolor=edge, linewidth=1.3, zorder=3)
        ax.add_patch(p)
        ax.text(0.480, y + 0.055, rtitle, ha="left", va="center", fontsize=7.8, fontweight="bold", color=edge, zorder=4)
        ax.text(0.480, y + 0.022, rbody, ha="left", va="center", fontsize=7.0, color="#1E293B", zorder=4)
        if idx < len(rungs) - 1:
            _arrow(ax, (0.726, y - 0.004), (0.726, y - 0.022), edge)

    _box(ax, 0.468, 0.045, 0.517, 0.108,
         "Huấn luyện & Kiểm định thống kê",
         "Baseline (Persistence, MA-5/15/30p) · Ridge & LightGBM (log1p, L₁)\nKiểm định cặp Wilcoxon–Holm (1.187 DV) · Moving-Block Bootstrap 15p",
         BG_GRAY, NAVY, NAVY, title_sz=7.9, body_sz=6.9)

    return _save(fig, OUT / "fig4_2_rq2_pipeline.png")


def localize_luo_3a_3b() -> tuple[Path, Path]:
    """Localize luo_fig3a and luo_fig3b to 100% Vietnamese INCLUDING legend boxes without touching curve pixels."""
    OUT.mkdir(parents=True, exist_ok=True)
    font_title = ImageFont.truetype("arial.ttf", 22)
    font_axis = ImageFont.truetype("arial.ttf", 21)
    font_leg = ImageFont.truetype("arial.ttf", 15)

    # 1. luo_fig3a (850x608)
    src3a = FIG_SRC / "luo_fig3a_callgraph_size_burr_fit.png"
    im = Image.open(src3a).convert("RGB")
    d = ImageDraw.Draw(im)
    d.rectangle((0, 0, im.width, 39), "white")
    d.text((465, 21), "Phân phối tích lũy kích thước đồ thị lời gọi", font=font_title, anchor="mm", fill="#1B365D")
    d.rectangle((180, 567, 845, im.height), "white")
    d.text((480, 583), "Số dịch vụ phân biệt trong mỗi trace (K)", font=font_axis, anchor="mm", fill="#1E293B")
    strip = Image.new("RGB", (410, 39), "white")
    ImageDraw.Draw(strip).text((205, 19), "Xác suất tích lũy (CDF)", font=font_axis, anchor="mm", fill="#1E293B")
    im.paste(strip.transpose(Image.Transpose.ROTATE_90), (0, 80))
    # Exact measured legend text box x=[532..823], y=[443..514], keeping legend border & color swatches intact
    d.rectangle((532, 443, 823, 514), "white")
    d.text((536, 452), "CDF thực nghiệm", font=font_leg, anchor="lm", fill="#1E293B")
    d.text((536, 477), "Burr XII (c=3,94; k=0,28; λ=3,79)", font=font_leg, anchor="lm", fill="#1E293B")
    d.text((536, 502), "LogNormal rời rạc", font=font_leg, anchor="lm", fill="#1E293B")
    p3a = OUT / src3a.name
    im.save(p3a, dpi=(300, 300))

    # 2. luo_fig3b (856x608)
    src3b = FIG_SRC / "luo_fig3b_callgraph_depth_cdf.png"
    im2 = Image.open(src3b).convert("RGB")
    d2 = ImageDraw.Draw(im2)
    d2.rectangle((0, 0, im2.width, 39), "white")
    d2.text((465, 21), "Phân phối độ sâu và tỷ lệ tích lũy", font=font_title, anchor="mm", fill="#1B365D")
    d2.rectangle((180, 567, 850, im2.height), "white")
    d2.text((480, 583), "Độ sâu chuỗi lời gọi (số tầng)", font=font_axis, anchor="mm", fill="#1E293B")
    strip2 = Image.new("RGB", (410, 39), "white")
    ImageDraw.Draw(strip2).text((205, 19), "Tỷ lệ (%)", font=font_axis, anchor="mm", fill="#1E293B")
    im2.paste(strip2.transpose(Image.Transpose.ROTATE_90), (0, 80))
    # Exact measured legend text box x=[707..828], y=[273..295]
    d2.rectangle((707, 273, 828, 295), "white")
    d2.text((712, 283), "Tích lũy (%)", font=font_leg, anchor="lm", fill="#1E293B")
    p3b = OUT / src3b.name
    im2.save(p3b, dpi=(300, 300))
    return p3a, p3b


def render_fig5_4_degree_dual() -> Path:
    """2-panel Figure 5.4: (a) 4-curve localized CDF + (b) log-log CCDF from 12,647 aggregate services."""
    src4 = FIG_SRC / "luo_fig4_degree_4curves.png"
    im = Image.open(src4).convert("RGB")
    d = ImageDraw.Draw(im)
    font_title = ImageFont.truetype("arial.ttf", 22)
    font_axis = ImageFont.truetype("arial.ttf", 21)
    font_leg = ImageFont.truetype("arial.ttf", 15)
    d.rectangle((0, 0, im.width, 39), "white")
    d.text((465, 21), "(a) CDF 4 đường (thang tuyến tính)", font=font_title, anchor="mm", fill="#1B365D")
    d.rectangle((180, 567, 845, im.height), "white")
    d.text((480, 583), "Bậc vào hoặc bậc ra", font=font_axis, anchor="mm", fill="#1E293B")
    strip = Image.new("RGB", (410, 39), "white")
    ImageDraw.Draw(strip).text((205, 19), "Xác suất tích lũy (CDF)", font=font_axis, anchor="mm", fill="#1E293B")
    im.paste(strip.transpose(Image.Transpose.ROTATE_90), (0, 80))
    # Exact measured legend text box x=[563..823], y=[418..515]
    d.rectangle((563, 418, 823, 515), "white")
    for ymid, txt in zip([428, 454, 479, 505], [
        "Bậc ra (đồ thị gộp)",
        "Bậc vào (đồ thị gộp)",
        "Bậc ra (từng trace)",
        "Bậc vào (từng trace)",
    ]):
        d.text((568, ymid), txt, font=font_leg, anchor="lm", fill="#1E293B")

    # Compute exact aggregate CCDF from rq1_service_centrality.csv (12,647 nodes)
    in_deg, out_deg = [], []
    with (TABLES / "rq1_service_centrality.csv").open(encoding="utf-8-sig", newline="") as fh:
        for r in csv.DictReader(fh):
            in_deg.append(int(r["in_degree"]))
            out_deg.append(int(r["out_degree"]))
    in_arr = np.asarray(in_deg, dtype=int)
    out_arr = np.asarray(out_deg, dtype=int)

    def ccdf_pos(arr: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        n = len(arr)
        pos = np.sort(arr[arr > 0])
        xs, counts = np.unique(pos, return_counts=True)
        # P(X >= x) over all 12,647 services
        surv = np.cumsum(counts[::-1])[::-1] / n
        return xs, surv

    x_in, y_in = ccdf_pos(in_arr)
    x_out, y_out = ccdf_pos(out_arr)

    # Render panel (b) at matching height
    fig = Figure(figsize=(11.2, 4.5), dpi=300)
    ax1 = fig.add_subplot(121)
    ax1.imshow(im)
    ax1.axis("off")

    ax2 = fig.add_subplot(122)
    ax2.step(x_in, y_in, where="post", color=ORANGE, linewidth=2.0, linestyle="-",
             label=f"Bậc vào đồ thị gộp (tối đa {in_arr.max()})")
    ax2.step(x_out, y_out, where="post", color=NAVY, linewidth=2.0, linestyle="--",
             label=f"Bậc ra đồ thị gộp (tối đa {out_arr.max()})")
    ax2.set_xscale("log")
    ax2.set_yscale("log")
    ax2.set_xlabel("Bậc vào hoặc bậc ra dương (thang log)", fontsize=9.6, color="#1E293B")
    ax2.set_ylabel("Xác suất đuôi P(X ≥ x) (thang log)", fontsize=9.6, color="#1E293B")
    ax2.set_title("(b) CCDF thang log–log trên đồ thị gộp (12.647 dịch vụ)", fontsize=9.8, fontweight="bold", color=NAVY)
    ax2.grid(True, which="both", linestyle="--", alpha=0.30, color="#94A3B8")
    ax2.legend(loc="lower left", fontsize=8.4, frameon=True, facecolor="white")
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)

    fig.tight_layout(w_pad=1.6)
    return _save(fig, OUT / "luo_fig4_degree_4curves.png")


def render_fig5_9_ci_trajectory_navy() -> Path:
    """Re-render Figure 5.9 replacing pure black truth line with deep navy #1B365D."""
    level_labels = {"A": "$A$", "A_id": "$A_{\\mathrm{id}}$", "B": "$B$", "B_dynamic": "$B_{\\mathrm{dyn}}$", "C": "$C$"}
    with (TABLES / "rq2_ablation_tests.csv").open(encoding="utf-8-sig", newline="") as fh:
        tests = [r for r in csv.DictReader(fh) if r["model_name"] == "lightgbm"]
    pair_order = [("A", "A_id"), ("A_id", "B"), ("A", "B"), ("B", "B_dynamic"), ("B_dynamic", "C"), ("A", "C")]
    pair_map = {(r["base_set"], r["extended_set"]): r for r in tests}
    ordered = [pair_map[k] for k in pair_order]

    fig = Figure(figsize=(10.4, 4.15), dpi=300)
    ax1 = fig.add_subplot(121)
    ax2 = fig.add_subplot(122)

    ys = np.arange(len(ordered))[::-1]
    for y, r in zip(ys, ordered):
        d = float(r["pooled_delta_mae"])
        lo = float(r["boot_ci95_low"])
        hi = float(r["boot_ci95_high"])
        color = GREEN if lo > 0 else (CRIMSON if hi < 0 else SLATE)
        ax1.errorbar(d, y, xerr=[[d - lo], [hi - d]], fmt="o", color=color, ecolor=color, elinewidth=2.0, capsize=4, markersize=6)
        sign = "+" if d > 0 else ""
        ax1.text(hi + 0.008, y, f"{sign}{_vn(d, 4)}", va="center", ha="left", fontsize=8.6, color=color, fontweight="bold")

    ax1.axvline(0.0, color=SLATE, linestyle="--", linewidth=1.2)
    ax1.set_yticks(ys)
    ax1.set_yticklabels([f"{level_labels[r['base_set']]} → {level_labels[r['extended_set']]}" for r in ordered], fontsize=9.0)
    ax1.set_xlim(-0.215, 0.145)
    ax1.set_xlabel("ΔMAE gộp = MAE(gốc) − MAE(mở rộng) (ms)\n(dương = cấu hình mở rộng tốt hơn)", fontsize=9.1)
    ax1.set_title("(a) Khoảng tin cậy 95% Block Bootstrap 15p (LightGBM)", fontsize=9.8, fontweight="bold", color=NAVY)
    ax1.grid(True, axis="x", linestyle="--", alpha=0.32)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)

    svc = "bf82a41c72a583993fb28c43234b0ef6fd3bc48673c378b82a7940db5b9f8a12"
    con = duckdb.connect()
    pq = str(ART / "models/predictions_test_only.parquet")
    df = con.execute(
        """
        SELECT target_minute, model_name, feature_set, y_true, y_pred
        FROM read_parquet(?)
        WHERE service_id = ?
          AND ((model_name = 'persistence') OR (model_name = 'lightgbm' AND feature_set IN ('A', 'C')))
        ORDER BY target_minute
        """,
        [pq, svc],
    ).fetchdf()
    con.close()

    t0 = df["target_minute"].min()
    df["rel_min"] = (df["target_minute"] - t0) / 60000.0
    truth = df[df["model_name"] == "persistence"].sort_values("rel_min")
    lgb_a = df[(df["model_name"] == "lightgbm") & (df["feature_set"] == "A")].sort_values("rel_min")
    lgb_c = df[(df["model_name"] == "lightgbm") & (df["feature_set"] == "C")].sort_values("rel_min")

    ax2.plot(truth["rel_min"], truth["y_true"], color=NAVY, linewidth=1.65, label="Độ trễ thực tế y(s, t+1)")
    ax2.plot(truth["rel_min"], truth["y_pred"], color=ORANGE, linestyle="--", linewidth=1.25, alpha=0.88, label="Persistence")
    ax2.plot(lgb_a["rel_min"], lgb_a["y_pred"], color=GREEN, linewidth=1.45, label="Global LightGBM bậc A")
    ax2.plot(lgb_c["rel_min"], lgb_c["y_pred"], color=TEAL, linestyle=":", linewidth=1.65, label="Global LightGBM bậc C")
    ax2.set_xlabel("Số phút kể từ mốc kiểm thử đầu tiên có nhãn của dịch vụ", fontsize=9.1)
    ax2.set_ylabel("Độ trễ RPC trung bình (ms)", fontsize=9.3)
    ax2.set_title("(b) Quỹ đạo dự báo trên một dịch vụ đại diện", fontsize=9.8, fontweight="bold", color=NAVY)
    ax2.legend(loc="upper right", fontsize=8.3, frameon=True)
    ax2.grid(True, linestyle="--", alpha=0.32)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)

    fig.tight_layout()
    return _save(fig, OUT / "rq2_ablation_ci_and_trajectory.png")


def main() -> None:
    p1 = render_fig4_1_architecture()
    p2 = render_fig4_2_rq2_pipeline()
    p3a, p3b = localize_luo_3a_3b()
    p4 = render_fig5_4_degree_dual()
    p5 = render_fig5_9_ci_trajectory_navy()
    for p in (p1, p2, p3a, p3b, p4, p5):
        print("OK:", p.relative_to(ROOT), p.stat().st_size, "bytes")


if __name__ == "__main__":
    main()
