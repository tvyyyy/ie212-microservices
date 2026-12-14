"""Render Vietnamese 300 DPI publication figures for the IE212 IEEE report.

Usage:
    # Local machine (10 figures from committed CSVs/JSONs + predictions_test_only.parquet):
    python scripts/render_vi_figures.py --mode local

    # Vy's machine (remaining 4 figures requiring full12h gold parquets & feature_importances.csv):
    python scripts/render_vi_figures.py --mode vy-remaining
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import textwrap
from pathlib import Path
from typing import Any

import duckdb
import matplotlib
import numpy as np
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

matplotlib.rcParams["font.family"] = "DejaVu Sans"
matplotlib.rcParams["axes.unicode_minus"] = False

REPO_ROOT = Path(__file__).resolve().parents[1]

NAVY = "#1B365D"
ORANGE = "#C85A17"
TEAL = "#0D7377"
GREEN = "#2E7D32"
PURPLE = "#6A1B9A"
SLATE = "#475569"
CRIMSON = "#B71C1C"
GRID_ALPHA = 0.32


def _save(fig: Figure, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    FigureCanvasAgg(fig)
    fig.savefig(path, dpi=300, bbox_inches="tight", facecolor="white")
    return path


def _draw_box(
    ax: Any,
    x: float,
    y: float,
    w: float,
    h: float,
    title: str,
    subtitle: str,
    *,
    facecolor: str,
    edgecolor: str,
) -> None:
    outer = FancyBboxPatch(
        (x, y),
        w,
        h,
        boxstyle="round,pad=0.012,rounding_size=0.018",
        facecolor="#FFFFFF",
        edgecolor=edgecolor,
        linewidth=1.9,
        zorder=2,
    )
    ax.add_patch(outer)
    header_h = min(0.058, h * 0.36)
    header = FancyBboxPatch(
        (x, y + h - header_h),
        w,
        header_h,
        boxstyle="round,pad=0.012,rounding_size=0.014",
        facecolor=facecolor,
        edgecolor=edgecolor,
        linewidth=1.4,
        zorder=3,
    )
    ax.add_patch(header)
    ax.text(
        x + w / 2.0,
        y + h - header_h / 2.0,
        title,
        ha="center",
        va="center",
        fontsize=9.8,
        fontweight="bold",
        color="#FFFFFF",
        zorder=4,
    )
    ax.text(
        x + w / 2.0,
        y + (h - header_h) / 2.0,
        subtitle,
        ha="center",
        va="center",
        fontsize=8.3,
        color="#1A202C",
        linespacing=1.35,
        zorder=4,
    )


def _arrow(ax: Any, start: tuple[float, float], end: tuple[float, float], color: str = "#37474F", ls: str = "-") -> None:
    arr = FancyArrowPatch(
        start,
        end,
        arrowstyle="-|>,head_width=4.8,head_length=7.5",
        linewidth=1.7,
        linestyle=ls,
        color=color,
        zorder=1,
    )
    ax.add_patch(arr)


def render_pipeline_vi(fig_dir: Path) -> Path:
    fig = Figure(figsize=(15.5, 9.2), dpi=300)
    ax = fig.add_axes([0.015, 0.015, 0.97, 0.97])
    ax.set_xlim(0.0, 1.0)
    ax.set_ylim(0.0, 1.0)
    ax.axis("off")

    ax.text(
        0.50,
        0.965,
        "Kiến trúc Single-Host Hybrid Data Lakehouse và Luồng Thực nghiệm IE212",
        ha="center",
        va="center",
        fontsize=14.2,
        fontweight="bold",
        color=NAVY,
    )
    ax.text(
        0.50,
        0.935,
        "Alibaba cluster-trace-microservices-v2021 (12 giờ OSS: 380,77M MSRTQps + 200 phân vùng CASPER: 99,72M -> 70,37M lời gọi chính tắc)",
        ha="center",
        va="center",
        fontsize=9.6,
        color="#455A64",
    )

    _draw_box(
        ax, 0.03, 0.73, 0.28, 0.155,
        "1. Nguồn dữ liệu thực chứng (T02–T06)",
        "OSS Node (30s) & MSResource (30s)\nMSRTQps (60s; 380,77 triệu dòng)\n200 phân vùng CASPER (99,72 triệu dòng thô)",
        facecolor="#37474F", edgecolor="#263238",
    )
    _draw_box(
        ax, 0.36, 0.73, 0.28, 0.155,
        "2. Hạ tầng lưu trữ Lakehouse (T08)",
        "MinIO S3 + Apache Iceberg REST Catalog\n(nghiệm thu 8 bảng Silver mẫu 10p T10)\nZSTD Parquet + truy nguyên SHA-256",
        facecolor="#00695C", edgecolor="#004D40",
    )
    _draw_box(
        ax, 0.69, 0.73, 0.28, 0.155,
        "3. Tầng Bronze (T09)",
        "Tiếp nhận luồng cuốn chiếu (seed = 1217)\nGhi source_row_offset 0-based bất biến\nParquet nén ZSTD + 238 mục bronze_manifest",
        facecolor="#8D6E63", edgecolor="#5D4037",
    )
    _arrow(ax, (0.322, 0.808), (0.348, 0.808))
    _arrow(ax, (0.652, 0.808), (0.678, 0.808))

    _draw_box(
        ax, 0.03, 0.47, 0.30, 0.175,
        "4. Tầng Silver (T10, T13–T16)",
        "T10 (10p): 8 bảng telemetry Iceberg REST\n12h lời gọi: DuckDB + Python/PyArrow\n6 rpctype, ghép 2 phía, cờ HTTP #120 / MQ âm\nXuất 70,37M calls_canonical (ZSTD Parquet)",
        facecolor="#1565C0", edgecolor="#0D47A1",
    )
    _draw_box(
        ax, 0.37, 0.47, 0.31, 0.175,
        "5. Tầng Gold (DuckDB Out-of-Core SQL)",
        "Đọc trực tiếp Bronze OSS + Silver calls_canonical\nGom 30s -> 60s (hệ số nhân dòng 1,0)\nNhãn RT theo trọng số providerRPC_MCR (t+1)\nCạnh đồ thị & đồng trú coloc_other_* (#119)",
        facecolor=ORANGE, edgecolor="#8E3D0B",
    )
    _draw_box(
        ax, 0.72, 0.47, 0.25, 0.175,
        "6. Cổng chống rò rỉ T45a / T45b",
        "Không điền 0 cho nhãn khuyết\nKhông dùng LEAD bắc qua khoảng trống\nCấm node_cpu - sum(container_cpu)\nKhóa đồng nhất Common Cohort (627.414)",
        facecolor="#AD1457", edgecolor="#880E4F",
    )
    _arrow(ax, (0.83, 0.718), (0.18, 0.658), color="#5D4037")
    _arrow(ax, (0.83, 0.718), (0.525, 0.658), color="#5D4037", ls="--")
    _arrow(ax, (0.342, 0.558), (0.358, 0.558))
    _arrow(ax, (0.692, 0.558), (0.708, 0.558))

    _draw_box(
        ax, 0.03, 0.205, 0.29, 0.185,
        "RQ1: Đồ thị lời gọi & Trọng yếu",
        "NetworKit: PageRank (DistributeSinks),\nApprox. Betweenness, K-core, Bậc 4 đường\nKhớp MLE rời rạc Burr XII (cắt đuôi 99%)\nĐộ nhạy stateless_only & đối chiếu T36",
        facecolor=NAVY, edgecolor="#0F2342",
    )
    _draw_box(
        ax, 0.355, 0.205, 0.29, 0.185,
        "RQ2: Dự báo độ trễ nhân quả",
        "Thang 5 bậc: A -> A_id -> B -> B_dyn -> C\nĐồ thị tiền-t mở rộng 60p & cửa sổ RANGE\nPersistence, MA, Ridge, Global LightGBM\nWilcoxon–Holm, Bootstrap 15p & mở rộng T39",
        facecolor=GREEN, edgecolor="#1B5E20",
    )
    _draw_box(
        ax, 0.68, 0.205, 0.29, 0.185,
        "RQ3: Kiểm chuẩn hiệu năng công cụ",
        "PySpark 4.1.4 · DuckDB 2.0.1 · Pandas 2.3.3\n52 cấu hình: 10–100% & quét 1/2/4/8 lõi\nCô lập tiến trình con, RSS 25ms & spill_mb\nCổng tương đương 12/12 PASS (rtol = 1e-6)",
        facecolor=PURPLE, edgecolor="#311B92",
    )
    _arrow(ax, (0.525, 0.456), (0.175, 0.402))
    _arrow(ax, (0.525, 0.456), (0.50, 0.402))
    _arrow(ax, (0.525, 0.456), (0.825, 0.402))

    _draw_box(
        ax, 0.12, 0.035, 0.76, 0.105,
        "7. Sản phẩm nghiệm thu & Khả năng tái lập (T45c PASS · 375 tests passed / 5 skipped)",
        "Báo cáo chuẩn IEEE (docs/main.tex/.pdf)   |   19 bảng CSV/TeX & 14 biểu đồ 300 DPI   |   Dashboard Streamlit 4 tab offline (8 GB RAM)",
        facecolor="#263238", edgecolor="#102027",
    )
    _arrow(ax, (0.175, 0.193), (0.34, 0.152))
    _arrow(ax, (0.50, 0.193), (0.50, 0.152))
    _arrow(ax, (0.825, 0.193), (0.66, 0.152))

    return _save(fig, fig_dir / "pipeline.png")


def render_fig8b_vi(tables_dir: Path, fig_dir: Path) -> Path:
    with (tables_dir / "luo_2021_comparison.csv").open(encoding="utf-8-sig", newline="") as fh:
        rows = list(csv.DictReader(fh))
    raw_str = next(r["ie212_observed"] for r in rows if "Fig. 8b" in r["metric"])
    kv = {}
    for part in raw_str.split(";"):
        if "=" in part:
            k, v = part.rsplit("=", 1)
            kv[k.strip()] = float(v.strip().rstrip("%"))

    ordered = [
        ("IP(S2M)\n(Cache mc)", kv["IP(S2M)"], GREEN),
        ("RPC\n(Đồng bộ)", kv["RPC"], TEAL),
        ("HTTP nội bộ\n(độ sâu ≥ 2)", kv["http_depth_ge_2"], ORANGE),
        ("IP(S2D)\n(CSDL db)", kv["IP(S2D)"], NAVY),
        ("MQ\n(Hàng đợi)", kv["MQ"], PURPLE),
        ("IP(S²)\n(Nội tiến trình)", kv["IP(S^2)"], SLATE),
    ]
    labels = [x[0] for x in ordered]
    vals = [x[1] for x in ordered]
    colors = [x[2] for x in ordered]

    fig = Figure(figsize=(7.2, 4.3), dpi=300)
    ax = fig.add_subplot(111)
    xs = np.arange(len(labels))
    bars = ax.bar(xs, vals, color=colors, width=0.58, alpha=0.92)
    ax.bar_label(bars, fmt="%.2f%%", fontsize=8.5, padding=3, fontweight="bold")
    ax.set_xticks(xs)
    ax.set_xticklabels(labels, fontsize=8.5)
    ax.set_ylim(0.0, 76.0)
    ax.set_ylabel("Tỷ trọng trong tầng nội bộ độ sâu ≥ 2 (%)", fontsize=9.2)
    ax.set_title("Phân rã 6 phương thức giao tiếp ở độ sâu ≥ 2 (đối chiếu Luo Fig. 8b)", fontsize=10.2, fontweight="bold", color=NAVY)
    ax.text(
        0.98, 0.94,
        "Tầng cửa ngõ (độ sâu = 1):\nHTTP = 100,00% (n = 279.747 trace hoàn chỉnh)",
        transform=ax.transAxes, ha="right", va="top", fontsize=8.2,
        bbox={"boxstyle": "round,pad=0.35", "facecolor": "#F4F6F9", "edgecolor": "#94A3B8"},
    )
    ax.grid(True, axis="y", linestyle="--", alpha=GRID_ALPHA)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    fig.tight_layout()
    return _save(fig, fig_dir / "luo_fig8b_comm_breakdown.png")


def render_rq1_t36_vi(artifacts_dir: Path, fig_dir: Path) -> Path:
    data = json.loads((artifacts_dir / "graphs/rq1_centrality_telemetry.json").read_text(encoding="utf-8-sig"))
    tiers = data["tier_summary"]
    tier_map = {
        "top_10pct_pagerank": "Nhóm 10% đầu\nPageRank",
        "middle_40pct_pagerank": "Nhóm 40% giữa\nPageRank",
        "bottom_50pct_pagerank": "Nhóm 50% cuối\nPageRank",
    }
    labels = [f"{tier_map.get(t['tier'], t['tier'])}\n(n = {int(t['service_count'])})" for t in tiers]
    mcrs = [float(t["mean_mcr"]) for t in tiers]
    rts = [float(t["mean_rt_ms"]) for t in tiers]
    med_rts = [float(t["median_rt_ms"]) for t in tiers]

    fig = Figure(figsize=(9.2, 4.1), dpi=300)
    ax1 = fig.add_subplot(121)
    ax2 = fig.add_subplot(122)
    xs = np.arange(len(tiers))

    b1 = ax1.bar(xs, mcrs, color=NAVY, alpha=0.90, width=0.52)
    ax1.bar_label(b1, labels=[f"{v:,.0f}".replace(",", ".") for v in mcrs], fontsize=8.3, padding=3, fontweight="bold")
    ax1.set_xticks(xs)
    ax1.set_xticklabels(labels, fontsize=8.4)
    ax1.set_ylim(0, max(mcrs) * 1.18)
    ax1.set_ylabel("Lưu lượng RPC trung bình (lời gọi/giây)", fontsize=9)
    ax1.set_title("(a) Lưu lượng RPC theo phân tầng PageRank", fontsize=9.8, fontweight="bold", color=NAVY)
    ax1.grid(True, axis="y", linestyle="--", alpha=GRID_ALPHA)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)

    w = 0.34
    b2a = ax2.bar(xs - w / 2, rts, width=w, color=ORANGE, alpha=0.90, label="Độ trễ trung bình")
    b2b = ax2.bar(xs + w / 2, med_rts, width=w, color=TEAL, alpha=0.90, label="Độ trễ trung vị")
    ax2.bar_label(b2a, fmt="%.1f", fontsize=8.0, padding=2)
    ax2.bar_label(b2b, fmt="%.1f", fontsize=8.0, padding=2)
    ax2.set_xticks(xs)
    ax2.set_xticklabels(labels, fontsize=8.4)
    ax2.set_ylim(0, max(rts) * 1.25)
    ax2.set_ylabel("Độ trễ RPC cấp dịch vụ–phút (ms)", fontsize=9)
    ax2.set_title("(b) Độ trễ RPC trung bình và trung vị theo phân tầng", fontsize=9.8, fontweight="bold", color=NAVY)
    ax2.legend(loc="upper left", fontsize=8.2, frameon=True)
    ax2.grid(True, axis="y", linestyle="--", alpha=GRID_ALPHA)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)

    fig.suptitle(
        f"Đối chiếu phi nhân quả PageRank với Telemetry vận hành (1.047 dịch vụ khớp khóa · 12 giờ)",
        fontsize=10.6, fontweight="bold", color="#1A202C", y=1.01,
    )
    fig.tight_layout()
    return _save(fig, fig_dir / "rq1_centrality_vs_latency_load.png")


def render_rq1_pareto_convergence_vi(artifacts_dir: Path, tables_dir: Path, fig_dir: Path) -> Path:
    rq1 = json.loads((artifacts_dir / "graphs/rq1_summary.json").read_text(encoding="utf-8-sig"))
    shares = rq1["load_concentration"]["top_shares"]
    with (tables_dir / "rq1_sensitivity.csv").open(encoding="utf-8-sig", newline="") as fh:
        sens = list(csv.DictReader(fh))
    conv = [r for r in sens if r["dimension"] == "partition_convergence"]
    pcts = [25, 50, 75, 100]
    sizes = [float(r["mean_metric"]) for r in conv]
    depths = [float(re.search(r"depth_mean=([0-9.]+)", r["secondary_metric"]).group(1)) for r in conv]

    fig = Figure(figsize=(9.6, 4.1), dpi=300)
    ax1 = fig.add_subplot(121)
    ax2 = fig.add_subplot(122)

    p_labels = ["Top 1%\n(~126 DV)", "Top 5%\n(~632 DV)", "Top 10%\n(~1.265 DV)", "Top 20%\n(~2.529 DV)"]
    p_vals = [
        shares["top_1pct"] * 100.0,
        shares["top_5pct"] * 100.0,
        shares["top_10pct"] * 100.0,
        shares["top_20pct"] * 100.0,
    ]
    xs = np.arange(len(p_labels))
    bars = ax1.bar(xs, p_vals, color=[NAVY, TEAL, GREEN, "#5C6BC0"], width=0.55, alpha=0.92)
    ax1.bar_label(bars, fmt="%.2f%%", fontsize=8.4, padding=3, fontweight="bold")
    ax1.axhline(90.96, color=ORANGE, linestyle="--", linewidth=1.3, label="Top 5% phi trạng thái (stateless_only: 90,96%)")
    ax1.set_xticks(xs)
    ax1.set_xticklabels(p_labels, fontsize=8.3)
    ax1.set_ylim(0, 114)
    ax1.set_ylabel("Tỷ phần tổng lưu lượng lời gọi đến (%)", fontsize=9)
    ax1.set_title("(a) Tập trung tải Pareto (Gini = 0,9690 trên 54,78M lời gọi)", fontsize=9.5, fontweight="bold", color=NAVY)
    ax1.legend(loc="lower right", fontsize=7.8, frameon=True)
    ax1.grid(True, axis="y", linestyle="--", alpha=GRID_ALPHA)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)

    l1 = ax2.plot(pcts, sizes, color=NAVY, marker="o", linewidth=2.0, markersize=6, label="Kích thước TB (dịch vụ/trace)")
    ax2.set_xlabel("Tỷ lệ phân vùng CASPER sử dụng (%)", fontsize=9)
    ax2.set_ylabel("Kích thước trung bình (dịch vụ/trace)", fontsize=9, color=NAVY)
    ax2.set_xticks(pcts)
    ax2.set_xticklabels(["25%\n(50 tệp)", "50%\n(100 tệp)", "75%\n(150 tệp)", "100%\n(200 tệp)"], fontsize=8.3)
    ax2.set_ylim(10.6, 12.2)
    ax2.tick_params(axis="y", labelcolor=NAVY)
    for x, y in zip(pcts, sizes):
        ax2.annotate(f"{y:.2f}", (x, y), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=8.0, color=NAVY, fontweight="bold")

    ax2b = ax2.twinx()
    l2 = ax2b.plot(pcts, depths, color=ORANGE, marker="s", linestyle="--", linewidth=2.0, markersize=5.5, label="Độ sâu TB (tầng)")
    ax2b.set_ylabel("Độ sâu trung bình (tầng)", fontsize=9, color=ORANGE)
    ax2b.set_ylim(6.0, 8.2)
    ax2b.tick_params(axis="y", labelcolor=ORANGE)
    for x, y in zip(pcts, depths):
        ax2b.annotate(f"{y:.2f}", (x, y), textcoords="offset points", xytext=(0, -14), ha="center", fontsize=8.0, color=ORANGE, fontweight="bold")

    lines = l1 + l2
    ax2.legend(lines, [ln.get_label() for ln in lines], loc="upper right", fontsize=8.0, frameon=True)
    ax2.set_title("(b) Hội tụ thống kê theo số phân vùng CASPER", fontsize=9.5, fontweight="bold", color=NAVY)
    ax2.grid(True, linestyle="--", alpha=GRID_ALPHA)

    fig.tight_layout()
    return _save(fig, fig_dir / "rq1_pareto_and_convergence.png")


def render_rq2_ablation_and_spike_vi(tables_dir: Path, fig_dir: Path) -> tuple[Path, Path]:
    with (tables_dir / "rq2_metrics_summary.csv").open(encoding="utf-8-sig", newline="") as fh:
        rows = list(csv.DictReader(fh))
    order = ["A", "A_id", "B", "B_dynamic", "C"]
    x_labels = ["A", "A_id", "B", "B_dyn", "C"]
    lgb = {r["feature_set"]: r for r in rows if r["model_name"] == "lightgbm"}
    rdg = {r["feature_set"]: r for r in rows if r["model_name"] == "ridge"}
    pers = next(r for r in rows if r["model_name"] == "persistence")
    ma5 = next(r for r in rows if r["model_name"] == "moving_average_5m")

    # 1. Ablation MAE two-panel
    fig1 = Figure(figsize=(10.2, 4.3), dpi=300)
    ax1 = fig1.add_subplot(121)
    ax2 = fig1.add_subplot(122)
    xs = np.arange(len(order))

    lgb_mae = [float(lgb[s]["pooled_mae"]) for s in order]
    b1 = ax1.bar(xs, lgb_mae, color=[GREEN if i == 0 else NAVY for i in range(len(order))], width=0.54, alpha=0.92)
    ax1.bar_label(b1, fmt="%.3f", fontsize=8.2, padding=3, fontweight="bold")
    ax1.axhline(float(pers["pooled_mae"]), color=ORANGE, linestyle="--", linewidth=1.4, label=f"Persistence ({float(pers['pooled_mae']):.3f} ms)")
    ax1.axhline(float(ma5["pooled_mae"]), color=TEAL, linestyle=":", linewidth=1.6, label=f"Trung bình trượt 5p ({float(ma5['pooled_mae']):.3f} ms)")
    ax1.set_xticks(xs)
    ax1.set_xticklabels(x_labels, fontsize=8.8)
    ax1.set_ylim(4.0, 5.22)
    ax1.set_ylabel("MAE gộp trên tập Test (ms)", fontsize=9.2)
    ax1.set_xlabel("Bậc đặc trưng lồng nhau", fontsize=9.2)
    ax1.set_title("(a) Global LightGBM (L1 trên log1p) và đường cơ sở", fontsize=9.6, fontweight="bold", color=NAVY)
    ax1.legend(loc="upper right", fontsize=8.0, frameon=True)
    ax1.grid(True, axis="y", linestyle="--", alpha=GRID_ALPHA)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)

    rdg_mae = [float(rdg[s]["pooled_mae"]) for s in order]
    b2 = ax2.bar(xs, rdg_mae, color=SLATE, width=0.54, alpha=0.88)
    ax2.bar_label(b2, labels=[f"{v:,.0f}".replace(",", ".") for v in rdg_mae], fontsize=8.0, padding=3)
    ax2.set_xticks(xs)
    ax2.set_xticklabels(x_labels, fontsize=8.8)
    ax2.set_ylim(0, max(rdg_mae) * 1.18)
    ax2.set_ylabel("MAE gộp trên tập Test (ms)", fontsize=9.2)
    ax2.set_xlabel("Bậc đặc trưng lồng nhau (khuếch đại expm1)", fontsize=9.2)
    ax2.set_title("(b) Hồi quy Ridge (L2 trên log1p -> expm1)", fontsize=9.6, fontweight="bold", color=NAVY)
    ax2.grid(True, axis="y", linestyle="--", alpha=GRID_ALPHA)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)

    fig1.suptitle("So sánh MAE gộp theo thang đặc trưng 5 bậc trên Common Cohort (123.626 dòng Test)", fontsize=10.6, fontweight="bold", y=1.01)
    fig1.tight_layout()
    p1 = _save(fig1, fig_dir / "rq2_ablation_mae_bar.png")

    # 2. Overall vs Val-P95 Spike Regime
    fig2 = Figure(figsize=(7.6, 4.4), dpi=300)
    ax = fig2.add_subplot(111)
    overall = [float(lgb[s]["pooled_mae"]) for s in order]
    spike = [float(lgb[s]["spike_mae"]) for s in order]
    w = 0.35
    ba = ax.bar(xs - w / 2, overall, width=w, color=GREEN, alpha=0.90, label="Toàn tập Test (123.626 mẫu)")
    bb = ax.bar(xs + w / 2, spike, width=w, color=ORANGE, alpha=0.90, label="Vùng đột biến Val-P95 (11.133 mẫu = 9,01%)")
    ax.bar_label(ba, fmt="%.2f", fontsize=8.0, padding=2)
    ax.bar_label(bb, fmt="%.2f", fontsize=8.0, padding=2)
    ax.axhline(float(pers["spike_mae"]), color=CRIMSON, linestyle="--", linewidth=1.3, label=f"Persistence ở vùng Val-P95 ({float(pers['spike_mae']):.2f} ms)")
    ax.axhline(float(ma5["spike_mae"]), color=NAVY, linestyle=":", linewidth=1.5, label=f"MA-5m ở vùng Val-P95 ({float(ma5['spike_mae']):.2f} ms)")
    ax.set_xticks(xs)
    ax.set_xticklabels(x_labels, fontsize=8.8)
    ax.set_ylim(0, max(spike) * 1.30)
    ax.set_ylabel("MAE gộp (ms)", fontsize=9.2)
    ax.set_xlabel("Bậc đặc trưng của Global LightGBM", fontsize=9.2)
    ax.set_title("MAE toàn tập Test và vùng đạt/vượt ngưỡng Val-P95 theo dịch vụ", fontsize=10.2, fontweight="bold", color=NAVY)
    ax.legend(loc="upper center", ncol=2, fontsize=7.8, frameon=True)
    ax.grid(True, axis="y", linestyle="--", alpha=GRID_ALPHA)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    fig2.tight_layout()
    p2 = _save(fig2, fig_dir / "rq2_spike_regime_comparison.png")
    return p1, p2


def render_rq2_ci_and_trajectory_vi(artifacts_dir: Path, tables_dir: Path, fig_dir: Path) -> Path:
    with (tables_dir / "rq2_ablation_tests.csv").open(encoding="utf-8-sig", newline="") as fh:
        tests = [r for r in csv.DictReader(fh) if r["model_name"] == "lightgbm"]

    pair_order = [("A", "A_id"), ("A_id", "B"), ("A", "B"), ("B", "B_dynamic"), ("B_dynamic", "C"), ("A", "C")]
    pair_map = {(r["base_set"], r["extended_set"]): r for r in tests}
    ordered = [pair_map[k] for k in pair_order]

    fig = Figure(figsize=(10.8, 4.4), dpi=300)
    ax1 = fig.add_subplot(121)
    ax2 = fig.add_subplot(122)

    ys = np.arange(len(ordered))[::-1]
    for y, r in zip(ys, ordered):
        d = float(r["pooled_delta_mae"])
        lo = float(r["boot_ci95_low"])
        hi = float(r["boot_ci95_high"])
        color = GREEN if lo > 0 else (CRIMSON if hi < 0 else SLATE)
        ax1.errorbar(d, y, xerr=[[d - lo], [hi - d]], fmt="o", color=color, ecolor=color, elinewidth=2.0, capsize=4, markersize=6)
        ax1.text(hi + 0.008, y, f"{d:+.4f}", va="center", ha="left", fontsize=8.0, color=color, fontweight="bold")

    ax1.axvline(0.0, color="#1A202C", linestyle="--", linewidth=1.2)
    ax1.set_yticks(ys)
    ax1.set_yticklabels([f"{r['base_set']} → {r['extended_set']}".replace("B_dynamic", "B_dyn") for r in ordered], fontsize=8.6)
    ax1.set_xlim(-0.215, 0.135)
    ax1.set_xlabel("ΔMAE gộp = MAE(gốc) − MAE(mở rộng) (ms)\n(dương = cấu hình mở rộng tốt hơn)", fontsize=8.8)
    ax1.set_title("(a) Khoảng tin cậy 95% Block Bootstrap 15p (LightGBM)", fontsize=9.6, fontweight="bold", color=NAVY)
    ax1.grid(True, axis="x", linestyle="--", alpha=GRID_ALPHA)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)

    # Panel (b): Representative Test service trajectory from predictions_test_only.parquet
    svc = "bf82a41c72a583993fb28c43234b0ef6fd3bc48673c378b82a7940db5b9f8a12"
    con = duckdb.connect()
    pq = str(artifacts_dir / "models/predictions_test_only.parquet")
    df = con.execute(
        """
        SELECT target_minute, model_name, feature_set, y_true, y_pred
        FROM read_parquet(?)
        WHERE service_id = ?
          AND (
              (model_name = 'persistence')
              OR (model_name = 'lightgbm' AND feature_set IN ('A', 'C'))
          )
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

    ax2.plot(truth["rel_min"], truth["y_true"], color="#111827", linewidth=1.6, label="Độ trễ thực tế y(s, t+1)")
    ax2.plot(truth["rel_min"], truth["y_pred"], color=ORANGE, linestyle="--", linewidth=1.2, alpha=0.85, label="Persistence")
    ax2.plot(lgb_a["rel_min"], lgb_a["y_pred"], color=GREEN, linewidth=1.4, label="Global LightGBM bậc A")
    ax2.plot(lgb_c["rel_min"], lgb_c["y_pred"], color=TEAL, linestyle=":", linewidth=1.5, label="Global LightGBM bậc C")
    ax2.set_xlabel("Phút tương đối trong cửa sổ Test (108 phút cuối)", fontsize=8.8)
    ax2.set_ylabel("Độ trễ RPC trung bình (ms)", fontsize=9.0)
    ax2.set_title(f"(b) Quỹ đạo dự báo mẫu (dịch vụ {svc[:8]}...)", fontsize=9.6, fontweight="bold", color=NAVY)
    ax2.legend(loc="upper right", fontsize=7.8, frameon=True)
    ax2.grid(True, linestyle="--", alpha=GRID_ALPHA)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)

    fig.tight_layout()
    return _save(fig, fig_dir / "rq2_ablation_ci_and_trajectory.png")


def render_rq3_vi(artifacts_dir: Path, fig_dir: Path) -> tuple[Path, Path, Path]:
    summary = json.loads((artifacts_dir / "benchmarks/rq3_summary.json").read_text(encoding="utf-8-sig"))
    size = summary["size_scaling_results"]
    core = summary["core_scaling_results"]

    wl_titles = {
        "aggregate_metrics": "Tổng hợp metrics\n(MSRTQps)",
        "join_metrics_resources_host": "Ghép 3 bảng\n(metrics–container–host)",
        "aggregate_edges": "Tổng hợp cạnh\n(calls_canonical)",
    }
    eng_style = {
        "duckdb": ("DuckDB 2.0.1", NAVY, "o"),
        "spark": ("PySpark 4.1.4", GREEN, "s"),
        "pandas": ("Pandas 2.3.3 (1 lõi)", ORANGE, "^"),
    }
    workloads = ["aggregate_metrics", "join_metrics_resources_host", "aggregate_edges"]

    # 1. Latency by fraction
    fig1 = Figure(figsize=(11.5, 4.4), dpi=300)
    handles_labels: dict[str, Any] = {}
    for idx, wl in enumerate(workloads, 1):
        ax = fig1.add_subplot(1, 3, idx)
        sub = [r for r in size if r["workload"] == wl]
        oom_notes = []
        max_y = 0.0
        for eng in ("duckdb", "spark", "pandas"):
            erows = sorted([r for r in sub if r["engine"] == eng], key=lambda r: float(r["fraction"]))
            xs_ok, ys_ok = [], []
            for r in erows:
                if r["status"] == "ok" and r.get("t_exec_median_sec") is not None:
                    xs_ok.append(float(r["fraction"]) * 100.0)
                    ys_ok.append(float(r["t_exec_median_sec"]))
                    max_y = max(max_y, float(r["t_exec_median_sec"]))
                else:
                    oom_notes.append(f"{eng_style[eng][0].split()[0]} {int(round(float(r['fraction'])*100))}%: {r['status'].upper()}")
            if xs_ok:
                lbl, col, mk = eng_style[eng]
                ln, = ax.plot(xs_ok, ys_ok, color=col, marker=mk, linewidth=1.9, markersize=6, label=lbl)
                handles_labels[lbl] = ln
        ax.set_title(wl_titles[wl], fontsize=9.6, fontweight="bold", color=NAVY)
        ax.set_xlabel("Tỷ lệ dữ liệu đầu vào (%)", fontsize=8.8)
        if idx == 1:
            ax.set_ylabel("Trung vị thời gian thực thi t_exec (giây)", fontsize=9.0)
        ax.set_xticks([10, 25, 50, 100])
        ax.set_ylim(0, max_y * 1.24 if max_y > 0 else 10)
        if oom_notes:
            note = "Hết bộ nhớ:\n" + textwrap.fill("; ".join(oom_notes), width=28, max_lines=4)
            ax.text(
                0.03, 0.96, note, transform=ax.transAxes, ha="left", va="top", fontsize=7.4, color=CRIMSON,
                bbox={"boxstyle": "round,pad=0.3", "facecolor": "#FFF5F5", "edgecolor": "#E57373", "alpha": 0.95},
            )
        ax.grid(True, linestyle="--", alpha=GRID_ALPHA)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    fig1.legend(handles_labels.values(), handles_labels.keys(), loc="lower center", ncol=3, fontsize=8.6, frameon=True, bbox_to_anchor=(0.5, -0.02))
    fig1.suptitle("RQ3 — Trung vị thời gian thực thi sau khởi động theo quy mô dữ liệu (4 lõi Spark/DuckDB · 1 lõi Pandas)", fontsize=10.5, fontweight="bold", y=0.99)
    fig1.tight_layout(rect=(0, 0.06, 1, 0.94))
    p1 = _save(fig1, fig_dir / "rq3_latency_by_fraction.png")

    # 2. Peak RSS by fraction
    fig2 = Figure(figsize=(11.5, 4.4), dpi=300)
    hl2: dict[str, Any] = {}
    for idx, wl in enumerate(workloads, 1):
        ax = fig2.add_subplot(1, 3, idx)
        sub = [r for r in size if r["workload"] == wl]
        for eng in ("duckdb", "spark", "pandas"):
            erows = sorted([r for r in sub if r["engine"] == eng], key=lambda r: float(r["fraction"]))
            xs, ys, oom_x, oom_y = [], [], [], []
            for r in erows:
                rss = r.get("peak_rss_mb")
                if rss is None:
                    continue
                fx = float(r["fraction"]) * 100.0
                xs.append(fx)
                ys.append(float(rss))
                if r["status"] != "ok":
                    oom_x.append(fx)
                    oom_y.append(float(rss))
            if xs:
                lbl, col, mk = eng_style[eng]
                ln, = ax.plot(xs, ys, color=col, marker=mk, linewidth=1.8, markersize=5.8, label=lbl)
                hl2[lbl] = ln
            if oom_x:
                sc = ax.scatter(oom_x, oom_y, color=CRIMSON, marker="X", s=65, zorder=5, label="Chạm trần OOM Pandas")
                hl2["Chạm trần OOM Pandas"] = sc
        l_cap = ax.axhline(6144.0, color=SLATE, linestyle="--", linewidth=1.2, label="Giới hạn bộ nhớ 6 GB (6.144 MB)")
        hl2["Giới hạn bộ nhớ 6 GB (6.144 MB)"] = l_cap
        ax.set_title(wl_titles[wl], fontsize=9.6, fontweight="bold", color=NAVY)
        ax.set_xlabel("Tỷ lệ dữ liệu đầu vào (%)", fontsize=8.8)
        if idx == 1:
            ax.set_ylabel("Đỉnh RSS toàn cây tiến trình (MB)", fontsize=9.0)
        ax.set_xticks([10, 25, 50, 100])
        ax.set_ylim(0, 7900)
        ax.grid(True, linestyle="--", alpha=GRID_ALPHA)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    fig2.legend(hl2.values(), hl2.keys(), loc="lower center", ncol=5, fontsize=8.0, frameon=True, bbox_to_anchor=(0.5, -0.02))
    fig2.suptitle("RQ3 — Đỉnh bộ nhớ RSS toàn cây tiến trình (lấy mẫu 25 ms, gồm JVM con) theo quy mô dữ liệu", fontsize=10.5, fontweight="bold", y=0.99)
    fig2.tight_layout(rect=(0, 0.06, 1, 0.94))
    p2 = _save(fig2, fig_dir / "rq3_peak_rss_by_fraction.png")

    # 3. Core scaling speedup
    fig3 = Figure(figsize=(9.6, 4.2), dpi=300)
    cs_wls = ["join_metrics_resources_host", "aggregate_edges"]
    cs_titles = {
        "join_metrics_resources_host": "(a) Ghép 3 bảng metrics–container–host (100%)",
        "aggregate_edges": "(b) Tổng hợp cạnh đồ thị calls_canonical (100%)",
    }
    for idx, wl in enumerate(cs_wls, 1):
        ax = fig3.add_subplot(1, 2, idx)
        sub = [r for r in core if r["workload"] == wl]
        for eng in ("duckdb", "spark"):
            erows = sorted([r for r in sub if r["engine"] == eng and r["status"] == "ok"], key=lambda r: int(r["cores"]))
            xs = [int(r["cores"]) for r in erows]
            ys = [float(r["speedup_vs_min_cores"]) for r in erows]
            lbl, col, mk = eng_style[eng]
            ax.plot(xs, ys, color=col, marker=mk, linewidth=2.0, markersize=6, label=lbl)
            for x, y in zip(xs, ys):
                if x == 1:
                    if eng == "duckdb":
                        ax.annotate("1,00×", (x, y), textcoords="offset points", xytext=(0, -14), ha="center", fontsize=7.8, color=SLATE)
                    continue
                if wl == "join_metrics_resources_host" and x == 2:
                    dy = -14 if eng == "duckdb" else 8
                else:
                    dy = 8 if eng == "duckdb" else -15
                ax.annotate(f"{y:.2f}×".replace(".", ","), (x, y), textcoords="offset points", xytext=(0, dy), ha="center", fontsize=8.0, color=col, fontweight="bold")
        ax.set_title(cs_titles[wl], fontsize=9.6, fontweight="bold", color=NAVY)
        ax.set_xlabel("Số lõi CPU cấp phát", fontsize=9.0)
        ax.set_ylabel("Hệ số tăng tốc so với mốc 1 lõi (lần)", fontsize=9.0)
        ax.set_xticks([1, 2, 4, 8])
        ax.set_ylim(0.7, 4.55)
        ax.legend(loc="upper left", fontsize=8.4, frameon=True)
        ax.grid(True, linestyle="--", alpha=GRID_ALPHA)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    fig3.suptitle("RQ3 — Khả năng mở rộng đa lõi trên 100% dữ liệu (tính nội bộ trong chế độ core_scaling)", fontsize=10.5, fontweight="bold", y=1.01)
    fig3.tight_layout()
    p3 = _save(fig3, fig_dir / "rq3_core_scaling_speedup.png")
    return p1, p2, p3


def render_vy_remaining_vi(artifacts_dir: Path, fig_dir: Path) -> list[Path]:
    """Render the remaining 4 Vietnamese 300 DPI figures on Vy's machine."""
    from scipy import stats

    written: list[Path] = []
    rq1 = json.loads((artifacts_dir / "graphs/rq1_summary.json").read_text(encoding="utf-8-sig"))
    size_fit = rq1["size_fit"]

    # Locate gold trace_stats and service_edges
    gold_dir = artifacts_dir / "gold"
    trace_pq = gold_dir / "trace_stats.parquet"
    edges_pq = gold_dir / "service_edges.parquet"
    fi_csv = artifacts_dir / "models/feature_importances.csv"

    con = duckdb.connect()
    if trace_pq.exists():
        # 1. luo_fig3a_callgraph_size_burr_fit.png
        sizes = con.execute(
            "SELECT unique_service_count FROM read_parquet(?) WHERE unique_service_count >= 1",
            [str(trace_pq)],
        ).fetchnumpy()["unique_service_count"].astype(float)
        cutoff = float(size_fit["cutoff_value"])
        trimmed = np.sort(sizes[sizes <= cutoff])
        xs, counts = np.unique(trimmed, return_counts=True)
        ecdf = np.cumsum(counts) / float(len(trimmed))

        fig = Figure(figsize=(6.6, 4.3), dpi=300)
        ax = fig.add_subplot(111)
        ax.step(xs, ecdf, where="post", linewidth=2.0, color=NAVY, label="CDF thực nghiệm (N = 2.058.970)")
        x_grid = np.linspace(1.0, cutoff, 250)
        for m in size_fit["models"]:
            if m["model"] == "burr12":
                p = m["params"]
                norm = max(float(stats.burr12.cdf(cutoff + 0.5, c=p["c"], d=p["k"], scale=p["lambda"])), 1e-12)
                yc = np.clip(stats.burr12.cdf(x_grid, c=p["c"], d=p["k"], scale=p["lambda"]) / norm, 0.0, 1.0)
                ax.plot(x_grid, yc, "--", linewidth=1.9, color=ORANGE, label=f"Burr XII (c={p['c']:.2f}, k={p['k']:.2f}, λ={p['lambda']:.2f})")
            elif m["model"] == "lognormal":
                p = m["params"]
                norm = max(float(stats.lognorm.cdf(cutoff + 0.5, s=p["sigma"], scale=p["scale"])), 1e-12)
                yc = np.clip(stats.lognorm.cdf(x_grid, s=p["sigma"], scale=p["scale"]) / norm, 0.0, 1.0)
                ax.plot(x_grid, yc, ":", linewidth=1.6, color=SLATE, label="LogNormal rời rạc")
        ax.set_title("Hàm phân phối tích lũy kích thước đồ thị lời gọi (cắt đuôi 99%)", fontsize=10.0, fontweight="bold", color=NAVY)
        ax.set_xlabel("Số dịch vụ phân biệt trong mỗi trace (K)", fontsize=9.2)
        ax.set_ylabel("Hàm phân phối tích lũy (CDF)", fontsize=9.2)
        ax.set_ylim(0.0, 1.05)
        ax.legend(loc="lower right", fontsize=8.3, frameon=True)
        ax.grid(True, linestyle="--", alpha=GRID_ALPHA)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        fig.tight_layout()
        written.append(_save(fig, fig_dir / "luo_fig3a_callgraph_size_burr_fit.png"))

        # 2. luo_fig3b_callgraph_depth_cdf.png
        depths = con.execute(
            "SELECT max_depth FROM read_parquet(?) WHERE max_depth >= 1",
            [str(trace_pq)],
        ).fetchnumpy()["max_depth"].astype(int)
        vals, cnts = np.unique(depths, return_counts=True)
        pcts = cnts / float(len(depths)) * 100.0
        fig = Figure(figsize=(6.6, 4.3), dpi=300)
        ax = fig.add_subplot(111)
        ax.bar(vals, pcts, color=NAVY, alpha=0.86, width=0.68, label="Tỷ trọng từng mức độ sâu (%)")
        ax.plot(vals, np.cumsum(pcts), color=ORANGE, marker="o", linewidth=1.7, markersize=4.5, label="Tích lũy (%)")
        ax.set_title("Phân bố độ sâu hữu hiệu của cây lời gọi (TB = 6,80 ± 3,16)", fontsize=10.0, fontweight="bold", color=NAVY)
        ax.set_xlabel("Độ sâu chuỗi lời gọi (số tầng)", fontsize=9.2)
        ax.set_ylabel("Tỷ lệ (%)", fontsize=9.2)
        ax.legend(loc="center right", fontsize=8.3, frameon=True)
        ax.grid(True, linestyle="--", alpha=GRID_ALPHA)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        fig.tight_layout()
        written.append(_save(fig, fig_dir / "luo_fig3b_callgraph_depth_cdf.png"))

    # 3. luo_fig4_degree_4curves.png (using symlog X-axis for clarity like Luo Fig. 4)
    if edges_pq.exists():
        # Try reading precomputed 4-curve data or compute from service_edges + centrality
        from ie212.graphs.centrality import compute_four_curve_degrees_duckdb
        calls_pq = artifacts_dir / "silver/calls_canonical"
        if calls_pq.exists():
            curves = compute_four_curve_degrees_duckdb(calls_pq, edges_pq)
            fig = Figure(figsize=(6.8, 4.3), dpi=300)
            ax = fig.add_subplot(111)
            specs = [
                ("aggregate_out_degree", "Bậc ra — đồ thị gộp 12 giờ", NAVY, "--"),
                ("aggregate_in_degree", "Bậc vào — đồ thị gộp 12 giờ", ORANGE, "-."),
                ("per_trace_out_degree", "Bậc ra — trong từng trace", TEAL, ":"),
                ("per_trace_in_degree", "Bậc vào — trong từng trace", SLATE, "-"),
            ]
            cdict = curves.get("curves", curves)
            for key, label, col, ls in specs:
                vals = cdict.get(key, {}).get("values") if isinstance(cdict.get(key), dict) else cdict.get(key)
                if vals:
                    arr = np.sort(np.asarray(vals, dtype=float))
                    u, c = np.unique(arr, return_counts=True)
                    cdf = np.cumsum(c) / float(len(arr))
                    ax.step(u, cdf, where="post", linestyle=ls, linewidth=1.9, color=col, label=label)
            ax.set_xscale("symlog", linthresh=10)
            ax.set_title("Bốn đường phân bố bậc vào/ra (đối chiếu Luo Fig. 4)", fontsize=10.0, fontweight="bold", color=NAVY)
            ax.set_xlabel("Bậc vào hoặc bậc ra (thang symlog)", fontsize=9.2)
            ax.set_ylabel("Hàm phân phối tích lũy (CDF)", fontsize=9.2)
            ax.set_ylim(0.0, 1.05)
            ax.legend(loc="lower right", fontsize=8.2, frameon=True)
            ax.grid(True, linestyle="--", alpha=GRID_ALPHA)
            ax.spines["top"].set_visible(False)
            ax.spines["right"].set_visible(False)
            fig.tight_layout()
            written.append(_save(fig, fig_dir / "luo_fig4_degree_4curves.png"))

    con.close()

    # 4. rq2_feature_importance_top15.png
    if fi_csv.exists():
        with fi_csv.open(encoding="utf-8-sig", newline="") as fh:
            frows = [r for r in csv.DictReader(fh) if r.get("model_name") == "lightgbm" and r.get("feature_set") == "C"]
        frows.sort(key=lambda r: float(r.get("importance_gain", r.get("gain", 0.0))), reverse=True)
        top15 = frows[:15][::-1]
        names = [r["feature"] for r in top15]
        gains = [float(r.get("importance_gain", r.get("gain", 0.0))) for r in top15]
        fig = Figure(figsize=(7.6, 4.6), dpi=300)
        ax = fig.add_subplot(111)
        ax.barh(names, gains, color=NAVY, alpha=0.90, height=0.68)
        ax.set_xlabel("Tổng độ lợi phân tách (Split Gain)", fontsize=9.2)
        ax.set_title("Top-15 đặc trưng quan trọng nhất của Global LightGBM bậc C", fontsize=10.2, fontweight="bold", color=NAVY)
        ax.tick_params(axis="y", labelsize=8.3)
        ax.grid(True, axis="x", linestyle="--", alpha=GRID_ALPHA)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        fig.tight_layout()
        written.append(_save(fig, fig_dir / "rq2_feature_importance_top15.png"))

    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["local", "vy-remaining", "all"], default="local")
    parser.add_argument("--artifacts-dir", type=Path, default=REPO_ROOT / "artifacts/full12h")
    parser.add_argument("--tables-dir", type=Path, default=REPO_ROOT / "reports/tables")
    parser.add_argument("--figures-dir", type=Path, default=REPO_ROOT / "reports/figures")
    args = parser.parse_args(argv)

    produced: list[Path] = []
    if args.mode in ("local", "all"):
        produced.append(render_pipeline_vi(args.figures_dir))
        produced.append(render_fig8b_vi(args.tables_dir, args.figures_dir))
        produced.append(render_rq1_t36_vi(args.artifacts_dir, args.figures_dir))
        produced.append(render_rq1_pareto_convergence_vi(args.artifacts_dir, args.tables_dir, args.figures_dir))
        produced.extend(render_rq2_ablation_and_spike_vi(args.tables_dir, args.figures_dir))
        produced.append(render_rq2_ci_and_trajectory_vi(args.artifacts_dir, args.tables_dir, args.figures_dir))
        produced.extend(render_rq3_vi(args.artifacts_dir, args.figures_dir))
    if args.mode in ("vy-remaining", "all"):
        produced.extend(render_vy_remaining_vi(args.artifacts_dir, args.figures_dir))

    for p in produced:
        print(f"RENDERED: {p.relative_to(REPO_ROOT)} ({p.stat().st_size:,} B)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
