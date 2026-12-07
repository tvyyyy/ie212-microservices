"""Render high-resolution 300 DPI IE212 Medallion Lakehouse architecture diagram."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Sequence

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch


def _draw_box(
    ax,
    x: float,
    y: float,
    w: float,
    h: float,
    title: str,
    subtitle: str,
    *,
    facecolor: str,
    edgecolor: str,
    title_color: str = "#FFFFFF",
    sub_color: str = "#1A202C",
) -> None:
    outer = FancyBboxPatch(
        (x, y),
        w,
        h,
        boxstyle="round,pad=0.015,rounding_size=0.02",
        facecolor="#FFFFFF",
        edgecolor=edgecolor,
        linewidth=2.0,
        zorder=2,
    )
    ax.add_patch(outer)
    header_h = min(0.065, h * 0.38)
    header = FancyBboxPatch(
        (x, y + h - header_h),
        w,
        header_h,
        boxstyle="round,pad=0.015,rounding_size=0.015",
        facecolor=facecolor,
        edgecolor=edgecolor,
        linewidth=1.5,
        zorder=3,
    )
    ax.add_patch(header)
    ax.text(
        x + w / 2.0,
        y + h - header_h / 2.0,
        title,
        ha="center",
        va="center",
        fontsize=10.5,
        fontweight="bold",
        color=title_color,
        zorder=4,
    )
    ax.text(
        x + w / 2.0,
        y + (h - header_h) / 2.0,
        subtitle,
        ha="center",
        va="center",
        fontsize=8.8,
        color=sub_color,
        linespacing=1.35,
        zorder=4,
    )


def _arrow(ax, start: tuple[float, float], end: tuple[float, float], color: str = "#37474F") -> None:
    arr = FancyArrowPatch(
        start,
        end,
        arrowstyle="-|>,head_width=5,head_length=8",
        linewidth=1.8,
        color=color,
        zorder=1,
    )
    ax.add_patch(arr)


def render_diagram(output_path: str | Path) -> Path:
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)

    fig = Figure(figsize=(16.0, 9.6), dpi=300)
    ax = fig.add_axes([0.02, 0.02, 0.96, 0.96])
    ax.set_xlim(0.0, 1.0)
    ax.set_ylim(0.0, 1.0)
    ax.axis("off")

    ax.text(
        0.50,
        0.965,
        "IE212 Microservice Data Lakehouse & Comparative Analytics Architecture",
        ha="center",
        va="center",
        fontsize=15.0,
        fontweight="bold",
        color="#1B365D",
    )
    ax.text(
        0.50,
        0.935,
        "Alibaba Cluster Trace Microservices v2021 (12h OSS Telemetry + 200 CASPER CallGraph Partitions)",
        ha="center",
        va="center",
        fontsize=10.2,
        color="#455A64",
    )

    # Row 1: Ingestion & Storage Substrate (y = 0.72..0.88)
    _draw_box(
        ax,
        0.04,
        0.73,
        0.26,
        0.15,
        "1. Source Traces (T02-T06)",
        "OSS Node (30s) & MSResource (30s)\nMSRTQps (60s; 417M rows est.)\n200 CASPER CallGraph (~80M calls)",
        facecolor="#37474F",
        edgecolor="#263238",
    )
    _draw_box(
        ax,
        0.37,
        0.73,
        0.26,
        0.15,
        "2. Lakehouse Storage (T08)",
        "MinIO S3 Object Store\nApache Iceberg REST Catalog\nParquet ZSTD + SHA-256 Lineage",
        facecolor="#00695C",
        edgecolor="#004D40",
    )
    _draw_box(
        ax,
        0.70,
        0.73,
        0.26,
        0.15,
        "3. Bronze Layer (T09)",
        "Streaming Archive Ingestion (Seed 1217)\nDeterministic Row Offset Pointers\nHive-Partitioned ZSTD Parquet + Manifest",
        facecolor="#8D6E63",
        edgecolor="#5D4037",
    )
    _arrow(ax, (0.31, 0.805), (0.36, 0.805))
    _arrow(ax, (0.64, 0.805), (0.69, 0.805))

    # Row 2: Silver -> Gold -> Stage Gate T45a (y = 0.47..0.645)
    _draw_box(
        ax,
        0.04,
        0.47,
        0.29,
        0.175,
        "4. Silver Layer",
        "8 Silver Telemetry Tables in Iceberg REST\n+ ZSTD Parquet Snapshots\n30s->60s Window Alignment & RPC Pairing\nQuarantine & Cadence Audit + HTTP/MQ Flags",
        facecolor="#1565C0",
        edgecolor="#0D47A1",
    )
    _draw_box(
        ax,
        0.38,
        0.47,
        0.29,
        0.175,
        "5. Gold Layer",
        "Out-of-Core DuckDB SQL Aggregations\nFactor 1.0 Service-Minute Grid\nMCR-Weighted RT Labels & Strict t+1m\nHost Co-location Contention & Edges",
        facecolor="#C85A17",
        edgecolor="#8E3D0B",
    )
    _draw_box(
        ax,
        0.72,
        0.47,
        0.24,
        0.175,
        "6. Stage Gate T45a",
        "Zero-Imputation Guard\nNo LEAD Across Time Gaps\nNo Issue #119 Subtraction",
        facecolor="#AD1457",
        edgecolor="#880E4F",
    )
    _arrow(ax, (0.83, 0.715), (0.185, 0.66), color="#5D4037")
    _arrow(ax, (0.345, 0.558), (0.365, 0.558))
    _arrow(ax, (0.685, 0.558), (0.705, 0.558))

    # Row 3: RQ1 / RQ2 / RQ3 Research Tracks (y = 0.21..0.39)
    _draw_box(
        ax,
        0.04,
        0.21,
        0.28,
        0.18,
        "RQ1: Service Topology",
        "NetworKit PageRank (DistributeSinks)\nBetweenness & K-Core Centrality\nBurr XII Discrete MLE & 4-Curve CDFs\nFull vs Stateless Sensitivity Suite",
        facecolor="#1B365D",
        edgecolor="#0F2342",
    )
    _draw_box(
        ax,
        0.36,
        0.21,
        0.28,
        0.18,
        "RQ2: Causal Forecasting",
        "Ladder: A -> A_id -> B -> B_dyn -> C\nExpanding Pre-t Graph + RANGE Lags\nRidge + Global LightGBM + T45b Gate\nHolm-Wilcoxon & 15m Block Bootstrap",
        facecolor="#2E7D32",
        edgecolor="#1B5E20",
    )
    _draw_box(
        ax,
        0.68,
        0.21,
        0.28,
        0.18,
        "RQ3: Engine Benchmark",
        "DuckDB 2.0.1 vs Pandas vs PySpark\nNested 10/25/50/100% + Core Scaling\nSubprocess RSS Tree Polling (25ms)\nChecksum Equivalence Verification",
        facecolor="#4A148C",
        edgecolor="#311B92",
    )
    _arrow(ax, (0.525, 0.455), (0.18, 0.406))
    _arrow(ax, (0.525, 0.455), (0.50, 0.406))
    _arrow(ax, (0.185, 0.455), (0.82, 0.406))

    # Row 4: Reporting & Interactive Dashboard (y = 0.04..0.14)
    _draw_box(
        ax,
        0.14,
        0.04,
        0.72,
        0.10,
        "7. Reproducible Outputs & Decision Artifacts",
        "CSV & XeLaTeX Academic Report (docs/main.tex)   |   Publication Figures & TeX Tables   |   4-Tab Streamlit Dashboard",
        facecolor="#263238",
        edgecolor="#102027",
    )
    _arrow(ax, (0.18, 0.20), (0.35, 0.15))
    _arrow(ax, (0.50, 0.20), (0.50, 0.15))
    _arrow(ax, (0.82, 0.20), (0.65, 0.15))

    canvas = FigureCanvasAgg(fig)
    canvas.draw()
    fig.savefig(out, dpi=300, bbox_inches="tight")
    return out


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Render IE212 pipeline diagram.")
    parser.add_argument(
        "--output",
        default=str(Path(__file__).resolve().parents[1] / "reports" / "figures" / "pipeline.png"),
        help="Destination PNG path (default: reports/figures/pipeline.png).",
    )
    args = parser.parse_args(argv)
    path = render_diagram(args.output)
    print(f"Rendered {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
