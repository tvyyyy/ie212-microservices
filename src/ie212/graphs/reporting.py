"""RQ1 reporting artifacts: Luo et al. (2021) figures (3a, 3b, 4, 8b) and comparison tables (T21, T23).

Uses headless Matplotlib (`Figure` + `FigureCanvasAgg`) so rendering never requires an
interactive GUI backend, and always stamps explicit `scope_note` provenance on outputs.
"""

from __future__ import annotations

import csv
import math
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
import numpy as np
from scipy import stats

_WINDOWS_DRIVE_PATH_RE = re.compile(r"[A-Za-z]:\\")

LUO_2021_REFERENCE: dict[str, Any] = {
    "citation": "Luo et al., ACM SoCC 2021 (10.1145/3472883.3487003)",
    "window": "7 days (>10B call traces, ~20,000 microservices)",
    "burr12_c": 5.95,
    "burr12_lambda": 4.46,
    "burr12_k": 0.17,
    "depth_mean": 4.27,
    "depth_std": 3.25,
    "top_5pct_call_share": 0.95,
}


def _tex_escape(text: Any) -> str:
    s = str(text)
    replacements = (
        ("\\", r"\textbackslash{}"),
        ("&", r"\&"),
        ("%", r"\%"),
        ("$", r"\$"),
        ("#", r"\#"),
        ("_", r"\_"),
        ("{", r"\{"),
        ("}", r"\}"),
        ("^", r"\textasciicircum{}"),
    )
    for old, new in replacements:
        s = s.replace(old, new)
    return s


def _validate_no_windows_paths(text: str) -> None:
    if _WINDOWS_DRIVE_PATH_RE.search(text):
        raise ValueError("Local Windows drive-letter paths are forbidden in exported RQ1 tables.")


def _resolve_fig_and_table_dirs(
    figures_dir: str | Path | None,
    tables_dir: str | Path | None,
    output_dir: str | Path | None,
) -> tuple[Path, Path]:
    if figures_dir is not None:
        fig_root = Path(figures_dir)
    elif output_dir is not None:
        fig_root = Path(output_dir) / "figures"
    else:
        fig_root = Path("reports/figures")

    if tables_dir is not None:
        tab_root = Path(tables_dir)
    elif output_dir is not None:
        out_p = Path(output_dir)
        tab_root = out_p if out_p.name == "tables" else out_p / "tables"
    else:
        tab_root = Path("reports/tables")
    return fig_root, tab_root


def _resolve_table_dir(
    tables_dir: str | Path | None,
    output_dir: str | Path | None,
) -> Path:
    if tables_dir is not None:
        return Path(tables_dir)
    if output_dir is not None:
        return Path(output_dir)
    return Path("reports/tables")


def _extract_comm_8b_entries(
    comm_8b: Sequence[Mapping[str, Any]] | Mapping[str, Any] | None,
) -> list[tuple[str, float, int]]:
    if comm_8b is None:
        return []
    if isinstance(comm_8b, Mapping):
        entries: list[tuple[str, float, int]] = []
        d1 = comm_8b.get("depth_1_summary")
        if isinstance(d1, Mapping) and int(d1.get("total_calls", 0) or 0) > 0:
            entries.append(
                (
                    "http (depth=1)",
                    float(d1.get("http_share", 0.0) or 0.0),
                    int(d1.get("http_call_count", 0) or 0),
                )
            )
        for item in comm_8b.get("depth_ge_2_overall", ()):
            label = str(item.get("luo_category") or item.get("rpctype") or "unknown")
            cnt = int(item.get("call_count", 0) or 0)
            share = float(item.get("share", 0.0) or 0.0)
            entries.append((label, share, cnt))
        return entries

    entries = []
    for item in comm_8b:
        if not isinstance(item, Mapping):
            continue
        label = str(
            item.get("category")
            or item.get("luo_category")
            or item.get("rpctype")
            or "unknown"
        )
        cnt = int(item.get("call_count", 0) or 0)
        share = float(item.get("share", 0.0) or 0.0)
        entries.append((label, share, cnt))
    return entries


def _save_figure(fig: Figure, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    canvas = FigureCanvasAgg(fig)
    canvas.draw()
    fig.savefig(path, dpi=150, bbox_inches="tight")
    return path


def _plot_fig3a(
    fig_path: Path,
    *,
    sizes: Sequence[int] | None,
    size_fit: Mapping[str, Any] | None,
    scope_note: str,
) -> Path:
    fig = Figure(figsize=(6.4, 4.2))
    ax = fig.add_subplot(111)
    clean_sizes = sorted(int(s) for s in (sizes or ()) if int(s) >= 1)

    if clean_sizes:
        arr = np.asarray(clean_sizes, dtype=float)
        cutoff = float(size_fit.get("cutoff_value", arr.max())) if size_fit else float(arr.max())
        trimmed = arr[arr <= cutoff]
        if len(trimmed) == 0:
            trimmed = arr
        xs, counts = np.unique(trimmed, return_counts=True)
        ecdf = np.cumsum(counts) / float(len(trimmed))
        ax.step(xs, ecdf, where="post", linewidth=2.0, color="#1B365D", label="Empirical CDF")

        if size_fit and size_fit.get("models"):
            x_grid = np.linspace(1.0, max(float(cutoff), 2.0), 200)
            for model in size_fit["models"]:
                m_name = model.get("model")
                params = model.get("params", {})
                if m_name == "burr12":
                    c = float(params["c"])
                    k = float(params["k"])
                    lam = float(params["lambda"])
                    with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
                        norm = max(float(stats.burr12.cdf(cutoff + 0.5, c=c, d=k, scale=lam)), 1e-12)
                        yc = np.clip(stats.burr12.cdf(x_grid, c=c, d=k, scale=lam) / norm, 0.0, 1.0)
                    ax.plot(
                        x_grid,
                        yc,
                        linestyle="--",
                        linewidth=1.8,
                        color="#C85A17",
                        label=f"Burr XII (c={c:.2f}, k={k:.2f}, λ={lam:.2f})",
                    )
                elif m_name == "lognormal":
                    sig = float(params["sigma"])
                    sc = float(params["scale"])
                    norm = max(float(stats.lognorm.cdf(cutoff + 0.5, s=sig, scale=sc)), 1e-12)
                    yc = np.clip(stats.lognorm.cdf(x_grid, s=sig, scale=sc) / norm, 0.0, 1.0)
                    ax.plot(
                        x_grid,
                        yc,
                        linestyle=":",
                        linewidth=1.5,
                        color="#64748B",
                        label="LogNormal",
                    )
    else:
        ax.text(0.5, 0.5, "No call-graph size samples available", ha="center", va="center")

    ax.set_title(f"Luo Fig. 3a Style: Call Graph Size CDF ({scope_note})", fontsize=10)
    ax.set_xlabel("Unique Microservices per Trace")
    ax.set_ylabel("CDF")
    ax.set_ylim(0.0, 1.05)
    ax.grid(True, linestyle="--", alpha=0.4)
    if clean_sizes:
        ax.legend(loc="lower right", fontsize=8)
    return _save_figure(fig, fig_path)


def _plot_fig3b(
    fig_path: Path,
    *,
    depths: Sequence[int] | None,
    scope_note: str,
) -> Path:
    fig = Figure(figsize=(6.4, 4.2))
    ax = fig.add_subplot(111)
    clean_depths = [int(d) for d in (depths or ()) if int(d) >= 1]
    if clean_depths:
        vals, counts = np.unique(np.asarray(clean_depths, dtype=int), return_counts=True)
        pcts = counts / float(len(clean_depths)) * 100.0
        ax.bar(vals, pcts, color="#1B365D", alpha=0.85, width=0.65)
        ax.plot(vals, np.cumsum(pcts), color="#C85A17", marker="o", linewidth=1.6, label="Cumulative %")
        ax.legend(loc="center right", fontsize=8)
    else:
        ax.text(0.5, 0.5, "No call-graph depth samples available", ha="center", va="center")

    ax.set_title(f"Luo Fig. 3b Style: Call Graph Depth Distribution ({scope_note})", fontsize=10)
    ax.set_xlabel("Call Depth (Tiers)")
    ax.set_ylabel("Share (%)")
    ax.grid(True, linestyle="--", alpha=0.4)
    return _save_figure(fig, fig_path)


def _plot_fig4(
    fig_path: Path,
    *,
    four_curve_degrees: Mapping[str, Any] | None,
    scope_note: str,
) -> Path:
    fig = Figure(figsize=(6.4, 4.2))
    ax = fig.add_subplot(111)
    plotted = False

    if four_curve_degrees:
        curve_specs = [
            ("aggregate_out_degree", "Out-degree (aggregate graph)", "#1B365D", "--"),
            ("aggregate_in_degree", "In-degree (aggregate graph)", "#C85A17", "-."),
            ("per_trace_out_degree", "Out-degree (per-trace)", "#2E6F95", ":"),
            ("per_trace_in_degree", "In-degree (per-trace)", "#475569", "-"),
        ]
        curves = four_curve_degrees.get("curves", {})
        for key, label, color, ls in curve_specs:
            vals = (
                curves.get(key, {}).get("values")
                if isinstance(curves.get(key), Mapping)
                else four_curve_degrees.get(key)
            )
            if vals:
                arr = np.sort(np.asarray(vals, dtype=float))
                u, c = np.unique(arr, return_counts=True)
                cdf = np.cumsum(c) / float(len(arr))
                ax.step(u, cdf, where="post", linestyle=ls, linewidth=1.8, color=color, label=label)
                plotted = True

    if not plotted:
        ax.text(0.5, 0.5, "No degree curves provided for this snapshot", ha="center", va="center")
    else:
        ax.legend(loc="lower right", fontsize=8)

    ax.set_title(f"Luo Fig. 4 Style: 4-Curve Degree CDF ({scope_note})", fontsize=10)
    ax.set_xlabel("In-Degree or Out-Degree")
    ax.set_ylabel("CDF")
    ax.set_ylim(0.0, 1.05)
    ax.grid(True, linestyle="--", alpha=0.4)
    return _save_figure(fig, fig_path)


def _plot_fig8b(
    fig_path: Path,
    *,
    comm_8b: Sequence[Mapping[str, Any]] | Mapping[str, Any] | None,
    scope_note: str,
) -> Path:
    fig = Figure(figsize=(6.8, 4.4))
    ax = fig.add_subplot(111)

    d1_note: str | None = None
    if isinstance(comm_8b, Mapping) and "depth_ge_2_overall" in comm_8b:
        d1 = comm_8b.get("depth_1_summary")
        if isinstance(d1, Mapping) and int(d1.get("total_calls", 0) or 0) > 0:
            d1_note = (
                f"Depth=1 baseline: HTTP {float(d1.get('http_share', 0.0) or 0.0) * 100.0:.1f}% "
                f"(n={int(d1.get('http_call_count', 0) or 0):,})"
            )
        entries = _extract_comm_8b_entries(comm_8b.get("depth_ge_2_overall"))
    else:
        raw_entries = _extract_comm_8b_entries(comm_8b)
        d1_items = [e for e in raw_entries if "depth=1" in e[0]]
        non_d1 = [e for e in raw_entries if "depth=1" not in e[0]]
        if d1_items and non_d1:
            d1_note = f"Depth=1 HTTP: {d1_items[0][1] * 100.0:.1f}% (n={d1_items[0][2]:,})"
            entries = non_d1
        else:
            entries = raw_entries

    if entries:
        labels = [e[0] for e in entries]
        pcts = [e[1] * 100.0 for e in entries]
        x_pos = np.arange(len(labels))
        palette = ["#1B365D", "#C85A17", "#2E7D32", "#6A1B9A", "#00838F", "#5D4037"]
        colors = [palette[i % len(palette)] for i in range(len(labels))]
        bars = ax.bar(x_pos, pcts, color=colors, width=0.6)
        ax.bar_label(bars, fmt="%.1f%%", fontsize=8, padding=2)
        ax.set_xticks(x_pos)
        ax.set_xticklabels(labels, rotation=20, ha="right", fontsize=8)
        ax.set_ylim(0.0, max(105.0, max(pcts, default=0.0) * 1.15))
    else:
        ax.text(0.5, 0.5, "No communication breakdown data available", ha="center", va="center")

    title = f"Luo Fig. 8b Style: Depth >= 2 Communication Breakdown ({scope_note})"
    ax.set_title(title, fontsize=10)
    if d1_note:
        ax.text(
            0.98,
            0.94,
            d1_note,
            transform=ax.transAxes,
            ha="right",
            va="top",
            fontsize=8,
            bbox={"boxstyle": "round,pad=0.3", "facecolor": "#F4F6F9", "edgecolor": "#B0BEC5"},
        )
    ax.set_ylabel("Share within Depth >= 2 (%)")
    ax.grid(True, axis="y", linestyle="--", alpha=0.4)
    return _save_figure(fig, fig_path)


def export_luo_2021_comparison_tables(
    *,
    tables_dir: str | Path | None = None,
    output_dir: str | Path | None = None,
    size_fit: Mapping[str, Any] | None = None,
    sizes: Sequence[int] | None = None,
    depths: Sequence[int] | None = None,
    comm_8b: Sequence[Mapping[str, Any]] | Mapping[str, Any] | None = None,
    load_concentration: Mapping[str, Any] | None = None,
    centrality_rows: Sequence[Mapping[str, Any]] | None = None,
    sensitivity: Mapping[str, Any] | None = None,
    telemetry_association: Mapping[str, Any] | None = None,
    scope_note: str = "synthetic_or_sample_validation",
) -> dict[str, str]:
    """Export CSV and LaTeX tables comparing IE212 observations against Luo et al. (2021)."""
    tab_root = _resolve_table_dir(tables_dir, output_dir)
    tab_root.mkdir(parents=True, exist_ok=True)

    fit_payload = size_fit
    clean_sizes = [int(s) for s in (sizes or ()) if int(s) >= 1]
    if fit_payload is None and len(clean_sizes) >= 10:
        from ie212.graphs.analysis import fit_discrete_size_distributions

        fit_payload = fit_discrete_size_distributions(clean_sizes, truncate_quantile=0.99)

    clean_depths = [int(d) for d in (depths or ()) if int(d) >= 1]
    obs_depth_mean = float(np.mean(clean_depths)) if clean_depths else float("nan")
    obs_depth_std = float(np.std(clean_depths)) if clean_depths else float("nan")

    burr_model = None
    if fit_payload and fit_payload.get("models"):
        burr_model = next(
            (m for m in fit_payload["models"] if m.get("model") == "burr12"), None
        )

    burr_c = (
        f"{float(burr_model['params']['c']):.4f}" if burr_model else "N/A"
    )
    burr_lam = (
        f"{float(burr_model['params']['lambda']):.4f}" if burr_model else "N/A"
    )
    burr_k = (
        f"{float(burr_model['params']['k']):.4f}" if burr_model else "N/A"
    )
    obs_best_model = str(fit_payload.get("best_by_aic", "N/A")) if fit_payload else "N/A"

    top5_share = (
        f"{float(load_concentration.get('top_shares', {}).get('top_5pct', 0.0)):.4f}"
        if load_concentration and load_concentration.get("top_shares")
        else "N/A"
    )
    gini_val = (
        f"{float(load_concentration.get('gini', 0.0)):.4f}"
        if load_concentration is not None
        else "N/A"
    )

    comm_entries = _extract_comm_8b_entries(comm_8b)
    comm_summary = (
        "; ".join(f"{name}={share * 100.0:.2f}%" for name, share, _ in comm_entries)
        if comm_entries
        else "N/A"
    )

    comparison_rows = [
        (
            "Call-graph size distribution (Burr XII c)",
            burr_c,
            f"{LUO_2021_REFERENCE['burr12_c']:.2f}",
            f"Best AIC={obs_best_model}; {scope_note}",
        ),
        (
            "Call-graph size distribution (Burr XII lambda)",
            burr_lam,
            f"{LUO_2021_REFERENCE['burr12_lambda']:.2f}",
            f"99th pct cutoff={fit_payload.get('cutoff_value', 'N/A') if fit_payload else 'N/A'}",
        ),
        (
            "Call-graph size distribution (Burr XII k)",
            burr_k,
            f"{LUO_2021_REFERENCE['burr12_k']:.2f}",
            "Discrete integer-grid MLE",
        ),
        (
            "Call-graph depth mean",
            f"{obs_depth_mean:.4f}" if math.isfinite(obs_depth_mean) else "N/A",
            f"{LUO_2021_REFERENCE['depth_mean']:.2f}",
            f"n_traces={len(clean_depths)}; {scope_note}",
        ),
        (
            "Call-graph depth std",
            f"{obs_depth_std:.4f}" if math.isfinite(obs_depth_std) else "N/A",
            f"{LUO_2021_REFERENCE['depth_std']:.2f}",
            "Different window/cohort from 7-day Luo paper",
        ),
        (
            "Top 5% service call share (load inequality)",
            top5_share,
            f"{LUO_2021_REFERENCE['top_5pct_call_share']:.2f}",
            f"Gini={gini_val}; {scope_note}",
        ),
        (
            "Communication breakdown (Fig. 8b)",
            comm_summary,
            "RPC/MQ/IP(S2D)/IP(S2M)/IP(S^2)",
            scope_note,
        ),
    ]

    exported: dict[str, str] = {}

    comp_csv = tab_root / "luo_2021_comparison.csv"
    with comp_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["metric", "ie212_observed", "luo_2021_reference", "notes"])
        for row in comparison_rows:
            writer.writerow(row)
    _validate_no_windows_paths(comp_csv.read_text(encoding="utf-8"))
    exported["luo_2021_comparison_csv"] = str(comp_csv)

    comp_tex = tab_root / "luo_2021_comparison.tex"
    tex_lines = [
        f"% Scope: {scope_note} (do not equate short/synthetic window with 7-day Luo et al. 2021)",
        r"\begin{tabular}{llll}",
        r"\hline",
        r"Metric & IE212 Observed & Luo et al. (2021) & Scope / Notes \\",
        r"\hline",
    ]
    for metric, obs_val, luo_val, note in comparison_rows:
        tex_lines.append(
            f"{_tex_escape(metric)} & {_tex_escape(obs_val)} & {_tex_escape(luo_val)} & {_tex_escape(note)} \\\\"
        )
    tex_lines.extend([r"\hline", r"\end{tabular}", ""])
    tex_content = "\n".join(tex_lines)
    _validate_no_windows_paths(tex_content)
    comp_tex.write_text(tex_content, encoding="utf-8", newline="\n")
    exported["luo_2021_comparison_tex"] = str(comp_tex)

    if fit_payload and fit_payload.get("models"):
        fit_csv = tab_root / "rq1_size_distribution_fit.csv"
        with fit_csv.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(
                ["model", "n_params", "log_likelihood", "aic", "discrete_ks", "converged", "params", "scope_note"]
            )
            for m in fit_payload["models"]:
                writer.writerow(
                    [
                        m["model"],
                        m["n_params"],
                        f"{float(m['log_likelihood']):.6f}",
                        f"{float(m['aic']):.6f}",
                        f"{float(m['discrete_ks']):.6f}",
                        bool(m.get("converged", m.get("success", False))),
                        "; ".join(f"{k}={float(v):.4f}" for k, v in m["params"].items()),
                        scope_note,
                    ]
                )
        exported["size_fit_csv"] = str(fit_csv)

        fit_tex = tab_root / "rq1_size_distribution_fit.tex"
        fit_tex_lines = [
            f"% Discrete size distribution comparison ({scope_note})",
            r"\begin{tabular}{lrrrrl}",
            r"\hline",
            r"Model & $p$ & Log-Lik & AIC & Discrete KS & Converged \\",
            r"\hline",
        ]
        for m in fit_payload["models"]:
            fit_tex_lines.append(
                f"{_tex_escape(m['model'])} & {int(m['n_params'])} & "
                f"{float(m['log_likelihood']):.4f} & {float(m['aic']):.4f} & "
                f"{float(m['discrete_ks']):.4f} & {bool(m.get('converged', m.get('success', False)))} \\\\"
            )
        fit_tex_lines.extend([r"\hline", r"\end{tabular}", ""])
        fit_tex_txt = "\n".join(fit_tex_lines)
        _validate_no_windows_paths(fit_tex_txt)
        fit_tex.write_text(fit_tex_txt, encoding="utf-8", newline="\n")
        exported["size_fit_tex"] = str(fit_tex)

    if centrality_rows:
        cent_csv = tab_root / "rq1_service_centrality.csv"
        sorted_rows = sorted(
            centrality_rows,
            key=lambda r: (-float(r.get("pagerank", 0.0)), str(r.get("service_id", ""))),
        )
        with cent_csv.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(
                [
                    "snapshot_name",
                    "service_id",
                    "in_degree",
                    "out_degree",
                    "total_degree",
                    "pagerank",
                    "approx_betweenness",
                    "kcore",
                ]
            )
            for r in sorted_rows:
                writer.writerow(
                    [
                        r.get("snapshot_name", ""),
                        r.get("service_id", ""),
                        int(r.get("in_degree", 0)),
                        int(r.get("out_degree", 0)),
                        int(r.get("total_degree", 0)),
                        f"{float(r.get('pagerank', 0.0)):.8f}",
                        f"{float(r.get('approx_betweenness', 0.0)):.8f}",
                        int(r.get("kcore", 0)),
                    ]
                )
        exported["centrality_csv"] = str(cent_csv)

    if sensitivity:
        sens_csv = tab_root / "rq1_sensitivity.csv"
        with sens_csv.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(
                [
                    "dimension",
                    "variant",
                    "count_primary",
                    "count_secondary",
                    "mean_metric",
                    "secondary_metric",
                    "tail_or_concentration",
                    "scope_note",
                ]
            )
            for tv in sensitivity.get("topology_variants", ()):
                writer.writerow(
                    [
                        "topology",
                        tv.get("variant", ""),
                        int(tv.get("node_count", 0)),
                        int(tv.get("edge_count", 0)),
                        f"{float(tv.get('mean_total_degree', 0.0)):.4f}",
                        int(tv.get("max_total_degree", 0)),
                        f"gini={float(tv.get('gini_in_calls', 0.0)):.4f}; top5={float(tv.get('top_5pct_in_call_share', 0.0)):.4f}",
                        scope_note,
                    ]
                )
            for tc in sensitivity.get("trace_completeness_variants", ()):
                writer.writerow(
                    [
                        "trace_completeness",
                        tc.get("cohort", ""),
                        int(tc.get("trace_count", 0)),
                        0,
                        f"{float(tc.get('size_mean', 0.0)):.4f}",
                        f"p95={float(tc.get('size_p95', 0.0)):.2f}",
                        f"depth_mean={float(tc.get('depth_mean', 0.0)):.4f}; std={float(tc.get('depth_std', 0.0)):.4f}",
                        scope_note,
                    ]
                )
            pc = sensitivity.get("partition_convergence") or {}
            if pc.get("available"):
                tot_parts = int(pc.get("total_partitions", 0))
                for step in pc.get("steps", ()):
                    frac = float(step.get("fraction", 0.0))
                    writer.writerow(
                        [
                            "partition_convergence",
                            f"partitions_{int(round(frac * 100))}pct",
                            int(step.get("trace_count", 0)),
                            int(step.get("partition_count", 0)),
                            f"{float(step.get('size_mean', 0.0)):.4f}",
                            f"depth_mean={float(step.get('depth_mean', 0.0)):.4f}",
                            f"partitions={int(step.get('partition_count', 0))}/{tot_parts}",
                            scope_note,
                        ]
                    )
        exported["sensitivity_csv"] = str(sens_csv)

        sens_tex = tab_root / "rq1_sensitivity.tex"
        stex_lines = [
            f"% RQ1 sensitivity analysis ({scope_note})",
            r"\begin{tabular}{llrrll}",
            r"\hline",
            r"Dimension & Variant & Primary Count & Secondary Count & Mean Metric & Tail / Notes \\",
            r"\hline",
        ]
        for tv in sensitivity.get("topology_variants", ()):
            stex_lines.append(
                f"Topology & {_tex_escape(tv.get('variant', ''))} & {int(tv.get('node_count', 0))} & "
                f"{int(tv.get('edge_count', 0))} & {float(tv.get('mean_total_degree', 0.0)):.4f} & "
                f"Top-5\\%={float(tv.get('top_5pct_in_call_share', 0.0)):.4f} \\\\"
            )
        for tc in sensitivity.get("trace_completeness_variants", ()):
            stex_lines.append(
                f"Trace cohort & {_tex_escape(tc.get('cohort', ''))} & {int(tc.get('trace_count', 0))} & "
                f"-- & {float(tc.get('size_mean', 0.0)):.4f} & "
                f"Depth={float(tc.get('depth_mean', 0.0)):.4f} \\\\"
            )
        pc = sensitivity.get("partition_convergence") or {}
        if pc.get("available"):
            tot_parts = int(pc.get("total_partitions", 0))
            for step in pc.get("steps", ()):
                frac = float(step.get("fraction", 0.0))
                vname = f"partitions_{int(round(frac * 100))}pct"
                stex_lines.append(
                    f"Partition conv. & {_tex_escape(vname)} & {int(step.get('trace_count', 0))} & "
                    f"{int(step.get('partition_count', 0))} & {float(step.get('size_mean', 0.0)):.4f} & "
                    f"Depth={float(step.get('depth_mean', 0.0)):.4f} ({int(step.get('partition_count', 0))}/{tot_parts} parts) \\\\"
                )
        stex_lines.extend([r"\hline", r"\end{tabular}", ""])
        sens_tex_txt = "\n".join(stex_lines)
        _validate_no_windows_paths(sens_tex_txt)
        sens_tex.write_text(sens_tex_txt, encoding="utf-8", newline="\n")
        exported["sensitivity_tex"] = str(sens_tex)

    if telemetry_association and telemetry_association.get("status") == "ok" and int(telemetry_association.get("matched_service_count", 0)) > 0:
        n_match = int(telemetry_association.get("matched_service_count", 0))
        n_cent = int(telemetry_association.get("centrality_service_count", 0))
        n_telem = int(telemetry_association.get("telemetry_service_count", 0))

        corr_csv = tab_root / "rq1_centrality_telemetry_correlation.csv"
        with corr_csv.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(
                [
                    "centrality_metric",
                    "telemetry_metric",
                    "n_matched",
                    "spearman_rho",
                    "p_value",
                    "p_holm",
                    "matched_over_centrality",
                    "matched_over_telemetry",
                    "scope_note",
                ]
            )
            for cr in telemetry_association.get("correlations", ()):
                writer.writerow(
                    [
                        cr.get("centrality_metric", ""),
                        cr.get("telemetry_metric", ""),
                        int(cr.get("n_matched", 0)),
                        f"{float(cr.get('spearman_rho', 0.0)):.6f}",
                        f"{float(cr.get('p_value', 1.0)):.6e}",
                        f"{float(cr.get('p_holm', 1.0)):.6e}",
                        f"{n_match}/{n_cent}",
                        f"{n_match}/{n_telem}",
                        scope_note,
                    ]
                )
        exported["centrality_telemetry_corr_csv"] = str(corr_csv)

        tier_csv = tab_root / "rq1_centrality_tier_telemetry.csv"
        with tier_csv.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(
                [
                    "tier",
                    "service_count",
                    "median_pagerank",
                    "mean_mcr",
                    "median_mcr",
                    "mean_rt_ms",
                    "median_rt_ms",
                    "mean_cpu",
                    "mean_mem",
                    "scope_note",
                ]
            )
            for tr in telemetry_association.get("tier_summary", ()):
                def _fmt(val: Any, prec: int = 4) -> str:
                    return "" if val is None else f"{float(val):.{prec}f}"

                writer.writerow(
                    [
                        tr.get("tier", ""),
                        int(tr.get("service_count", 0)),
                        _fmt(tr.get("median_pagerank"), 6),
                        _fmt(tr.get("mean_mcr"), 4),
                        _fmt(tr.get("median_mcr"), 4),
                        _fmt(tr.get("mean_rt_ms"), 4),
                        _fmt(tr.get("median_rt_ms"), 4),
                        _fmt(tr.get("mean_cpu"), 4),
                        _fmt(tr.get("mean_mem"), 4),
                        scope_note,
                    ]
                )
        exported["centrality_telemetry_tier_csv"] = str(tier_csv)

        t36_tex = tab_root / "rq1_centrality_telemetry.tex"
        t36_lines = [
            f"% RQ1 T36 Centrality vs Telemetry (non-causal descriptive association; matched={n_match}/{n_cent} cent, {n_match}/{n_telem} telem; {scope_note})",
            r"\begin{tabular}{lrrrrr}",
            r"\hline",
            r"PageRank Tier & Services & Mean MCR & Mean RT (ms) & Mean CPU & Mean Mem \\",
            r"\hline",
        ]
        for tr in telemetry_association.get("tier_summary", ()):
            def _tf(val: Any, prec: int = 3) -> str:
                return "--" if val is None else f"{float(val):.{prec}f}"

            t36_lines.append(
                f"{_tex_escape(tr.get('tier', ''))} & {int(tr.get('service_count', 0))} & "
                f"{_tf(tr.get('mean_mcr'), 3)} & {_tf(tr.get('mean_rt_ms'), 3)} & "
                f"{_tf(tr.get('mean_cpu'), 4)} & {_tf(tr.get('mean_mem'), 4)} \\\\"
            )
        t36_lines.extend([r"\hline", r"\end{tabular}", ""])
        t36_tex_txt = "\n".join(t36_lines)
        _validate_no_windows_paths(t36_tex_txt)
        t36_tex.write_text(t36_tex_txt, encoding="utf-8", newline="\n")
        exported["centrality_telemetry_tex"] = str(t36_tex)

    return exported


def _plot_centrality_telemetry(
    fig_path: Path,
    *,
    telemetry_association: Mapping[str, Any],
    scope_note: str,
) -> Path:
    fig = Figure(figsize=(8.4, 3.8))
    ax1 = fig.add_subplot(121)
    ax2 = fig.add_subplot(122)
    tiers = list(telemetry_association.get("tier_summary", ()))
    labels = [f"{tr.get('tier', '').replace('_pagerank', '')}\n(n={int(tr.get('service_count', 0))})" for tr in tiers]
    mcrs = [0.0 if tr.get("mean_mcr") is None else float(tr["mean_mcr"]) for tr in tiers]
    rts = [0.0 if tr.get("mean_rt_ms") is None else float(tr["mean_rt_ms"]) for tr in tiers]
    xs = np.arange(len(tiers))

    ax1.bar(xs, mcrs, color="#1B365D", alpha=0.88, width=0.58)
    ax1.set_xticks(xs)
    ax1.set_xticklabels(labels, fontsize=8)
    ax1.set_ylabel("Mean Traffic (providerRPC MCR)")
    ax1.set_title("Traffic by PageRank Tier", fontsize=9.5)
    ax1.grid(True, axis="y", linestyle="--", alpha=0.35)

    ax2.bar(xs, rts, color="#C85A17", alpha=0.88, width=0.58)
    ax2.set_xticks(xs)
    ax2.set_xticklabels(labels, fontsize=8)
    ax2.set_ylabel("Mean Minute RPC RT (ms)")
    ax2.set_title("Mean Latency by PageRank Tier", fontsize=9.5)
    ax2.grid(True, axis="y", linestyle="--", alpha=0.35)

    n_m = int(telemetry_association.get("matched_service_count", 0))
    n_c = int(telemetry_association.get("centrality_service_count", 0))
    n_t = int(telemetry_association.get("telemetry_service_count", 0))
    fig.suptitle(
        f"RQ1 Centrality vs. Service Telemetry (Non-Causal; Matched={n_m}/{n_c} Graph, {n_m}/{n_t} Telemetry; {scope_note})",
        fontsize=9.5,
    )
    fig.tight_layout()
    return _save_figure(fig, fig_path)


def generate_rq1_report_artifacts(
    *,
    figures_dir: str | Path | None = None,
    tables_dir: str | Path | None = None,
    output_dir: str | Path | None = None,
    size_fit: Mapping[str, Any] | None = None,
    sizes: Sequence[int] | None = None,
    depths: Sequence[int] | None = None,
    comm_8b: Sequence[Mapping[str, Any]] | Mapping[str, Any] | None = None,
    four_curve_degrees: Mapping[str, Any] | None = None,
    centrality_rows: Sequence[Mapping[str, Any]] | None = None,
    load_concentration: Mapping[str, Any] | None = None,
    sensitivity: Mapping[str, Any] | None = None,
    telemetry_association: Mapping[str, Any] | None = None,
    scope_note: str = "synthetic_or_sample_validation",
) -> dict[str, Any]:
    """Generate all four Luo et al. (2021) RQ1 figures plus CSV/LaTeX comparison tables."""
    fig_root, tab_root = _resolve_fig_and_table_dirs(figures_dir, tables_dir, output_dir)
    fig_root.mkdir(parents=True, exist_ok=True)
    tab_root.mkdir(parents=True, exist_ok=True)

    fig3a = _plot_fig3a(
        fig_root / "luo_fig3a_callgraph_size_burr_fit.png",
        sizes=sizes,
        size_fit=size_fit,
        scope_note=scope_note,
    )
    fig3b = _plot_fig3b(
        fig_root / "luo_fig3b_callgraph_depth_cdf.png",
        depths=depths,
        scope_note=scope_note,
    )
    fig4 = _plot_fig4(
        fig_root / "luo_fig4_degree_4curves.png",
        four_curve_degrees=four_curve_degrees,
        scope_note=scope_note,
    )
    fig8b = _plot_fig8b(
        fig_root / "luo_fig8b_comm_breakdown.png",
        comm_8b=comm_8b,
        scope_note=scope_note,
    )

    figures_dict: dict[str, str] = {
        "fig3a": str(fig3a),
        "fig3b": str(fig3b),
        "fig4": str(fig4),
        "fig8b": str(fig8b),
    }
    if telemetry_association and telemetry_association.get("status") == "ok" and telemetry_association.get("tier_summary"):
        fig_t36 = _plot_centrality_telemetry(
            fig_root / "rq1_centrality_vs_latency_load.png",
            telemetry_association=telemetry_association,
            scope_note=scope_note,
        )
        figures_dict["centrality_telemetry"] = str(fig_t36)

    tables = export_luo_2021_comparison_tables(
        tables_dir=tab_root,
        size_fit=size_fit,
        sizes=sizes,
        depths=depths,
        comm_8b=comm_8b,
        load_concentration=load_concentration,
        centrality_rows=centrality_rows,
        sensitivity=sensitivity,
        telemetry_association=telemetry_association,
        scope_note=scope_note,
    )

    return {
        "scope_note": scope_note,
        "figures_dir": str(fig_root),
        "tables_dir": str(tab_root),
        "figures": figures_dict,
        "tables": tables,
    }
