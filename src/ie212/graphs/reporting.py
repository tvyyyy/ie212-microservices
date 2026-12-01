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
    fig = Figure(figsize=(6.4, 4.2))
    ax = fig.add_subplot(111)
    entries = _extract_comm_8b_entries(comm_8b)
    if entries:
        labels = [e[0] for e in entries]
        pcts = [e[1] * 100.0 for e in entries]
        x_pos = np.arange(len(labels))
        colors = ["#1B365D" if i % 2 == 0 else "#C85A17" for i in range(len(labels))]
        ax.bar(x_pos, pcts, color=colors, width=0.6)
        ax.set_xticks(x_pos)
        ax.set_xticklabels(labels, rotation=20, ha="right", fontsize=8)
    else:
        ax.text(0.5, 0.5, "No communication breakdown data available", ha="center", va="center")

    ax.set_title(f"Luo Fig. 8b Style: Communication Paradigm Share ({scope_note})", fontsize=10)
    ax.set_ylabel("Share (%)")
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
        "; ".join(f"{name}={share * 100.0:.2f}%" for name, share, _ in comm_entries[:5])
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

    return exported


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

    tables = export_luo_2021_comparison_tables(
        tables_dir=tab_root,
        size_fit=size_fit,
        sizes=sizes,
        depths=depths,
        comm_8b=comm_8b,
        load_concentration=load_concentration,
        centrality_rows=centrality_rows,
        scope_note=scope_note,
    )

    return {
        "scope_note": scope_note,
        "figures_dir": str(fig_root),
        "tables_dir": str(tab_root),
        "figures": {
            "fig3a": str(fig3a),
            "fig3b": str(fig3b),
            "fig4": str(fig4),
            "fig8b": str(fig8b),
        },
        "tables": tables,
    }
