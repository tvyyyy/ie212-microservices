"""Pure artifact loaders and provenance checks for the IE212 Streamlit dashboard."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

DEFAULT_T06_SAMPLE_METRICS: list[dict[str, Any]] = [
    {"dataset": "Node (sample)", "rows": 275_356, "notes": "30s cadence; clean host IDs"},
    {"dataset": "MSResource (sample)", "rows": 2_023_518, "notes": "30s cadence; aligned factor 1.0"},
    {"dataset": "MSRTQps (sample)", "rows": 5_790_196, "notes": "60s cadence; 246,620 HTTP_MCR==HTTP_RT"},
    {"dataset": "CASPER CallGraph (5 parts)", "rows": 2_443_480, "notes": "51,956 traces; 45.66% negative MQ RT"},
]

DEFAULT_T10_ACCEPTANCE_METRICS: list[dict[str, Any]] = [
    {"check": "Node minute rows", "observed": "144,234", "status": "0 quarantine"},
    {"check": "MSResource minute rows", "observed": "1,059,938", "status": "0 quarantine"},
    {"check": "Metric -> MSResource key coverage", "observed": "1,057,824 / 1,058,011 (99.98%)", "status": "PASS"},
    {"check": "MSResource -> Node host join", "observed": "1,059,938 / 1,059,938 (100%)", "status": "PASS"},
    {"check": "Row multiplication factor", "observed": "1.0", "status": "PASS"},
]


def _read_json_optional(path: Path) -> dict[str, Any] | list[Any] | None:
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def _read_csv_optional(path: Path) -> pd.DataFrame | None:
    if not path.is_file():
        return None
    try:
        return pd.read_csv(path)
    except Exception:  # noqa: BLE001
        return None


def _read_text_optional(path: Path) -> str | None:
    if not path.is_file():
        return None
    try:
        return path.read_text(encoding="utf-8")
    except OSError:
        return None


def load_predictions_preview(
    models_dir: Path,
    *,
    service_id: str | None = None,
    limit: int = 2000,
) -> tuple[list[str], pd.DataFrame]:
    """Load available test service IDs and a bounded prediction slice via DuckDB."""
    pred_path = models_dir / "predictions.parquet"
    if not pred_path.is_file():
        pred_path = models_dir / "predictions_test_only.parquet"
    if not pred_path.is_file():
        return [], pd.DataFrame()

    lit = "'" + pred_path.resolve().as_posix().replace("'", "''") + "'"
    con = duckdb.connect(":memory:")
    try:
        cols = {
            str(r[0])
            for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet({lit})").fetchall()
        }
        split_filter = "split = 'test'" if "split" in cols else "TRUE"
        svcs = [
            str(r[0])
            for r in con.execute(
                f"SELECT DISTINCT service_id FROM read_parquet({lit}) WHERE {split_filter} ORDER BY 1 LIMIT 200"
            ).fetchall()
        ]
        target_svc = service_id if (service_id in svcs) else (svcs[0] if svcs else None)
        if target_svc is None:
            return [], pd.DataFrame()
        svc_lit = "'" + target_svc.replace("'", "''") + "'"
        df = con.execute(
            f"""
            SELECT service_id, target_minute, model_name, feature_set, y_true, y_pred
            FROM read_parquet({lit})
            WHERE {split_filter} AND service_id = {svc_lit}
            ORDER BY target_minute, model_name, feature_set
            LIMIT {max(1, int(limit))}
            """
        ).fetchdf()
        return svcs, df
    finally:
        con.close()


_STAGE_SUBDIRS: tuple[str, ...] = (
    "gold",
    "graphs",
    "features",
    "models",
    "evaluation",
    "benchmarks",
)


def resolve_artifacts_root(artifacts_dir: str | Path) -> Path:
    """Resolve production (`full12h`) or fallback (`lakehouse_fallback`) stage artifact root."""
    raw = Path(artifacts_dir)
    if raw == Path("artifacts") or raw.name == "artifacts":
        for candidate in (raw / "full12h", raw / "lakehouse_fallback", raw):
            if candidate.is_dir() and any((candidate / sub).is_dir() for sub in _STAGE_SUBDIRS):
                return candidate
    return raw


def _detect_scope_banner(jsons: list[dict[str, Any] | list[Any] | None]) -> str:
    scopes: list[str] = []
    for item in jsons:
        if isinstance(item, dict) and item.get("scope_note"):
            scopes.append(str(item["scope_note"]))
    if not scopes:
        return "pending_production_run"
    if any("12h" in s or "full" in s for s in scopes):
        return scopes[0]
    return scopes[0]


def load_dashboard_bundle(
    *,
    artifacts_dir: str | Path = "artifacts",
    reports_dir: str | Path = "reports",
) -> dict[str, Any]:
    """Discover JSON, Markdown, CSV, PNG, and Parquet artifacts cleanly without failing on missing stages."""
    art = resolve_artifacts_root(artifacts_dir)
    rep = Path(reports_dir)
    gold_dir = art / "gold"
    graphs_dir = art / "graphs"
    features_dir = art / "features"
    models_dir = art / "models"
    eval_dir = art / "evaluation"
    bench_dir = art / "benchmarks"

    tab_candidates = [rep / "tables", graphs_dir / "tables", eval_dir / "tables", bench_dir / "tables"]
    fig_candidates = [rep / "figures", graphs_dir / "figures", eval_dir / "figures", bench_dir / "figures"]

    def _first_existing(rel: str, roots: list[Path]) -> Path | None:
        for r in roots:
            p = r / rel
            if p.is_file():
                return p
        return None

    rq1_summary = _read_json_optional(graphs_dir / "rq1_summary.json")
    rq1_sensitivity = _read_json_optional(graphs_dir / "rq1_sensitivity.json")
    rq1_telemetry = _read_json_optional(graphs_dir / "rq1_centrality_telemetry.json")
    feature_manifest = _read_json_optional(features_dir / "feature_manifest.json")
    training_summary = _read_json_optional(models_dir / "training_summary.json")
    rq2_summary = _read_json_optional(eval_dir / "rq2_evaluation_summary.json")
    rq3_summary = _read_json_optional(bench_dir / "rq3_summary.json")
    rq3_equiv = _read_json_optional(bench_dir / "rq3_equivalence_check.json")
    split_boundaries = _read_json_optional(gold_dir / "split_boundaries.json")
    grid_stats = _read_json_optional(gold_dir / "grid_stats.json")
    cohort_loss = _read_json_optional(gold_dir / "cohort_loss.json")

    gate_t45a_md = _read_text_optional(rep / "data_quality" / "stage_gate_t45a.md") or _read_text_optional(
        gold_dir / "stage_gate_t45a.md"
    )
    gate_t45b_md = _read_text_optional(eval_dir / "stage_gate_t45b.md") or _read_text_optional(
        rep / "data_quality" / "stage_gate_t45b.md"
    )

    csv_paths = {
        "rq1_trace_profile": rep / "tables" / "rq1_bronze_trace_profile.csv",
        "rq1_dependencies": rep / "tables" / "rq1_observed_dependencies.csv",
        "t36_degree_sample": rep / "tables" / "t36_degree_t10_0_600000ms.csv",
        "luo_comparison": _first_existing("luo_2021_comparison.csv", tab_candidates),
        "rq1_sensitivity": _first_existing("rq1_sensitivity.csv", tab_candidates),
        "rq1_centrality": _first_existing("rq1_service_centrality.csv", tab_candidates),
        "rq1_centrality_corr": _first_existing("rq1_centrality_telemetry_correlation.csv", tab_candidates),
        "rq1_centrality_tiers": _first_existing("rq1_centrality_tier_telemetry.csv", tab_candidates),
        "rq2_metrics": _first_existing("rq2_metrics_summary.csv", tab_candidates),
        "rq2_ablation": _first_existing("rq2_ablation_tests.csv", tab_candidates),
        "rq3_summary": _first_existing("rq3_benchmark_summary.csv", tab_candidates),
    }
    tables = {k: _read_csv_optional(p) if p else None for k, p in csv_paths.items()}

    figure_names = [
        "luo_fig3a_callgraph_size_burr_fit.png",
        "luo_fig3b_callgraph_depth_cdf.png",
        "luo_fig4_degree_4curves.png",
        "luo_fig8b_comm_breakdown.png",
        "rq1_centrality_vs_latency_load.png",
        "rq2_ablation_mae_bar.png",
        "rq2_spike_regime_comparison.png",
        "rq2_feature_importance_top15.png",
        "rq3_latency_by_fraction.png",
        "rq3_peak_rss_by_fraction.png",
        "rq3_core_scaling_speedup.png",
    ]
    figures = {name: _first_existing(name, fig_candidates) for name in figure_names}

    svcs, pred_preview = load_predictions_preview(models_dir)
    scope_banner = _detect_scope_banner([rq1_summary, rq2_summary, rq3_summary])

    return {
        "scope_banner": scope_banner,
        "artifacts_dir": str(art),
        "reports_dir": str(rep),
        "models_dir": models_dir,
        "t06_audited": DEFAULT_T06_SAMPLE_METRICS,
        "t10_audited": DEFAULT_T10_ACCEPTANCE_METRICS,
        "rq1_summary": rq1_summary,
        "rq1_sensitivity": rq1_sensitivity,
        "rq1_telemetry": rq1_telemetry,
        "feature_manifest": feature_manifest,
        "training_summary": training_summary,
        "rq2_summary": rq2_summary,
        "rq3_summary": rq3_summary,
        "rq3_equiv": rq3_equiv,
        "split_boundaries": split_boundaries,
        "grid_stats": grid_stats,
        "cohort_loss": cohort_loss,
        "gate_t45a_md": gate_t45a_md,
        "gate_t45b_md": gate_t45b_md,
        "tables": tables,
        "figures": figures,
        "available_test_services": svcs,
        "pred_preview_default": pred_preview,
    }
