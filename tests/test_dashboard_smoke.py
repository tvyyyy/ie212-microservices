"""Smoke tests for dashboard artifact loader and Streamlit app syntax/structure."""

from __future__ import annotations

import ast
import base64
import json
from pathlib import Path
import py_compile
from runpy import run_path
from shutil import copyfile
import warnings

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ie212.dashboard_data import load_dashboard_bundle, load_predictions_preview, resolve_artifacts_root

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_rq3_full_summary_and_filters() -> None:
    pytest.importorskip("streamlit")
    app = run_path(str(REPO_ROOT / "dashboard/app.py"))
    summary = pd.read_csv(REPO_ROOT / "reports/tables/rq3_benchmark_summary.csv")
    checks = [{"passed": True} for _ in range(12)]
    assert app["_rq3_metrics"](summary, checks) == {
        "Configurations": 52, "OK": 45, "OOM": 7, "Equivalence": "12/12"
    }
    checks[0]["passed"] = False
    assert app["_rq3_metrics"](summary, checks)["Equivalence"] == "11/12"
    filtered = app["_filter_rq3"]
    assert filtered(summary, "All", "All").equals(summary)
    assert len(filtered(summary, "size_scaling", "All")) == 36
    assert len(filtered(summary, "All", "pandas")) == 12
    spark = filtered(summary, "core_scaling", "spark")
    assert len(spark) == 8
    assert spark["engine"].eq("spark").all() and spark["mode"].eq("core_scaling").all()
    assert filtered(summary, "core_scaling", "pandas").empty
    warn = app["_rq3_consistency_warning"]
    full_checks = [
        {"workload": w, "fraction": f, "engines_compared": sorted(g["engine"].astype(str)), "passed": True}
        for (w, f), g in summary[(summary["mode"] == "size_scaling") & (summary["status"] == "ok")].groupby(
            ["workload", "fraction"]
        )
        if len(g) >= 2
    ]
    assert warn(summary, full_checks, {"scope_note": "full_12h_production"}) is None
    duplicates = [*full_checks, dict(full_checks[0])]
    assert "duplicate" in (warn(summary, duplicates) or "")
    assert app["_rq3_metrics"](summary, duplicates)["Equivalence"] == "12/12"
    duplicates[0] = dict(full_checks[0], passed=False)
    assert app["_rq3_metrics"](summary, duplicates)["Equivalence"] == "11/12"
    assert "scope mismatch" in (warn(summary, full_checks, {"scope_note": "sample_10m"}) or "")
    assert "equivalence groups" in (warn(summary, full_checks[:4], {"scope_note": "full_12h_production"}) or "")
    # Single-engine check entries must not inflate multi-engine KPI or trigger false mismatch warnings
    single_check = {"workload": "aggregate_metrics", "fraction": 0.25, "engines_compared": ["duckdb"], "passed": True}
    assert app["_rq3_metrics"](summary, [*full_checks, single_check])["Equivalence"] == "12/12"
    assert warn(summary, [*full_checks, single_check], {"scope_note": "full_12h_production"}) is None
    wrong_engine = [dict(full_checks[0], engines_compared=["duckdb", "pandas"]), *full_checks[1:]]
    assert "equivalence groups" in (warn(summary, wrong_engine, {"scope_note": "full_12h_production"}) or "")


@pytest.mark.parametrize("summary, checks", [(None, None), (pd.DataFrame(), [])])
def test_rq3_missing_inputs(summary, checks) -> None:
    pytest.importorskip("streamlit")
    app = run_path(str(REPO_ROOT / "dashboard/app.py"))
    assert app["_rq3_metrics"](summary, checks) == {
        "Configurations": 0, "OK": 0, "OOM": 0, "Equivalence": "0/0"
    }
    assert app["_filter_rq3"](summary, "core_scaling", "spark").empty


def test_dashboard_app_syntax_and_imports() -> None:
    app_path = REPO_ROOT / "dashboard" / "app.py"
    assert app_path.is_file()
    source = app_path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert any(isinstance(node, ast.FunctionDef) and node.name == "main" for node in tree.body)
    py_compile.compile(str(app_path), doraise=True)


def test_dashboard_loader_empty_and_populated(tmp_path: Path) -> None:
    empty_bundle = load_dashboard_bundle(artifacts_dir=tmp_path / "empty_art", reports_dir=tmp_path / "empty_rep")
    assert empty_bundle["scope_banner"] == "pending_production_run"
    assert empty_bundle["t06_audited"]
    assert empty_bundle["t10_audited"]
    assert empty_bundle["available_test_services"] == []

    art = tmp_path / "art"
    rep = tmp_path / "rep"
    (art / "models").mkdir(parents=True, exist_ok=True)
    (art / "evaluation").mkdir(parents=True, exist_ok=True)
    (rep / "tables").mkdir(parents=True, exist_ok=True)
    (art / "evaluation" / "rq2_evaluation_summary.json").write_text(
        json.dumps({"scope_note": "full_12h_production"}), encoding="utf-8"
    )
    (rep / "tables" / "rq2_metrics_summary.csv").write_text(
        "model_name,feature_set,pooled_mae\nlightgbm,C,1.25\n", encoding="utf-8"
    )
    pq.write_table(
        pa.table(
            {
                "service_id": ["gateway"],
                "target_minute": [600_000],
                "split": ["test"],
                "model_name": ["lightgbm"],
                "feature_set": ["C"],
                "y_true": [10.0],
                "y_pred": [9.5],
            }
        ),
        art / "models" / "predictions.parquet",
    )

    pop_bundle = load_dashboard_bundle(artifacts_dir=art, reports_dir=rep)
    assert pop_bundle["scope_banner"] == "full_12h_production"
    assert pop_bundle["available_test_services"] == ["gateway"]
    assert len(pop_bundle["tables"]["rq2_metrics"]) == 1
    assert len(pop_bundle["pred_preview_default"]) == 1


def test_dashboard_auto_resolves_full12h_fallback_and_t36_assets(tmp_path: Path) -> None:
    art_root = tmp_path / "artifacts"
    fallback = art_root / "lakehouse_fallback"
    (fallback / "evaluation").mkdir(parents=True, exist_ok=True)
    (fallback / "evaluation" / "rq2_evaluation_summary.json").write_text(
        json.dumps({"scope_note": "fallback_validation"}), encoding="utf-8"
    )
    assert resolve_artifacts_root(art_root) == fallback

    full12h = art_root / "full12h"
    (full12h / "graphs").mkdir(parents=True, exist_ok=True)
    (full12h / "graphs" / "rq1_summary.json").write_text(
        json.dumps({"scope_note": "full_12h_production"}), encoding="utf-8"
    )
    (full12h / "graphs" / "rq1_centrality_telemetry.json").write_text(
        json.dumps({"status": "ok", "matched_service_count": 12}), encoding="utf-8"
    )
    rep = tmp_path / "reports"
    (rep / "tables").mkdir(parents=True, exist_ok=True)
    (rep / "figures").mkdir(parents=True, exist_ok=True)
    (rep / "tables" / "rq1_centrality_telemetry_correlation.csv").write_text(
        "centrality_metric,telemetry_metric,spearman_rho\npagerank,mean_mcr,0.8\n",
        encoding="utf-8",
    )
    (rep / "tables" / "rq1_centrality_tier_telemetry.csv").write_text(
        "tier,service_count,mean_mcr,mean_rt_ms\ntop_10pct_pagerank,2,100.0,15.0\n",
        encoding="utf-8",
    )
    (rep / "figures" / "rq1_centrality_vs_latency_load.png").write_bytes(b"PNG_PLACEHOLDER")

    assert resolve_artifacts_root(art_root) == full12h
    bundle = load_dashboard_bundle(artifacts_dir=art_root, reports_dir=rep)
    assert bundle["scope_banner"] == "full_12h_production"
    assert Path(bundle["artifacts_dir"]) == full12h
    assert bundle["rq1_telemetry"]["matched_service_count"] == 12
    assert len(bundle["tables"]["rq1_centrality_corr"]) == 1
    assert len(bundle["tables"]["rq1_centrality_tiers"]) == 1
    assert bundle["figures"]["rq1_centrality_vs_latency_load.png"] is not None


def test_rq1_tab_measured_scopes_and_small_rankings(tmp_path: Path, monkeypatch) -> None:
    AppTest = pytest.importorskip("streamlit.testing.v1").AppTest
    monkeypatch.chdir(tmp_path)
    tables = tmp_path / "reports" / "tables"
    tables.mkdir(parents=True)
    for name in ("rq1_bronze_trace_profile", "rq1_observed_dependencies", "t36_degree_t10_0_600000ms"):
        copyfile(REPO_ROOT / "reports" / "tables" / f"{name}.csv", tables / f"{name}.csv")
    app = AppTest.from_file(str(REPO_ROOT / "dashboard" / "app.py")).run(timeout=30)
    assert not app.exception
    frames = [item.value for item in app.tabs[1].dataframe]
    assert frames[0].iloc[0]["source_partitions"] == 200
    assert frames[1].iloc[0]["directed_edges"] == 35384
    assert frames[2]["tier_services"].sum() == 480

    path = tables / "rq1_service_centrality.csv"
    path.write_text("service_id,pagerank,total_degree\napi.a,0.2,12\napi-b,0.8,3\n", encoding="utf-8")
    app.run()
    assert not app.exception
    assert app.tabs[1].dataframe[-1].value["service_id"].tolist() == ["api-b", "api.a"]
    app.tabs[1].selectbox[0].select("total_degree").run()
    assert app.tabs[1].dataframe[-1].value["service_id"].tolist() == ["api.a", "api-b"]
    app.tabs[1].text_input[0].set_value(".").run()
    assert not app.exception
    assert app.tabs[1].dataframe[-1].value["service_id"].tolist() == ["api.a"]
    app.tabs[1].text_input[0].set_value("absent").run()
    assert not app.exception
    assert any("No services match" in item.value for item in app.tabs[1].caption)


def test_dashboard_predictions_test_only_fallback_expander_and_zero_deprecation_warnings(
    tmp_path: Path,
    monkeypatch,
) -> None:
    AppTest = pytest.importorskip("streamlit.testing.v1").AppTest
    monkeypatch.chdir(tmp_path)

    models_dir = tmp_path / "artifacts" / "full12h" / "models"
    graphs_dir = tmp_path / "artifacts" / "full12h" / "graphs"
    tables_dir = tmp_path / "reports" / "tables"
    figures_dir = tmp_path / "reports" / "figures"
    models_dir.mkdir(parents=True)
    graphs_dir.mkdir(parents=True)
    tables_dir.mkdir(parents=True)
    figures_dir.mkdir(parents=True)

    # Write ONLY predictions_test_only.parquet (no predictions.parquet)
    pq.write_table(
        pa.table(
            {
                "service_id": ["orders", "orders"],
                "target_minute": [600_000, 660_000],
                "split": ["test", "test"],
                "model_name": ["lightgbm", "lightgbm"],
                "feature_set": ["C", "C"],
                "y_true": [12.0, 14.0],
                "y_pred": [11.5, 13.8],
            }
        ),
        models_dir / "predictions_test_only.parquet",
    )
    svcs, df_prev = load_predictions_preview(models_dir)
    assert svcs == ["orders"]
    assert len(df_prev) == 2

    (graphs_dir / "rq1_summary.json").write_text(
        json.dumps({"scope_note": "full_12h_production"}), encoding="utf-8"
    )
    for name in ("rq1_bronze_trace_profile", "rq1_observed_dependencies", "t36_degree_t10_0_600000ms"):
        copyfile(REPO_ROOT / "reports" / "tables" / f"{name}.csv", tables_dir / f"{name}.csv")
    (tables_dir / "rq1_centrality_tier_telemetry.csv").write_text(
        "tier,service_count,mean_mcr,mean_rt_ms\ntop_10pct_pagerank,2,100.0,15.0\n",
        encoding="utf-8",
    )
    (tables_dir / "rq2_metrics_summary.csv").write_text(
        "model_name,feature_set,pooled_mae\nlightgbm,C,1.10\n",
        encoding="utf-8",
    )
    png_1x1 = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
    )
    (figures_dir / "rq1_centrality_vs_latency_load.png").write_bytes(png_1x1)
    (figures_dir / "rq2_ablation_mae_bar.png").write_bytes(png_1x1)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        app = AppTest.from_file(str(REPO_ROOT / "dashboard" / "app.py")).run(timeout=30)

    assert not app.exception
    dep_warnings = [
        str(w.message)
        for w in caught
        if issubclass(w.category, DeprecationWarning) or "use_container_width" in str(w.message)
    ]
    assert dep_warnings == [], f"Unexpected Streamlit deprecation warnings: {dep_warnings}"
    assert any("0–10m Dev Sample" in m.value for m in app.tabs[0].markdown)
    assert any(
        "Preliminary Bronze & 10-minute Sample Diagnostics" in exp.label
        for exp in app.tabs[1].expander
    )
    assert app.tabs[2].selectbox[0].options == ["orders"]
