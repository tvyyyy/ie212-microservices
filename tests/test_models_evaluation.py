"""Unit tests for RQ2 forecasting models, evaluation metrics, Holm-Wilcoxon, bootstrap, T45b, and super-services."""

from __future__ import annotations

import json
from pathlib import Path
import random
import runpy
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ie212.config import load_project_configs
from ie212.evaluation.metrics import (
    evaluate_rq2_predictions,
    evaluate_super_service_p95_and_alerts,
    run_stage_gate_t45b,
)
from ie212.features.builder import build_feature_sets_from_gold
from ie212.gold.sql_pipeline import run_gold_sql_pipeline
from ie212.models.forecasters import (
    GlobalLightGBMForecaster,
    RidgeForecaster,
    train_rq2_models_from_features,
)

MINUTE_MS = 60_000
REPO_ROOT = Path(__file__).resolve().parents[1]


def test_rq2_ablation_separates_ridge_scale(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from ie212.evaluation import metrics

    save = Mock(wraps=metrics._save_fig)
    monkeypatch.setattr(metrics, "_save_fig", save)
    rows = [
        dict(model_name="lightgbm", feature_set="A", pooled_mae=4.32, spike_mae=12),
        dict(model_name="lightgbm", feature_set="C", pooled_mae=4.5, spike_mae=11),
        dict(model_name="ridge", feature_set="A", pooled_mae=65000),
        dict(model_name="persistence", pooled_mae=4.95),
        dict(model_name="moving_average_5m", pooled_mae=4.35),
    ]
    metrics.render_rq2_ablation_and_spike_figures(rows, tmp_path, "sample")
    left, right = save.call_args_list[0].args[0].axes
    assert 0 < left.get_ylim()[0] < 4.32 < left.get_ylim()[1] < 6
    assert right.get_ylim()[1] > 65000 and "expm1" in right.get_xlabel()
    assert len(left.texts) == 2 and len(right.texts) == 1
    assert {line.get_label() for line in left.lines if line.get_linestyle() == "--"} == {
        "persistence", "moving_average_5m"
    }
    spike = save.call_args.args[0].axes[0]
    spike.figure.canvas.draw()
    assert spike.get_ylim()[1] == pytest.approx(12 * 1.22)
    assert spike.get_legend().get_window_extent().y0 > spike.transData.transform((0, 12))[1]


def test_regenerate_rq2_rq3_assets(tmp_path: Path) -> None:
    csv_path = tmp_path / "metrics.csv"
    csv_path.write_text("model_name,feature_set,pooled_mae,spike_mae\nlightgbm,A,4.32,12\n", encoding="utf-8")
    row = dict(engine="db", workload="edges", cores=1, status="ok", peak_rss_mb=10, t_exec_median_sec=2)
    summary = {
        "size_scaling_results": [dict(row, fraction=0.5)],
        "core_scaling_results": [dict(row, speedup_vs_min_cores=1)],
    }
    json_path = tmp_path / "summary.json"
    json_path.write_text(json.dumps(summary), encoding="utf-8")
    figures, tables = tmp_path / "figures", tmp_path / "tables"
    main = runpy.run_path(str(REPO_ROOT / "scripts/regenerate_rq2_rq3_assets.py"))["main"]
    main([
        "--rq2-metrics-csv", str(csv_path), "--rq3-summary-json", str(json_path),
        "--figures-dir", str(figures), "--tables-dir", str(tables), "--scope-note", "sample",
    ])
    assert {p.name for p in figures.glob("*.png") if p.stat().st_size} == {
        "rq2_ablation_mae_bar.png", "rq2_spike_regime_comparison.png",
        "rq3_latency_by_fraction.png", "rq3_peak_rss_by_fraction.png", "rq3_core_scaling_speedup.png",
    }
    assert "sample" in (tables / "rq3_core_scaling_summary.tex").read_text(encoding="utf-8")


def _build_rq2_dataset(root: Path, *, n_minutes: int = 32, calls_per_min: int = 25) -> tuple[Path, Path]:
    rng = random.Random(1217)
    silver = root / "silver"
    bronze = root / "bronze"
    gold = root / "gold"
    features = root / "features"
    silver.mkdir(parents=True, exist_ok=True)
    bronze.mkdir(parents=True, exist_ok=True)

    containers = [
        ("gateway", "gw_1", "node_a"),
        ("orders", "ord_1", "node_a"),
        ("payments", "pay_1", "node_b"),
        ("auth", "auth_1", "node_b"),
    ]
    node_rows, res_rows, qps_rows, call_rows = [], [], [], []
    for m in range(n_minutes):
        mts = m * MINUTE_MS
        for half in (0, 30_000):
            ts = mts + half
            for nid in ("node_a", "node_b"):
                node_rows.append(
                    {
                        "timestamp": ts,
                        "nodeid": nid,
                        "node_cpu_usage": 0.35 + 0.1 * (m % 4) + rng.uniform(0, 0.05),
                        "node_memory_usage": 0.50 + rng.uniform(0, 0.04),
                    }
                )
            for idx, (svc, inst, nid) in enumerate(containers):
                res_rows.append(
                    {
                        "timestamp": ts,
                        "msname": svc,
                        "msinstanceid": inst,
                        "nodeid": nid,
                        "instance_cpu_usage": 0.25 + 0.05 * idx + 0.04 * np.sin(m / 3.0),
                        "instance_memory_usage": 0.40 + 0.03 * idx,
                    }
                )
        for idx, (svc, inst, _) in enumerate(containers):
            spike = 18.0 if (m % 10 == 8) else 0.0
            rt_val = 10.0 + 3.0 * idx + 2.5 * np.sin(m / 2.5) + spike + rng.uniform(0, 0.5)
            qps_rows.append(
                {"timestamp": mts, "msname": svc, "msinstanceid": inst, "metric": "providerRPC_MCR", "value": 60.0 + m}
            )
            qps_rows.append(
                {"timestamp": mts, "msname": svc, "msinstanceid": inst, "metric": "providerRPC_RT", "value": rt_val}
            )
        # Calls dense enough on orders/payments to exercise super-service p95 extension
        for k in range(calls_per_min):
            call_rows.append(
                {
                    "traceid": f"t_{m}_{k}",
                    "rpcid": "0.1",
                    "timestamp_ms": mts + k * 100,
                    "rpctype": "rpc",
                    "um": "gateway",
                    "dm": "orders",
                    "raw_rt_ms": 11.0 + (k % 5) + (12.0 if m % 10 == 8 else 0.0),
                    "callee_rt_ms": 11.0 + (k % 5) + (12.0 if m % 10 == 8 else 0.0),
                    "exclude_from_duration_summary": False,
                }
            )
            call_rows.append(
                {
                    "traceid": f"t_{m}_{k}",
                    "rpcid": "0.1.1",
                    "timestamp_ms": mts + k * 100 + 20,
                    "rpctype": "rpc",
                    "um": "orders",
                    "dm": "payments",
                    "raw_rt_ms": 14.0 + (k % 4) + (15.0 if m % 10 == 8 else 0.0),
                    "callee_rt_ms": 14.0 + (k % 4) + (15.0 if m % 10 == 8 else 0.0),
                    "exclude_from_duration_summary": False,
                }
            )

    pq.write_table(pa.Table.from_pylist(call_rows), silver / "calls_canonical.parquet")
    pq.write_table(pa.Table.from_pylist(node_rows), bronze / "node.parquet")
    pq.write_table(pa.Table.from_pylist(res_rows), bronze / "ms_resource.parquet")
    pq.write_table(pa.Table.from_pylist(qps_rows), bronze / "ms_rt_qps.parquet")

    cfgs = load_project_configs(REPO_ROOT / "configs", dotenv_path=REPO_ROOT / ".env.none", environ={})
    run_gold_sql_pipeline(silver_dir=silver, bronze_dir=bronze, output_dir=gold, features_cfg=cfgs["features"])
    build_feature_sets_from_gold(gold_dir=gold, output_dir=features, features_cfg=cfgs["features"], graph_mode="expanding")
    return gold, features


def test_train_evaluate_t45b_and_super_service_extension(tmp_path: Path) -> None:
    gold, features = _build_rq2_dataset(tmp_path, n_minutes=32, calls_per_min=22)
    cfgs = load_project_configs(REPO_ROOT / "configs", dotenv_path=REPO_ROOT / ".env.none", environ={})
    models_dir = tmp_path / "models"
    eval_dir = tmp_path / "evaluation"
    tables_dir = tmp_path / "tables"
    figures_dir = tmp_path / "figures"

    train_sum = train_rq2_models_from_features(
        features_dir=features,
        output_dir=models_dir,
        experiments_cfg=cfgs["experiments"],
        max_trials_override=2,
        n_jobs_override=1,
    )
    assert train_sum["status"] == "completed"
    ridge_runs = [row for row in train_sum["models"] if row["model_name"] == "ridge"]
    assert len(ridge_runs) == 5
    for row in ridge_runs:
        assert row["selection_split"] == "validation"
        assert row["selection_rows"] > 0
        assert row["selection_mae_ms"] == pytest.approx(row["val_mae"])
    lightgbm_runs = [row for row in train_sum["models"] if row["model_name"] == "lightgbm"]
    assert len(lightgbm_runs) == 5
    for row in lightgbm_runs:
        assert row["selection_split"] == "validation"
        assert row["selection_rows"] > 0
        assert row["selection_mae_ms"] == pytest.approx(row["val_mae"])
    assert (models_dir / "predictions.parquet").is_file()
    assert (models_dir / "feature_importances.csv").is_file()

    eval_sum = evaluate_rq2_predictions(
        predictions_dir=models_dir,
        experiments_cfg=cfgs["experiments"],
        output_dir=eval_dir,
        tables_dir=tables_dir,
        figures_dir=figures_dir,
        gold_dir=gold,
        features_dir=features,
        n_bootstrap_override=40,
        scope_note="unit_test_synthetic",
    )
    assert eval_sum["stage_gate_t45b"]["passed"] is True
    assert eval_sum["min_service_fallback_applied"] is True
    assert len(eval_sum["metrics_summary"]) >= 12
    assert len(eval_sum["ablation_tests"]) >= 6

    ext = eval_sum["super_service_extension"]
    assert ext["available"] is True
    assert ext["super_service_count"] >= 2
    assert ext["terminology"] == "hypothetical_slo_threshold"

    for p in eval_sum["artifacts"].values():
        assert Path(p).is_file(), f"Missing artifact {p}"

    # Verify T45b detects mismatched common cohort rows across feature sets
    preds_df = pd.read_parquet(models_dir / "predictions.parquet")
    assert set(cfgs["experiments"]["run"]["prediction_columns"]) <= set(preds_df)
    assert set(preds_df["run_id"]) == {train_sum["run_id"]}
    assert train_sum["run_id"]
    np.testing.assert_array_equal(preds_df["y_true"], preds_df["y_true_mean_rpc_rt_ms"])
    np.testing.assert_array_equal(preds_df["y_pred"], preds_df["y_pred_mean_rpc_rt_ms"])
    assert all(
        f["has_valid_target"] and not f["is_train_warmup"] and "is_unseen_in_train_graph" in f
        for f in preds_df["quality_flags"]
    )
    errors = pd.read_csv(eval_sum["artifacts"]["service_error_csv"])
    reference = preds_df.query("split == 'test'").copy()
    reference["absolute_error"] = (reference["y_pred"] - reference["y_true"]).abs()
    keys = ["model_name", "feature_set", "service_id"]
    expected = reference.groupby(keys)["absolute_error"].agg(["size", "mean"])
    actual = errors.set_index(keys).sort_index()
    pd.testing.assert_index_equal(actual.index, expected.index)
    np.testing.assert_array_equal(actual["test_rows"], expected["size"])
    np.testing.assert_allclose(actual["mae_ms"], expected["mean"])
    tampered = preds_df.loc[~((preds_df["model_name"] == "lightgbm") & (preds_df["feature_set"] == "C") & (preds_df["service_id"] == "gateway"))].copy()
    gate_fail = run_stage_gate_t45b(tampered)
    assert gate_fail["passed"] is False
    assert gate_fail["checks"]["common_cohort_index_parity"]["passed"] is False


def test_lightgbm_cannot_select_trials_on_train_when_validation_is_empty():
    train = pd.DataFrame({"x": [1, 2], "y_mean_rpc_rt_ms": [5, 10]})
    model = GlobalLightGBMForecaster(["x"], max_trials=1)
    with pytest.raises(ValueError, match="nonempty validation split"):
        model.fit(train, train.iloc[:0])
    assert model.trials_evaluated == 0


def test_ridge_and_train_pipeline_reject_empty_val_and_export_nullable_unseen_flag(
    tmp_path: Path,
) -> None:
    train = pd.DataFrame({"x": [1.0, 2.0, 3.0], "y_mean_rpc_rt_ms": [5.0, 10.0, 15.0]})
    ridge = RidgeForecaster(["x"], alphas=[0.1, 1.0])
    with pytest.raises(ValueError, match="nonempty validation split"):
        ridge.fit(train, None)
    with pytest.raises(ValueError, match="nonempty validation split"):
        ridge.fit(train, train.iloc[:0])

    _, features = _build_rq2_dataset(tmp_path, n_minutes=24, calls_per_min=5)
    cfgs = load_project_configs(REPO_ROOT / "configs", dotenv_path=REPO_ROOT / ".env.none", environ={})
    feat_path = features / "features_table.parquet"
    base_df = pd.read_parquet(feat_path)

    # 1. Empty validation split must raise ValueError instead of silently selecting on Train
    no_val_dir = tmp_path / "features_no_val"
    no_val_dir.mkdir(parents=True)
    (no_val_dir / "feature_manifest.json").write_text(
        (features / "feature_manifest.json").read_text(encoding="utf-8"), encoding="utf-8"
    )
    base_df.loc[base_df["split"] != "validation"].to_parquet(no_val_dir / "features_table.parquet", index=False)
    with pytest.raises(ValueError, match="Insufficient modeling rows"):
        train_rq2_models_from_features(
            features_dir=no_val_dir,
            output_dir=tmp_path / "models_no_val",
            experiments_cfg=cfgs["experiments"],
            max_trials_override=1,
            n_jobs_override=1,
        )

    # 2. Nullable booleans/NaNs in quality flags + unseen service flag export cleanly without ArrowInvalid
    nullable_dir = tmp_path / "features_nullable"
    nullable_dir.mkdir(parents=True)
    (nullable_dir / "feature_manifest.json").write_text(
        (features / "feature_manifest.json").read_text(encoding="utf-8"), encoding="utf-8"
    )
    mod_df = base_df.copy()
    mod_df["has_features_b"] = mod_df["has_features_b"].astype("boolean")
    mod_df.loc[mod_df["split"] == "test", "has_features_b"] = pd.NA
    mod_df["is_unseen_in_train_graph"] = pd.Series(
        [True if s == "auth" else (pd.NA if s == "gateway" else False) for s in mod_df["service_id"]],
        dtype="boolean",
    )
    mod_df.to_parquet(nullable_dir / "features_table.parquet", index=False)

    out_models = tmp_path / "models_nullable"
    res = train_rq2_models_from_features(
        features_dir=nullable_dir,
        output_dir=out_models,
        experiments_cfg=cfgs["experiments"],
        max_trials_override=1,
        n_jobs_override=1,
        cohort_only=False,
    )
    assert res["status"] == "completed"
    exported_preds = pd.read_parquet(out_models / "predictions.parquet")
    auth_flags = exported_preds.loc[exported_preds["service_id"] == "auth", "quality_flags"].tolist()
    gw_flags = exported_preds.loc[exported_preds["service_id"] == "gateway", "quality_flags"].tolist()
    assert auth_flags and all(f["is_unseen_in_train_graph"] is True for f in auth_flags)
    assert gw_flags and all(f["is_unseen_in_train_graph"] is False for f in gw_flags)


def test_super_service_p95_enforces_rpc_only_and_train_only_selection(tmp_path: Path) -> None:
    gold, features = _build_rq2_dataset(tmp_path, n_minutes=32, calls_per_min=5)
    cfgs = load_project_configs(REPO_ROOT / "configs", dotenv_path=REPO_ROOT / ".env.none", environ={})
    feat_df = pd.read_parquet(features / "features_table.parquet")
    test_mins = sorted(feat_df.loc[feat_df["split"] == "test", "target_minute"].unique().tolist())

    # Inject heavy `mc` calls across all minutes for `auth` (should be excluded by rpctype='rpc')
    # and heavy `rpc` calls ONLY in Test minutes for `gateway` (should be excluded by Train-only selection)
    calls_path = gold / "canonical_calls.parquet"
    base_calls = pq.read_table(calls_path).to_pylist()
    extra_calls = list(base_calls)
    for m in range(32):
        mts = m * MINUTE_MS
        for k in range(30):
            extra_calls.append(
                {
                    "traceid": f"mc_{m}_{k}",
                    "rpcid": "0.2",
                    "timestamp_ms": mts + k * 10,
                    "rpctype": "mc",
                    "um": "gateway",
                    "dm": "auth",
                    "raw_rt_ms": 2.0,
                    "callee_rt_ms": 2.0,
                    "exclude_from_duration_summary": False,
                }
            )
    for mts in test_mins:
        for k in range(250):
            extra_calls.append(
                {
                    "traceid": f"test_spike_{mts}_{k}",
                    "rpcid": "0.3",
                    "timestamp_ms": int(mts) + k * 10,
                    "rpctype": "rpc",
                    "um": "external",
                    "dm": "gateway",
                    "raw_rt_ms": 50.0,
                    "callee_rt_ms": 50.0,
                    "exclude_from_duration_summary": False,
                }
            )
    pq.write_table(pa.Table.from_pylist(extra_calls), calls_path)

    res = evaluate_super_service_p95_and_alerts(
        gold_dir=gold,
        features_dir=features,
        experiments_cfg=cfgs["experiments"],
        n_jobs=1,
    )
    assert res["available"] is False
    assert res["rpctype_filter"] == "rpc"
    assert res["observation_side_used"] == "callee_rt_ms"
    assert res["max_observed_calls_per_min"] < 20.0
