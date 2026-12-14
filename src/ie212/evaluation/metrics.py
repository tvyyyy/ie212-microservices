"""RQ2 evaluation metrics, Wilcoxon + Holm + moving-block bootstrap ablation, T45b gate, and super-service extension."""

from __future__ import annotations

import csv
import inspect
import json
import math
from pathlib import Path
import shutil
import tempfile
from typing import Any, Mapping, Sequence

import duckdb
import lightgbm as lgb
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
import numpy as np
import pandas as pd
from scipy import stats
from sklearn.metrics import average_precision_score, precision_recall_fscore_support

FEATURE_SETS_EXPECTED: tuple[str, ...] = ("A", "A_id", "B", "B_dynamic", "C")


def _compute_regression_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> dict[str, float]:
    yt = np.asarray(y_true, dtype=float)
    yp = np.asarray(y_pred, dtype=float)
    if len(yt) == 0:
        return {"mae": float("nan"), "rmse": float("nan"), "smape": float("nan")}
    err = np.abs(yt - yp)
    denom = np.abs(yt) + np.abs(yp) + 1e-9
    return {
        "mae": float(np.mean(err)),
        "rmse": float(np.sqrt(np.mean((yt - yp) ** 2))),
        "smape": float(np.mean(200.0 * err / denom)),
    }


def _holm_adjust(p_values: Sequence[float]) -> list[float]:
    """Holm-Bonferroni step-down adjusted p-values preserving original order."""
    m = len(p_values)
    if m == 0:
        return []
    indexed = sorted(enumerate(p_values), key=lambda kv: kv[1])
    adjusted = [1.0] * m
    running_max = 0.0
    for rank, (orig_idx, p_val) in enumerate(indexed):
        factor = m - rank
        cand = min(1.0, float(p_val) * factor)
        running_max = max(running_max, cand)
        adjusted[orig_idx] = running_max
    return adjusted


def _rank_biserial_from_diffs(diffs: np.ndarray) -> float:
    """Matched-pairs rank-biserial correlation: positive values indicate base_mae > ext_mae."""
    nz = diffs[np.abs(diffs) > 1e-12]
    if len(nz) == 0:
        return 0.0
    ranks = stats.rankdata(np.abs(nz))
    w_pos = float(np.sum(ranks[nz > 0]))
    w_neg = float(np.sum(ranks[nz < 0]))
    tot = w_pos + w_neg
    return float((w_pos - w_neg) / tot) if tot > 0.0 else 0.0


def _moving_block_bootstrap_delta(
    merged: pd.DataFrame,
    *,
    block_size_minutes: int,
    n_resamples: int,
    seed: int,
) -> tuple[float, float, float]:
    """Moving-block bootstrap over sorted target_minute blocks for pooled (base - ext) MAE."""
    ordered_mins = np.sort(merged["target_minute"].unique())
    m_mins = len(ordered_mins)
    if m_mins == 0 or len(merged) == 0:
        return 0.0, 0.0, 0.0

    # Pre-aggregate per-minute error sum and count so each resample averages exact pooled MAE cleanly
    err_base = np.abs(merged["y_true"].to_numpy() - merged["y_pred_base"].to_numpy())
    err_ext = np.abs(merged["y_true"].to_numpy() - merged["y_pred_ext"].to_numpy())
    min_stats = (
        pd.DataFrame(
            {
                "target_minute": merged["target_minute"].to_numpy(),
                "err_base": err_base,
                "err_ext": err_ext,
                "cnt": 1.0,
            }
        )
        .groupby("target_minute", sort=True)
        .sum()
    )
    eb_arr = min_stats["err_base"].to_numpy(dtype=float)
    ee_arr = min_stats["err_ext"].to_numpy(dtype=float)
    cnt_arr = min_stats["cnt"].to_numpy(dtype=float)

    observed_delta = float((eb_arr.sum() - ee_arr.sum()) / max(cnt_arr.sum(), 1.0))
    b_len = max(1, min(int(block_size_minutes), m_mins))
    starts_n = max(1, m_mins - b_len + 1)
    n_blocks = max(1, int(math.ceil(m_mins / b_len)))

    rng = np.random.default_rng(int(seed))
    boot_deltas = np.empty(max(1, int(n_resamples)), dtype=float)
    for b_idx in range(len(boot_deltas)):
        chosen_starts = rng.integers(0, starts_n, size=n_blocks)
        idx = np.concatenate([np.arange(s, s + b_len) for s in chosen_starts])[:m_mins]
        denom = float(np.sum(cnt_arr[idx]))
        boot_deltas[b_idx] = (
            float(np.sum(eb_arr[idx] - ee_arr[idx])) / denom if denom > 0.0 else observed_delta
        )

    ci_low, ci_high = [float(x) for x in np.quantile(boot_deltas, [0.025, 0.975])]
    return observed_delta, ci_low, ci_high


def run_stage_gate_t45b(
    predictions_df: pd.DataFrame,
    *,
    expected_feature_sets: Sequence[str] = FEATURE_SETS_EXPECTED,
    report_path: str | Path | None = None,
    scope_note: str = "synthetic_or_sample_validation",
) -> dict[str, Any]:
    """Enforce Stage Gate T45b: common-cohort parity & valid finite predictions across A..C."""
    test_df = predictions_df.loc[predictions_df["split"] == "test"].copy()
    checks: dict[str, dict[str, Any]] = {}

    model_families = sorted(
        {
            str(m)
            for m in test_df["model_name"].unique()
            if str(m) in {"ridge", "lightgbm"}
        }
    )

    parity_violations: list[str] = []
    if not model_families:
        parity_violations.append("No ML model predictions (ridge/lightgbm) found in test split.")

    expected_set = list(expected_feature_sets)
    for model_name in model_families:
        sub_m = test_df.loc[test_df["model_name"] == model_name]
        present_fsets = sorted(sub_m["feature_set"].unique())
        missing_fsets = [fs for fs in expected_set if fs not in present_fsets]
        if missing_fsets:
            parity_violations.append(f"{model_name} missing feature sets in test: {missing_fsets}")
            continue
        ref_keys: set[tuple[str, int]] | None = None
        for fs in expected_set:
            sub_fs = sub_m.loc[sub_m["feature_set"] == fs]
            keys = set(
                zip(
                    sub_fs["service_id"].astype(str),
                    sub_fs["target_minute"].astype(int),
                )
            )
            if len(keys) != len(sub_fs):
                parity_violations.append(f"{model_name}/{fs} has duplicate (service_id, target_minute) keys")
            if ref_keys is None:
                ref_keys = keys
            elif keys != ref_keys:
                parity_violations.append(
                    f"{model_name}/{fs} test cohort keys ({len(keys)}) differ from {expected_set[0]} ({len(ref_keys)})"
                )
    checks["common_cohort_index_parity"] = {
        "passed": len(parity_violations) == 0,
        "violations": parity_violations,
    }

    finite_violations: list[str] = []
    y_true = pd.to_numeric(test_df["y_true"], errors="coerce").to_numpy(dtype=float)
    y_pred = pd.to_numeric(test_df["y_pred"], errors="coerce").to_numpy(dtype=float)
    if len(test_df) == 0:
        finite_violations.append("Empty test predictions table.")
    elif not np.all(np.isfinite(y_true)) or not np.all(np.isfinite(y_pred)):
        finite_violations.append("Non-finite (NaN/Inf) values in y_true or y_pred.")
    if np.any(y_pred < -1e-9):
        finite_violations.append("Negative latency predictions detected.")
    checks["finite_nonnegative_predictions"] = {
        "passed": len(finite_violations) == 0,
        "violations": finite_violations,
    }

    passed = all(c["passed"] for c in checks.values())
    payload = {
        "stage": "stage_gate_t45b",
        "status": "PASS" if passed else "FAIL",
        "passed": passed,
        "scope_note": scope_note,
        "model_families": model_families,
        "test_row_count": int(len(test_df)),
        "checks": checks,
    }

    if report_path is not None:
        rp = Path(report_path)
        rp.parent.mkdir(parents=True, exist_ok=True)
        lines = [
            f"# IE212 Stage Gate T45b Report ({payload['status']})",
            "",
            f"- Scope: `{scope_note}`",
            f"- Model families: `{model_families}`",
            f"- Total test prediction rows: `{len(test_df)}`",
            "",
            "| Check | Status | Violations |",
            "|---|---|---|",
        ]
        for cname, cdata in checks.items():
            status_txt = "PASS" if cdata["passed"] else "FAIL"
            vtxt = "; ".join(cdata["violations"]) if cdata["violations"] else "None"
            lines.append(f"| {cname} | {status_txt} | {vtxt} |")
        rp.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
        payload["report_path"] = str(rp)

    return payload


def _save_fig(fig: Figure, path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    canvas = FigureCanvasAgg(fig)
    canvas.draw()
    fig.savefig(path, dpi=150, bbox_inches="tight")
    return str(path)


def _tex_escape(text: Any) -> str:
    return (
        str(text)
        .replace("\\", r"\textbackslash{}")
        .replace("_", r"\_")
        .replace("%", r"\%")
        .replace("&", r"\&")
    )


def _prepare_p95_frame(
    frame: pd.DataFrame,
    feat_cols: Sequence[str],
) -> tuple[pd.DataFrame, list[str]]:
    X = frame[list(feat_cols)].copy()
    cat_cols: list[str] = []
    for col in feat_cols:
        X[col] = pd.to_numeric(X[col], errors="coerce")
        if col == "service_id_code":
            X[col] = X[col].fillna(-1).astype(int)
            cat_cols.append(col)
    return X, cat_cols


def evaluate_super_service_p95_and_alerts(
    *,
    gold_dir: Path | None,
    features_dir: Path | None,
    experiments_cfg: Mapping[str, Any],
    n_jobs: int = 2,
) -> dict[str, Any]:
    """Conditional RQ2 extension: trace-derived p95 latency & hypothetical SLO alert on super-services."""
    ext_cfg = experiments_cfg.get("conditional_extensions", {})
    p95_cfg = ext_cfg.get("p95_call_latency", {})
    alert_cfg = ext_cfg.get("latency_threshold_alerts", {})
    if not bool(p95_cfg.get("enabled", False)) or gold_dir is None or features_dir is None:
        return {"available": False, "reason": "Disabled or missing gold/features directory."}

    calls_candidates = [
        gold_dir / "canonical_calls.parquet",
        gold_dir / "calls_canonical.parquet",
        gold_dir / "annotated_calls.parquet",
        gold_dir.parent / "silver" / "calls_canonical",
        gold_dir.parent / "silver" / "calls_canonical.parquet",
    ]
    call_files: list[str] = []
    for cand in calls_candidates:
        if cand.is_file():
            call_files = [cand.resolve().as_posix()]
            break
        if cand.is_dir():
            files = sorted(cand.rglob("*.parquet"))
            if files:
                call_files = [f.resolve().as_posix() for f in files]
                break

    feat_path = features_dir / "features_table.parquet"
    manifest_path = features_dir / "feature_manifest.json"
    if not call_files or not feat_path.is_file() or not manifest_path.is_file():
        return {"available": False, "reason": "Missing canonical_calls or features_table artifacts."}

    min_calls_per_min = int(p95_cfg.get("min_calls_per_service_minute", 20))
    min_coverage_ratio = float(p95_cfg.get("min_coverage_ratio", 0.50))
    alert_quantile = float(alert_cfg.get("alert_quantile", 0.90))
    seed = int(experiments_cfg.get("run", {}).get("seed", 1217))

    tmp_dir = Path(tempfile.mkdtemp(prefix=".duckdb_p95_", dir=str(features_dir)))
    con = duckdb.connect(":memory:")
    chosen_rt_col: str | None = None
    try:
        con.execute("SET memory_limit = '2GB'")
        con.execute("SET threads = 2")
        con.execute(f"SET temp_directory = '{tmp_dir.resolve().as_posix().replace(chr(39), chr(39)*2)}'")
        arr_lit = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in call_files) + "]"
        con.execute(f"CREATE TEMP VIEW v_calls AS SELECT * FROM read_parquet({arr_lit}, union_by_name=true)")
        ccols = {r[0] for r in con.execute("DESCRIBE v_calls").fetchall()}
        ts_col = "timestamp_ms" if "timestamp_ms" in ccols else "timestamp"
        rpc_filter = "AND LOWER(TRIM(CAST(rpctype AS VARCHAR))) = 'rpc'" if "rpctype" in ccols else ""
        excl_filter = (
            "AND NOT COALESCE(CAST(exclude_from_duration_summary AS BOOLEAN), FALSE)"
            if "exclude_from_duration_summary" in ccols
            else ""
        )
        base_where = f"""
            dm IS NOT NULL
            AND TRIM(CAST(dm AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL', 'null', 'None')
            AND TRY_CAST({ts_col} AS BIGINT) IS NOT NULL
            {rpc_filter}
            {excl_filter}
        """
        for cand_col in ("callee_rt_ms", "caller_rt_ms", "raw_rt_ms", "rt"):
            if cand_col in ccols:
                cnt = int(
                    con.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM v_calls
                        WHERE {base_where}
                          AND TRY_CAST({cand_col} AS DOUBLE) IS NOT NULL
                          AND isfinite(TRY_CAST({cand_col} AS DOUBLE))
                          AND TRY_CAST({cand_col} AS DOUBLE) >= 0.0
                        """
                    ).fetchone()[0]
                )
                if cnt > 0:
                    chosen_rt_col = cand_col
                    break

        if chosen_rt_col is None:
            p95_df = pd.DataFrame(columns=["service_id", "minute_ts", "call_count", "p95_rt_ms"])
        else:
            rt_expr = f"TRY_CAST({chosen_rt_col} AS DOUBLE)"
            p95_df = con.execute(
                f"""
                SELECT
                    TRIM(CAST(dm AS VARCHAR)) AS service_id,
                    (TRY_CAST({ts_col} AS BIGINT) // 60000) * 60000 AS minute_ts,
                    COUNT(*) AS call_count,
                    QUANTILE_CONT(({rt_expr}), 0.95) AS p95_rt_ms
                FROM v_calls
                WHERE {base_where}
                  AND ({rt_expr}) IS NOT NULL
                  AND isfinite({rt_expr})
                  AND ({rt_expr}) >= 0.0
                GROUP BY 1, 2
                """
            ).fetchdf()
    finally:
        con.close()
        shutil.rmtree(tmp_dir, ignore_errors=True)

    if len(p95_df) == 0:
        return {
            "available": False,
            "reason": "No valid non-negative RPC call RTs in canonical_calls.",
            "rpctype_filter": "rpc",
            "observation_side_used": chosen_rt_col,
        }

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    feat_cols = [str(c) for c in manifest["feature_sets"]["C"]]
    feat_df = pd.read_parquet(feat_path)

    # Strictly select super_services on post-warmup Train target minutes (zero Test/Val leakage)
    train_mask = (feat_df["split"] == "train") & (~feat_df["is_train_warmup"].fillna(False).astype(bool))
    train_minutes = sorted(feat_df.loc[train_mask, "target_minute"].dropna().astype(int).unique().tolist())
    n_train_minutes = max(len(train_minutes), 1)
    p95_train = p95_df.loc[p95_df["minute_ts"].isin(train_minutes)]

    super_svcs: list[str] = []
    svc_train_stats: list[tuple[str, float, float]] = []
    for svc_id, g in p95_train.groupby("service_id"):
        mean_calls_train = float(g["call_count"].sum()) / float(n_train_minutes)
        cov_ratio_train = float((g["call_count"] >= min_calls_per_min).sum()) / float(n_train_minutes)
        svc_train_stats.append((str(svc_id), mean_calls_train, cov_ratio_train))
        if mean_calls_train >= min_calls_per_min and cov_ratio_train >= min_coverage_ratio:
            super_svcs.append(str(svc_id))
    super_svcs = sorted(super_svcs)

    if super_svcs:
        mean_n = float(np.mean([m for s, m, _ in svc_train_stats if s in super_svcs]))
    elif svc_train_stats:
        mean_n = float(np.mean([m for _, m, _ in svc_train_stats]))
    else:
        mean_n = 0.0
    # Diagnostic binomial 95% quantile sampling uncertainty: +/- 1.96 * sqrt(0.95 * 0.05 / N)
    quantile_prob_ci_hw = float(1.96 * math.sqrt(0.95 * 0.05 / max(mean_n, 1.0)))

    if not super_svcs:
        max_obs_mean = max((m for _, m, _ in svc_train_stats), default=0.0)
        max_cov = max((c for _, _, c in svc_train_stats), default=0.0)
        return {
            "available": False,
            "reason": (
                f"No service meets Train min_calls_per_service_minute >= {min_calls_per_min} "
                f"and min_coverage_ratio >= {min_coverage_ratio:.2f} "
                f"(max Train mean={max_obs_mean:.2f}, max Train coverage={max_cov:.2f})."
            ),
            "max_observed_calls_per_min": max_obs_mean,
            "max_train_coverage_ratio": max_cov,
            "rpctype_filter": "rpc",
            "observation_side_used": chosen_rt_col,
            "binomial_p95_prob_ci_halfwidth": quantile_prob_ci_hw,
        }

    feat_df = feat_df.loc[
        feat_df["service_id"].isin(super_svcs)
        & feat_df["split"].isin(["train", "validation", "test"])
        & (~feat_df["is_train_warmup"].fillna(False).astype(bool))
    ].copy()

    # Align p95 strictly to target_minute = t + 1m (next-minute p95 prediction)
    p95_target = p95_df.rename(columns={"minute_ts": "target_minute", "p95_rt_ms": "y_p95_rt_ms"})
    p95_target = p95_target.loc[p95_target["call_count"] >= min_calls_per_min]
    merged = feat_df.merge(
        p95_target[["service_id", "target_minute", "y_p95_rt_ms"]],
        on=["service_id", "target_minute"],
        how="inner",
    )
    tr = merged.loc[merged["split"] == "train"].copy()
    va = merged.loc[merged["split"] == "validation"].copy()
    te = merged.loc[merged["split"] == "test"].copy()
    if len(tr) < 5 or len(te) < 2:
        return {
            "available": False,
            "reason": f"Insufficient super-service aligned rows (train={len(tr)}, test={len(te)}).",
            "super_service_count": len(super_svcs),
            "rpctype_filter": "rpc",
            "observation_side_used": chosen_rt_col,
            "binomial_p95_prob_ci_halfwidth": quantile_prob_ci_hw,
        }

    X_tr, cat_cols = _prepare_p95_frame(tr, feat_cols)
    X_te, _ = _prepare_p95_frame(te, feat_cols)
    y_tr = tr["y_p95_rt_ms"].to_numpy(dtype=float)
    y_te = te["y_p95_rt_ms"].to_numpy(dtype=float)

    reg = lgb.LGBMRegressor(
        objective="regression_l1",
        n_estimators=100,
        num_leaves=min(15, max(4, len(tr) // 2)),
        min_child_samples=min(10, max(2, len(tr) // 5)),
        random_state=seed,
        deterministic=True,
        force_col_wise=True,
        n_jobs=n_jobs,
        verbose=-1,
    )
    fit_kwargs: dict[str, Any] = {}
    if cat_cols:
        fit_kwargs["categorical_feature"] = cat_cols
    if len(va) > 0:
        X_va, _ = _prepare_p95_frame(va, feat_cols)
        y_va = va["y_p95_rt_ms"].to_numpy(dtype=float)
        fit_kwargs["callbacks"] = [lgb.early_stopping(20, verbose=False)]
        if "eval_X" in inspect.signature(reg.fit).parameters:
            fit_kwargs["eval_X"] = X_va
            fit_kwargs["eval_y"] = np.log1p(np.maximum(y_va, 0.0))
        else:
            fit_kwargs["eval_set"] = [(X_va, np.log1p(np.maximum(y_va, 0.0)))]
    reg.fit(X_tr, np.log1p(np.maximum(y_tr, 0.0)), **fit_kwargs)
    pred_p95 = np.maximum(np.expm1(np.clip(reg.predict(X_te), -20.0, 20.0)), 0.0)
    p95_scores = _compute_regression_metrics(y_te, pred_p95)

    # Hypothetical SLO threshold alert: per-service Train quantile threshold
    svc_thresh = tr.groupby("service_id")["y_p95_rt_ms"].quantile(alert_quantile).to_dict()
    global_thresh = float(np.quantile(y_tr, alert_quantile))
    te_thresh = te["service_id"].map(svc_thresh).fillna(global_thresh).to_numpy(dtype=float)
    y_alert_true = (y_te > te_thresh).astype(int)
    # Continuous score = predicted margin over hypothetical SLO threshold
    alert_score = pred_p95 - te_thresh
    y_alert_pred = (pred_p95 > te_thresh).astype(int)
    prec, rec, f1, _ = precision_recall_fscore_support(
        y_alert_true, y_alert_pred, average="binary", zero_division=0
    )
    pr_auc = (
        float(average_precision_score(y_alert_true, alert_score))
        if len(np.unique(y_alert_true)) > 1
        else float("nan")
    )

    return {
        "available": True,
        "cohort_mode": str(p95_cfg.get("cohort_mode", "super_services")),
        "terminology": str(alert_cfg.get("terminology", "hypothetical_slo_threshold")),
        "rpctype_filter": "rpc",
        "observation_side_used": chosen_rt_col,
        "super_service_count": len(super_svcs),
        "mean_calls_per_service_minute": mean_n,
        "binomial_p95_prob_ci_halfwidth": quantile_prob_ci_hw,
        "train_rows": int(len(tr)),
        "test_rows": int(len(te)),
        "p95_mae_ms": p95_scores["mae"],
        "p95_rmse_ms": p95_scores["rmse"],
        "alert_quantile": alert_quantile,
        "alert_positive_rate": float(y_alert_true.mean()),
        "alert_rate": float(y_alert_pred.mean()),
        "alert_pr_auc": pr_auc,
        "alert_precision": float(prec),
        "alert_recall": float(rec),
        "alert_f1": float(f1),
    }


def render_rq2_ablation_and_spike_figures(
    metric_rows: Sequence[Mapping[str, Any]], fig_root: Path, scope_note: str
) -> tuple[str, str]:
    """Render MAE comparisons from evaluation records or saved CSV rows."""
    lgb_metrics = [r for r in metric_rows if r["model_name"] == "lightgbm"]
    ridge_metrics = [r for r in metric_rows if r["model_name"] == "ridge"]
    panels = [(rows, title, color) for rows, title, color in (
        (lgb_metrics, "Global LightGBM", "#1B365D"),
        (ridge_metrics, "Ridge", "#607D8B"),
    ) if rows]
    fig1 = Figure(figsize=(11 if len(panels) == 2 else 7, 4.5), layout="constrained")
    fig1.suptitle(f"RQ2 Ablation Ladder Pooled MAE ({scope_note})", fontsize=11)
    if not panels:
        fig1.add_subplot().text(0.5, 0.5, "No ablation metrics", ha="center", va="center")
    for i, (rows, title, color) in enumerate(panels, 1):
        ax = fig1.add_subplot(1, len(panels), i)
        values = {r["feature_set"]: float(r["pooled_mae"]) for r in rows}
        labels = [fs for fs in FEATURE_SETS_EXPECTED if fs in values]
        heights = [values[fs] for fs in labels]
        bars = ax.bar(labels, heights, color=color, width=0.65)
        ax.set_title(title, fontsize=10)
        ax.set_ylabel("Pooled MAE (ms)")
        ax.set_axisbelow(True)
        ax.grid(True, axis="y", linestyle="--", alpha=0.4)
        if rows is lgb_metrics:
            limits = heights.copy()
            refs = {"persistence": "#C85A17", "moving_average_5m": "#2E7D32"}
            for r in metric_rows:
                name = r["model_name"]
                if name in refs:
                    limits.append(float(r["pooled_mae"]))
                    ax.axhline(limits[-1], color=refs[name], linestyle="--", label=name)
            if ax.lines:
                ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.1), ncol=2, fontsize=8)
            if limits:
                pad = max(max(limits) - min(limits), max(limits) * 0.1, 1e-6)
                ax.set_ylim(max(0, min(limits) - pad * 0.35), max(limits) + pad * 0.18)
        else:
            ax.margins(y=0.15)
            ax.set_xlabel("expm1 extrapolation can amplify large predictions", fontsize=9)
        ax.bar_label(bars, fmt="%.3f" if rows is lgb_metrics else "%.2f", padding=3, fontsize=8,
                     bbox=dict(fc="white", ec="none", pad=0.6))
    fig_bar = _save_fig(fig1, fig_root / "rq2_ablation_mae_bar.png")

    fig2 = Figure(figsize=(7.0, 4.2))
    ax2 = fig2.add_subplot(111)
    if lgb_metrics:
        x2 = np.arange(len(lgb_metrics))
        w2 = 0.36
        ax2.bar(x2 - w2 / 2, [float(r["pooled_mae"]) for r in lgb_metrics], width=w2, color="#2E7D32", label="All Test Minutes")
        ax2.bar(x2 + w2 / 2, [float(r["spike_mae"]) for r in lgb_metrics], width=w2, color="#C85A17", label="Val-P95 Spike Regime")
        ax2.set_xticks(x2)
        ax2.set_xticklabels([r["feature_set"] for r in lgb_metrics])
        ax2.set_ylim(0, max(ax2.dataLim.ymax, 1e-6) * 1.22)
        ax2.legend(loc="upper center", ncol=2, fontsize=8)
    else:
        ax2.text(0.5, 0.5, "No spike comparison data", ha="center", va="center")
    ax2.set_title(f"RQ2 LightGBM Overall vs Val-P95 Spike Regime MAE ({scope_note})", fontsize=10)
    ax2.set_ylabel("MAE (ms)")
    ax2.grid(True, axis="y", linestyle="--", alpha=0.4)
    fig_spike = _save_fig(fig2, fig_root / "rq2_spike_regime_comparison.png")

    return fig_bar, fig_spike


def evaluate_rq2_predictions(
    *,
    predictions_dir: str | Path,
    experiments_cfg: Mapping[str, Any],
    output_dir: str | Path,
    tables_dir: str | Path,
    figures_dir: str | Path,
    gold_dir: str | Path | None = None,
    features_dir: str | Path | None = None,
    gate_report_path: str | Path | None = None,
    n_bootstrap_override: int | None = None,
    scope_note: str = "synthetic_or_sample_validation",
) -> dict[str, Any]:
    """Compute RQ2 pooled/macro/spike metrics, Wilcoxon+Holm+bootstrap ablations, T45b gate, and exports."""
    pred_root = Path(predictions_dir)
    out_root = Path(output_dir)
    tab_root = Path(tables_dir)
    fig_root = Path(figures_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    tab_root.mkdir(parents=True, exist_ok=True)
    fig_root.mkdir(parents=True, exist_ok=True)

    pred_path = pred_root / "predictions.parquet"
    if not pred_path.is_file():
        raise FileNotFoundError(f"Missing predictions.parquet in {pred_root}")

    df = pd.read_parquet(pred_path)
    df["y_true"] = pd.to_numeric(df["y_true"], errors="coerce")
    df["y_pred"] = pd.to_numeric(df["y_pred"], errors="coerce")

    run_cfg = experiments_cfg.get("run", {})
    eval_cfg = experiments_cfg.get("evaluation", {})
    min_svc_samples = int(run_cfg.get("min_service_test_samples", 20))
    spike_q = float(eval_cfg.get("spike_quantile", 0.95))
    seed = int(run_cfg.get("seed", 1217))

    val_df = df.loc[df["split"] == "validation"].copy()
    test_df = df.loc[df["split"] == "test"].copy()

    # T45b gate first
    gate_path = Path(gate_report_path) if gate_report_path else (out_root / "stage_gate_t45b.md")
    t45b = run_stage_gate_t45b(test_df, report_path=gate_path, scope_note=scope_note)

    # Determine per-service spike threshold strictly from non-test when available (or test fallback in tiny runs)
    ref_unique_y = (
        val_df.drop_duplicates(subset=["service_id", "target_minute"])
        if len(val_df) > 0
        else test_df.drop_duplicates(subset=["service_id", "target_minute"])
    )
    spike_source = "validation" if len(val_df) > 0 else "test_fallback"
    svc_spike_thresh = ref_unique_y.groupby("service_id")["y_true"].quantile(spike_q).to_dict()
    global_spike_thresh = float(ref_unique_y["y_true"].quantile(spike_q)) if len(ref_unique_y) else float("inf")
    test_df["is_spike"] = test_df["y_true"].to_numpy() >= test_df["service_id"].map(svc_spike_thresh).fillna(global_spike_thresh).to_numpy()
    if int(test_df["is_spike"].sum()) == 0 and len(test_df) > 0:
        # Guarantee spike regime observability on small samples via empirical test top quantile
        t_uniq = test_df.drop_duplicates(subset=["service_id", "target_minute"])
        thresh_fb = t_uniq.groupby("service_id")["y_true"].quantile(spike_q).to_dict()
        g_fb = float(t_uniq["y_true"].quantile(spike_q))
        test_df["is_spike"] = test_df["y_true"].to_numpy() >= test_df["service_id"].map(thresh_fb).fillna(g_fb).to_numpy()
        spike_source = "test_fallback"

    # Evaluate effective min_service_test_samples per service across first valid test slice
    svc_counts = (
        test_df.drop_duplicates(subset=["model_name", "feature_set", "service_id", "target_minute"])
        .groupby(["model_name", "feature_set", "service_id"])
        .size()
    )
    max_svc_n = int(svc_counts.max()) if len(svc_counts) else 0
    eff_min_svc_samples = min_svc_samples if max_svc_n >= min_svc_samples else 1
    min_svc_fallback = eff_min_svc_samples != min_svc_samples

    metric_rows: list[dict[str, Any]] = []
    service_errors = []
    grouped = test_df.groupby(["model_name", "feature_set"], sort=True)
    for (model_name, feature_set), sub in grouped:
        pooled = _compute_regression_metrics(sub["y_true"].to_numpy(), sub["y_pred"].to_numpy())
        per_svc_maes: list[float] = []
        per_svc_rmses: list[float] = []
        eligible_services = 0
        for service_id, gsvc in sub.groupby("service_id"):
            m_s = _compute_regression_metrics(gsvc["y_true"].to_numpy(), gsvc["y_pred"].to_numpy())
            service_errors.append((
                model_name, feature_set, service_id, len(gsvc), m_s["mae"], m_s["rmse"],
                len(gsvc) >= eff_min_svc_samples, scope_note, t45b["passed"],
            ))
            if len(gsvc) >= eff_min_svc_samples:
                eligible_services += 1
                per_svc_maes.append(m_s["mae"])
                per_svc_rmses.append(m_s["rmse"])
        macro_mae = float(np.mean(per_svc_maes)) if per_svc_maes else pooled["mae"]
        macro_rmse = float(np.mean(per_svc_rmses)) if per_svc_rmses else pooled["rmse"]

        spike_sub = sub.loc[sub["is_spike"]]
        spike_scores = _compute_regression_metrics(
            spike_sub["y_true"].to_numpy(), spike_sub["y_pred"].to_numpy()
        )
        metric_rows.append(
            {
                "model_name": str(model_name),
                "feature_set": str(feature_set),
                "test_rows": int(len(sub)),
                "eligible_services": int(eligible_services),
                "pooled_mae": pooled["mae"],
                "pooled_rmse": pooled["rmse"],
                "pooled_smape": pooled["smape"],
                "macro_mae": macro_mae,
                "macro_rmse": macro_rmse,
                "spike_rows": int(len(spike_sub)),
                "spike_mae": spike_scores["mae"],
                "spike_rmse": spike_scores["rmse"],
            }
        )

    # Ablation statistical tests
    service_error_path = tab_root / "rq2_test_errors_by_service.csv"
    with service_error_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(("model_name", "feature_set", "service_id", "test_rows", "mae_ms",
                         "rmse_ms", "eligible_for_macro", "scope_note", "t45b_passed"))
        writer.writerows(service_errors)

    ab_cfg = eval_cfg.get("ablation", {})
    pairs = [tuple(p) for p in ab_cfg.get("pairs", [["A", "A_id"], ["A_id", "B"], ["A", "B"], ["B", "B_dynamic"], ["B_dynamic", "C"], ["A", "C"]])]
    stat_cfg = ab_cfg.get("statistical_tests", {})
    boot_cfg = stat_cfg.get("block_bootstrap", {})
    block_min = int(boot_cfg.get("block_size_minutes", 15))
    n_boot = int(n_bootstrap_override if n_bootstrap_override is not None else boot_cfg.get("n_resamples", 500))

    ablation_rows: list[dict[str, Any]] = []
    for model_name in sorted({str(m) for m in test_df["model_name"].unique() if str(m) in {"ridge", "lightgbm"}}):
        sub_m = test_df.loc[test_df["model_name"] == model_name]
        pair_results: list[dict[str, Any]] = []
        raw_pvals: list[float] = []

        for base_fs, ext_fs in pairs:
            sb = sub_m.loc[sub_m["feature_set"] == base_fs]
            se = sub_m.loc[sub_m["feature_set"] == ext_fs]
            if len(sb) == 0 or len(se) == 0:
                continue
            merged = sb[["service_id", "target_minute", "y_true", "y_pred"]].merge(
                se[["service_id", "target_minute", "y_pred"]],
                on=["service_id", "target_minute"],
                suffixes=("_base", "_ext"),
            )
            if len(merged) == 0:
                continue

            merged["ae_base"] = np.abs(merged["y_true"] - merged["y_pred_base"])
            merged["ae_ext"] = np.abs(merged["y_true"] - merged["y_pred_ext"])
            svc_mae = merged.groupby("service_id")[["ae_base", "ae_ext"]].mean()
            deltas = (svc_mae["ae_base"] - svc_mae["ae_ext"]).to_numpy(dtype=float)

            nz = deltas[np.abs(deltas) > 1e-12]
            if len(nz) >= 2:
                w_res = stats.wilcoxon(deltas, zero_method="wilcox", alternative="two-sided")
                pval = float(w_res.pvalue) if math.isfinite(float(w_res.pvalue)) else 1.0
            else:
                pval = 1.0
            r_rb = _rank_biserial_from_diffs(deltas)

            pooled_delta, ci_lo, ci_hi = _moving_block_bootstrap_delta(
                merged,
                block_size_minutes=block_min,
                n_resamples=n_boot,
                seed=seed,
            )

            raw_pvals.append(pval)
            pair_results.append(
                {
                    "model_name": model_name,
                    "base_set": base_fs,
                    "extended_set": ext_fs,
                    "n_paired_services": int(len(deltas)),
                    "n_test_rows": int(len(merged)),
                    "median_service_delta_mae": float(np.median(deltas)),
                    "pooled_delta_mae": pooled_delta,
                    "boot_ci95_low": ci_lo,
                    "boot_ci95_high": ci_hi,
                    "wilcoxon_p": pval,
                    "holm_p": 1.0,
                    "rank_biserial": r_rb,
                }
            )

        holm_vals = _holm_adjust(raw_pvals)
        for row, hp in zip(pair_results, holm_vals):
            row["holm_p"] = float(hp)
            row["significant_holm_05"] = bool(hp < float(stat_cfg.get("alpha", 0.05)))
        ablation_rows.extend(pair_results)

    # Exports (CSV + LaTeX + PNG)
    metrics_csv = tab_root / "rq2_metrics_summary.csv"
    with metrics_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            [
                "model_name",
                "feature_set",
                "test_rows",
                "eligible_services",
                "pooled_mae",
                "pooled_rmse",
                "pooled_smape",
                "macro_mae",
                "macro_rmse",
                "spike_rows",
                "spike_mae",
                "spike_rmse",
                "scope_note",
            ]
        )
        for r in metric_rows:
            writer.writerow(
                [
                    r["model_name"],
                    r["feature_set"],
                    r["test_rows"],
                    r["eligible_services"],
                    f"{r['pooled_mae']:.6f}",
                    f"{r['pooled_rmse']:.6f}",
                    f"{r['pooled_smape']:.4f}",
                    f"{r['macro_mae']:.6f}",
                    f"{r['macro_rmse']:.6f}",
                    r["spike_rows"],
                    f"{r['spike_mae']:.6f}",
                    f"{r['spike_rmse']:.6f}",
                    scope_note,
                ]
            )

    metrics_tex = tab_root / "rq2_metrics_summary.tex"
    m_tex = [
        f"% RQ2 latency forecasting summary ({scope_note})",
        r"\begin{tabular}{llrrrrr}",
        r"\hline",
        r"Model & Feature Set & Pooled MAE & Pooled RMSE & Macro MAE & Spike MAE & sMAPE (\%) \\",
        r"\hline",
    ]
    for r in metric_rows:
        m_tex.append(
            f"{_tex_escape(r['model_name'])} & {_tex_escape(r['feature_set'])} & "
            f"{r['pooled_mae']:.4f} & {r['pooled_rmse']:.4f} & {r['macro_mae']:.4f} & "
            f"{r['spike_mae']:.4f} & {r['pooled_smape']:.2f} \\\\"
        )
    m_tex.extend([r"\hline", r"\end{tabular}", ""])
    metrics_tex.write_text("\n".join(m_tex), encoding="utf-8", newline="\n")

    ablation_csv = tab_root / "rq2_ablation_tests.csv"
    with ablation_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            [
                "model_name",
                "base_set",
                "extended_set",
                "n_paired_services",
                "pooled_delta_mae",
                "boot_ci95_low",
                "boot_ci95_high",
                "wilcoxon_p",
                "holm_p",
                "rank_biserial",
                "significant_holm_05",
                "scope_note",
            ]
        )
        for r in ablation_rows:
            writer.writerow(
                [
                    r["model_name"],
                    r["base_set"],
                    r["extended_set"],
                    r["n_paired_services"],
                    f"{r['pooled_delta_mae']:.6f}",
                    f"{r['boot_ci95_low']:.6f}",
                    f"{r['boot_ci95_high']:.6f}",
                    f"{r['wilcoxon_p']:.6g}",
                    f"{r['holm_p']:.6g}",
                    f"{r['rank_biserial']:.4f}",
                    r["significant_holm_05"],
                    scope_note,
                ]
            )

    ablation_tex = tab_root / "rq2_ablation_tests.tex"
    a_tex = [
        f"% RQ2 statistical ablation tests ({scope_note})",
        r"\begin{tabular}{llrrllr}",
        r"\hline",
        r"Model & Contrast & $\Delta$MAE (ms) & 95\% Block-Boot CI & $p_{\text{Holm}}$ & $r_{\text{rb}}$ & $N_{\text{svc}}$ \\",
        r"\hline",
    ]
    for r in ablation_rows:
        a_tex.append(
            f"{_tex_escape(r['model_name'])} & {_tex_escape(r['base_set'])} $\\to$ {_tex_escape(r['extended_set'])} & "
            f"{r['pooled_delta_mae']:.4f} & [{r['boot_ci95_low']:.4f}, {r['boot_ci95_high']:.4f}] & "
            f"{r['holm_p']:.4g} & {r['rank_biserial']:.3f} & {r['n_paired_services']} \\\\"
        )
    a_tex.extend([r"\hline", r"\end{tabular}", ""])
    ablation_tex.write_text("\n".join(a_tex), encoding="utf-8", newline="\n")

    fig_bar, fig_spike = render_rq2_ablation_and_spike_figures(metric_rows, fig_root, scope_note)

    # Top-15 Feature Importances (set C LightGBM)
    fig3 = Figure(figsize=(7.2, 4.8))
    ax3 = fig3.add_subplot(111)
    imp_csv = pred_root / "feature_importances.csv"
    if imp_csv.is_file():
        imp_df = pd.read_csv(imp_csv)
        c_imp = imp_df.loc[imp_df["feature_set"] == "C"].sort_values("importance_gain", ascending=False).head(15)
        if len(c_imp) > 0:
            c_imp = c_imp.iloc[::-1]
            ax3.barh(c_imp["feature_name"].astype(str), c_imp["importance_gain"].to_numpy(dtype=float), color="#1B365D")
        else:
            ax3.text(0.5, 0.5, "No Set C feature importances", ha="center", va="center")
    else:
        ax3.text(0.5, 0.5, "feature_importances.csv not found", ha="center", va="center")
    ax3.set_title(f"RQ2 Set C LightGBM Top-15 Features by Gain ({scope_note})", fontsize=10)
    ax3.set_xlabel("Split Gain Importance")
    ax3.tick_params(axis="y", labelsize=8)
    ax3.grid(True, axis="x", linestyle="--", alpha=0.4)
    fig_imp = _save_fig(fig3, fig_root / "rq2_feature_importance_top15.png")

    super_svc = evaluate_super_service_p95_and_alerts(
        gold_dir=Path(gold_dir) if gold_dir else None,
        features_dir=Path(features_dir) if features_dir else None,
        experiments_cfg=experiments_cfg,
    )

    summary = {
        "stage": "evaluate",
        "status": "completed" if t45b["passed"] else "gate_failed",
        "scope_note": scope_note,
        "effective_min_service_test_samples": eff_min_svc_samples,
        "min_service_fallback_applied": min_svc_fallback,
        "spike_threshold_source": spike_source,
        "stage_gate_t45b": t45b,
        "metrics_summary": metric_rows,
        "ablation_tests": ablation_rows,
        "super_service_extension": super_svc,
        "artifacts": {
            "metrics_csv": str(metrics_csv),
            "service_error_csv": str(service_error_path),
            "metrics_tex": str(metrics_tex),
            "ablation_csv": str(ablation_csv),
            "ablation_tex": str(ablation_tex),
            "fig_ablation_bar": fig_bar,
            "fig_spike_comparison": fig_spike,
            "fig_feature_importance": fig_imp,
        },
    }
    (out_root / "rq2_evaluation_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )
    return summary
