"""RQ2 next-minute RPC latency forecasting baselines, Ridge regression, and Global LightGBM."""

from __future__ import annotations

import csv
import inspect
import json
import math
from pathlib import Path
from typing import Any, Mapping, Sequence
from uuid import uuid4

import lightgbm as lgb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.preprocessing import StandardScaler

FEATURE_SETS_ORDER: tuple[str, ...] = ("A", "A_id", "B", "B_dynamic", "C")
_QUALITY_FLAG_COLS: tuple[str, ...] = (
    "has_valid_target",
    "is_train_warmup",
    "has_features_a",
    "has_features_b",
    "has_features_c",
    "is_unseen_in_train_graph",
)


def _coerce_bool_series(series: pd.Series) -> pd.Series:
    if pd.api.types.is_bool_dtype(series.dtype) and not series.isna().any():
        return series.astype(bool)
    return pd.Series(
        [False if pd.isna(v) else bool(v) for v in series],
        index=series.index,
        dtype=bool,
    )


def _transform_target(y: np.ndarray, mode: str) -> np.ndarray:
    arr = np.asarray(y, dtype=float)
    if mode == "log1p":
        return np.log1p(np.maximum(arr, 0.0))
    return arr


def _inverse_target(pred: np.ndarray, mode: str) -> np.ndarray:
    arr = np.asarray(pred, dtype=float)
    if mode == "log1p":
        return np.maximum(np.expm1(np.clip(arr, -20.0, 20.0)), 0.0)
    return np.maximum(arr, 0.0)


def _calc_mae_rmse(y_true: np.ndarray, y_pred: np.ndarray) -> dict[str, float]:
    err = np.asarray(y_true, dtype=float) - np.asarray(y_pred, dtype=float)
    return {
        "mae": float(np.mean(np.abs(err))) if len(err) else float("nan"),
        "rmse": float(np.sqrt(np.mean(err * err))) if len(err) else float("nan"),
    }


def _generate_lgbm_trial_configs(
    search_space: Mapping[str, Sequence[Any]],
    *,
    max_trials: int,
    seed: int,
) -> list[dict[str, Any]]:
    """Generate identical deterministic trial sequence across every feature set."""
    rng = np.random.default_rng(int(seed))
    keys = [
        "num_leaves",
        "learning_rate",
        "n_estimators",
        "min_child_samples",
        "subsample",
        "colsample_bytree",
    ]
    defaults: dict[str, Sequence[Any]] = {
        "num_leaves": [15, 31, 63],
        "learning_rate": [0.03, 0.05, 0.1],
        "n_estimators": [100, 300],
        "min_child_samples": [10, 20, 50],
        "subsample": [0.8, 1.0],
        "colsample_bytree": [0.8, 1.0],
    }
    grid = {k: list(search_space.get(k, defaults[k])) or list(defaults[k]) for k in keys}
    trials: list[dict[str, Any]] = []
    seen: set[tuple[Any, ...]] = set()
    budget = max(1, int(max_trials))

    # First trial is always median-ish canonical config
    first = {k: vals[len(vals) // 2] if len(vals) > 1 else vals[0] for k, vals in grid.items()}
    trials.append(first)
    seen.add(tuple(first[k] for k in keys))

    attempts = 0
    while len(trials) < budget and attempts < budget * 12:
        attempts += 1
        cand = {k: vals[int(rng.integers(0, len(vals)))] for k, vals in grid.items()}
        sig = tuple(cand[k] for k in keys)
        if sig not in seen:
            seen.add(sig)
            trials.append(cand)
    return trials[:budget]


class PersistenceForecaster:
    """Baseline forecasting `y(s, t+1) = mean_rt_ms(s, t)` with Train median fallback."""

    def __init__(self) -> None:
        self.svc_medians: dict[str, float] = {}
        self.global_median: float = 0.0

    def fit(self, train_df: pd.DataFrame, target_col: str = "y_mean_rpc_rt_ms") -> "PersistenceForecaster":
        valid = pd.to_numeric(train_df[target_col], errors="coerce").dropna()
        self.global_median = float(valid.median()) if len(valid) else 0.0
        self.svc_medians = (
            train_df.groupby("service_id")[target_col]
            .median()
            .dropna()
            .astype(float)
            .to_dict()
        )
        return self

    def predict(self, df: pd.DataFrame) -> np.ndarray:
        base = pd.to_numeric(df["mean_rt_ms"], errors="coerce")
        fallback = df["service_id"].map(self.svc_medians).fillna(self.global_median)
        return np.maximum(base.fillna(fallback).to_numpy(dtype=float), 0.0)


class MovingAverageForecaster:
    """Causal rolling moving-average baseline using precomputed `rt_roll_mean_{window}m`."""

    def __init__(self, window_minutes: int = 5) -> None:
        self.window_minutes = int(window_minutes)
        self.svc_medians: dict[str, float] = {}
        self.global_median: float = 0.0

    def fit(self, train_df: pd.DataFrame, target_col: str = "y_mean_rpc_rt_ms") -> "MovingAverageForecaster":
        valid = pd.to_numeric(train_df[target_col], errors="coerce").dropna()
        self.global_median = float(valid.median()) if len(valid) else 0.0
        self.svc_medians = (
            train_df.groupby("service_id")[target_col]
            .median()
            .dropna()
            .astype(float)
            .to_dict()
        )
        return self

    def predict(self, df: pd.DataFrame) -> np.ndarray:
        col = f"rt_roll_mean_{self.window_minutes}m"
        if col in df.columns:
            series = pd.to_numeric(df[col], errors="coerce")
        elif "mean_rt_ms" in df.columns:
            series = pd.to_numeric(df["mean_rt_ms"], errors="coerce")
        else:
            series = pd.Series(np.nan, index=df.index)
        fallback = df["service_id"].map(self.svc_medians).fillna(self.global_median)
        if "mean_rt_ms" in df.columns:
            series = series.fillna(pd.to_numeric(df["mean_rt_ms"], errors="coerce"))
        return np.maximum(series.fillna(fallback).to_numpy(dtype=float), 0.0)


class RidgeForecaster:
    """Regularized linear regression with strictly Train-only median imputer & StandardScaler."""

    def __init__(
        self,
        feature_columns: Sequence[str],
        *,
        alphas: Sequence[float] = (0.01, 0.1, 1.0, 10.0, 100.0),
        target_transform: str = "log1p",
        seed: int = 1217,
    ) -> None:
        self.feature_columns = list(feature_columns)
        self.alphas = [float(a) for a in alphas]
        self.target_transform = str(target_transform)
        self.seed = int(seed)
        self.imputer = SimpleImputer(strategy="median", keep_empty_features=True)
        self.scaler = StandardScaler()
        self.model: Ridge | None = None
        self.best_alpha: float = self.alphas[0]
        self.best_val_mae: float = float("nan")

    def fit(
        self,
        train_df: pd.DataFrame,
        val_df: pd.DataFrame | None = None,
        target_col: str = "y_mean_rpc_rt_ms",
    ) -> "RidgeForecaster":
        if val_df is None or val_df.empty:
            raise ValueError("Ridge tuning requires a nonempty validation split after cohort filtering.")
        X_tr_raw = train_df[self.feature_columns].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=float)
        y_tr_raw = train_df[target_col].to_numpy(dtype=float)
        y_tr = _transform_target(y_tr_raw, self.target_transform)

        X_tr_imp = self.imputer.fit_transform(X_tr_raw)
        X_tr = self.scaler.fit_transform(X_tr_imp)

        X_va_raw = val_df[self.feature_columns].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=float)
        X_va = self.scaler.transform(self.imputer.transform(X_va_raw))
        y_va_raw = val_df[target_col].to_numpy(dtype=float)
        if len(X_va) == 0 or len(y_va_raw) == 0:
            raise ValueError("Ridge tuning requires a nonempty validation split after cohort filtering.")

        best_model: Ridge | None = None
        best_alpha = self.alphas[0]
        best_mae = float("inf")
        for alpha in self.alphas:
            cand = Ridge(alpha=alpha, random_state=self.seed)
            cand.fit(X_tr, y_tr)
            preds = _inverse_target(cand.predict(X_va), self.target_transform)
            mae = float(np.mean(np.abs(y_va_raw - preds)))
            if math.isfinite(mae) and mae < best_mae:
                best_mae = mae
                best_alpha = alpha
                best_model = cand

        if best_model is None:
            best_model = Ridge(alpha=self.alphas[0], random_state=self.seed).fit(X_tr, y_tr)
            best_mae = float("nan")

        self.model = best_model
        self.best_alpha = best_alpha
        self.best_val_mae = best_mae
        return self

    def predict(self, df: pd.DataFrame) -> np.ndarray:
        if self.model is None:
            raise RuntimeError("RidgeForecaster must be fit before calling predict().")
        X_raw = df[self.feature_columns].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=float)
        X = self.scaler.transform(self.imputer.transform(X_raw))
        return _inverse_target(self.model.predict(X), self.target_transform)


class GlobalLightGBMForecaster:
    """Deterministic global LightGBM regressor tuned with equal HPO budget & early stopping."""

    def __init__(
        self,
        feature_columns: Sequence[str],
        *,
        fixed_params: Mapping[str, Any] | None = None,
        search_space: Mapping[str, Sequence[Any]] | None = None,
        max_trials: int = 30,
        early_stopping_rounds: int = 30,
        target_transform: str = "log1p",
        seed: int = 1217,
        n_jobs: int = 2,
    ) -> None:
        self.feature_columns = list(feature_columns)
        self.fixed_params = dict(fixed_params or {})
        self.search_space = dict(search_space or {})
        self.max_trials = int(max_trials)
        self.early_stopping_rounds = int(early_stopping_rounds)
        self.target_transform = str(target_transform)
        self.seed = int(seed)
        self.n_jobs = int(n_jobs)
        self.model: lgb.LGBMRegressor | None = None
        self.best_params: dict[str, Any] = {}
        self.best_val_mae: float = float("nan")
        self.trials_evaluated: int = 0

    def _prepare_frame(self, df: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
        X = df[self.feature_columns].copy()
        cat_cols: list[str] = []
        for col in self.feature_columns:
            X[col] = pd.to_numeric(X[col], errors="coerce")
            if col == "service_id_code":
                # Map unseen (-1) or NaN safely into integer codes >= 0 or category
                X[col] = X[col].fillna(-1).astype(int)
                cat_cols.append(col)
        return X, cat_cols

    def fit(
        self,
        train_df: pd.DataFrame,
        val_df: pd.DataFrame | None = None,
        target_col: str = "y_mean_rpc_rt_ms",
    ) -> "GlobalLightGBMForecaster":
        if val_df is None or val_df.empty:
            raise ValueError("LightGBM tuning requires a nonempty validation split after cohort filtering.")
        X_tr, cat_cols = self._prepare_frame(train_df)
        y_tr_raw = train_df[target_col].to_numpy(dtype=float)
        y_tr = _transform_target(y_tr_raw, self.target_transform)

        X_va, _ = self._prepare_frame(val_df)
        y_va_raw = val_df[target_col].to_numpy(dtype=float)
        y_va = _transform_target(y_va_raw, self.target_transform)

        trials = _generate_lgbm_trial_configs(
            self.search_space, max_trials=self.max_trials, seed=self.seed
        )
        base_params = {
            "objective": str(self.fixed_params.get("objective", "regression_l1")),
            "random_state": self.seed,
            "deterministic": True,
            "force_col_wise": True,
            "n_jobs": self.n_jobs,
            "verbose": -1,
        }

        best_model: lgb.LGBMRegressor | None = None
        best_params: dict[str, Any] = {}
        best_mae = float("inf")
        n_tr = len(X_tr)

        for trial in trials:
            self.trials_evaluated += 1
            eff_min_child = min(int(trial["min_child_samples"]), max(2, n_tr // 5))
            eff_leaves = min(int(trial["num_leaves"]), max(4, n_tr // 2))
            params = {
                **base_params,
                "num_leaves": eff_leaves,
                "learning_rate": float(trial["learning_rate"]),
                "n_estimators": int(trial["n_estimators"]),
                "min_child_samples": eff_min_child,
                "subsample": float(trial["subsample"]),
                "subsample_freq": 1 if float(trial["subsample"]) < 1.0 else 0,
                "colsample_bytree": float(trial["colsample_bytree"]),
            }
            reg = lgb.LGBMRegressor(**params)
            fit_kwargs: dict[str, Any] = {}
            if cat_cols:
                fit_kwargs["categorical_feature"] = cat_cols
            if self.early_stopping_rounds > 0:
                fit_kwargs["callbacks"] = [
                    lgb.early_stopping(stopping_rounds=self.early_stopping_rounds, verbose=False)
                ]
                if "eval_X" in inspect.signature(reg.fit).parameters:
                    fit_kwargs["eval_X"] = X_va
                    fit_kwargs["eval_y"] = y_va
                else:
                    fit_kwargs["eval_set"] = [(X_va, y_va)]
            reg.fit(X_tr, y_tr, **fit_kwargs)
            preds = _inverse_target(reg.predict(X_va), self.target_transform)
            mae = float(np.mean(np.abs(y_va_raw - preds)))
            if math.isfinite(mae) and mae < best_mae:
                best_mae = mae
                best_model = reg
                best_params = {**params, "best_iteration": getattr(reg, "best_iteration_", params["n_estimators"])}

        self.model = best_model
        self.best_params = best_params
        self.best_val_mae = best_mae
        return self

    def predict(self, df: pd.DataFrame) -> np.ndarray:
        if self.model is None:
            raise RuntimeError("GlobalLightGBMForecaster must be fit before calling predict().")
        X, _ = self._prepare_frame(df)
        return _inverse_target(self.model.predict(X), self.target_transform)

    def feature_importances(self) -> list[dict[str, Any]]:
        if self.model is None:
            return []
        gains = self.model.booster_.feature_importance(importance_type="gain")
        splits = self.model.booster_.feature_importance(importance_type="split")
        return [
            {
                "feature_name": col,
                "importance_gain": float(gains[idx]),
                "importance_split": int(splits[idx]),
            }
            for idx, col in enumerate(self.feature_columns)
        ]


def train_rq2_models_from_features(
    *,
    features_dir: str | Path,
    output_dir: str | Path,
    experiments_cfg: Mapping[str, Any],
    max_trials_override: int | None = None,
    n_jobs_override: int | None = None,
    cohort_only: bool = True,
    compression: str = "zstd",
    run_id: str | None = None,
) -> dict[str, Any]:
    """Train baselines, Ridge, and Global LightGBM across A, A_id, B, B_dynamic, C."""
    feat_root = Path(features_dir)
    out_root = Path(output_dir)
    out_root.mkdir(parents=True, exist_ok=True)

    feat_path = feat_root / "features_table.parquet"
    manifest_path = feat_root / "feature_manifest.json"
    if not feat_path.is_file() or not manifest_path.is_file():
        raise FileNotFoundError(
            f"Missing features_table.parquet or feature_manifest.json in {feat_root}"
        )

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    feature_sets_map: dict[str, list[str]] = manifest["feature_sets"]
    target_col = str(manifest.get("target_column", "y_mean_rpc_rt_ms"))

    df = pd.read_parquet(feat_path)
    if cohort_only:
        mask = (
            _coerce_bool_series(df["has_valid_target"])
            & df["split"].isin(["train", "validation", "test"])
            & (~_coerce_bool_series(df["is_train_warmup"]))
            & _coerce_bool_series(df["has_features_a"])
            & _coerce_bool_series(df["has_features_b"])
            & _coerce_bool_series(df["has_features_c"])
        )
        df = df.loc[mask].copy()
    else:
        mask = (
            _coerce_bool_series(df["has_valid_target"])
            & df["split"].isin(["train", "validation", "test"])
            & (~_coerce_bool_series(df["is_train_warmup"]))
        )
        df = df.loc[mask].copy()

    df = df.sort_values(["target_minute", "service_id"]).reset_index(drop=True)
    train_df = df.loc[df["split"] == "train"].copy()
    val_df = df.loc[df["split"] == "validation"].copy()
    test_df = df.loc[df["split"] == "test"].copy()
    if len(train_df) == 0 or len(val_df) == 0 or len(test_df) == 0:
        raise ValueError(
            f"Insufficient modeling rows after cohort filter (train={len(train_df)}, val={len(val_df)}, test={len(test_df)})"
        )

    eval_eval_df = df.loc[df["split"].isin(["validation", "test"])].copy()
    if run_id is None:
        run_id = f"train_{uuid4().hex}"
    elif not run_id.strip():
        raise ValueError("run_id must contain a non-whitespace character")
    run_cfg = experiments_cfg.get("run", {})
    models_cfg = experiments_cfg.get("models", {})
    seed = int(run_cfg.get("seed", 1217))
    target_transform = str(run_cfg.get("target_transform", "log1p"))

    pred_frames: list[pd.DataFrame] = []
    summary_records: list[dict[str, Any]] = []
    importance_rows: list[dict[str, Any]] = []

    def _record_preds(model_name: str, feature_set: str, preds_arr: np.ndarray, extra_meta: dict[str, Any]) -> None:
        sub = eval_eval_df[
            ["service_id", "forecast_origin_minute", "target_minute", "split", target_col, "total_provider_rpc_mcr"]
        ].copy()
        sub = sub.rename(columns={target_col: "y_true"})
        sub["model_name"] = model_name
        sub["feature_set"] = feature_set
        sub["y_pred"] = np.asarray(preds_arr, dtype=float)
        pred_frames.append(sub)

        t_mask = sub["split"] == "test"
        v_mask = sub["split"] == "validation"
        test_scores = _calc_mae_rmse(sub.loc[t_mask, "y_true"].to_numpy(), sub.loc[t_mask, "y_pred"].to_numpy())
        val_scores = (
            _calc_mae_rmse(sub.loc[v_mask, "y_true"].to_numpy(), sub.loc[v_mask, "y_pred"].to_numpy())
            if int(v_mask.sum()) > 0
            else {"mae": float("nan"), "rmse": float("nan")}
        )
        summary_records.append(
            {
                "model_name": model_name,
                "feature_set": feature_set,
                "n_features": len(feature_sets_map.get(feature_set, [])),
                "val_mae": val_scores["mae"],
                "val_rmse": val_scores["rmse"],
                "test_mae": test_scores["mae"],
                "test_rmse": test_scores["rmse"],
                **extra_meta,
            }
        )

    # 1. Baselines
    pers_cfg = models_cfg.get("persistence", {})
    if bool(pers_cfg.get("enabled", True)):
        p_model = PersistenceForecaster().fit(train_df, target_col=target_col)
        _record_preds("persistence", "baseline", p_model.predict(eval_eval_df), {"params": {}})

    ma_cfg = models_cfg.get("moving_average", {})
    if bool(ma_cfg.get("enabled", True)):
        win_list = [int(w) for w in ma_cfg.get("window_minutes", [5])]
        for win in win_list:
            ma_model = MovingAverageForecaster(window_minutes=win).fit(train_df, target_col=target_col)
            _record_preds(
                f"moving_average_{win}m",
                "baseline",
                ma_model.predict(eval_eval_df),
                {"params": {"window_minutes": win}},
            )

    # 2. Ridge across configured feature sets
    ridge_cfg = models_cfg.get("ridge", {})
    if bool(ridge_cfg.get("enabled", True)):
        alphas = [float(a) for a in ridge_cfg.get("alphas", [0.01, 0.1, 1.0, 10.0, 100.0])]
        fsets = [str(f) for f in ridge_cfg.get("feature_sets", FEATURE_SETS_ORDER) if f in feature_sets_map]
        for fset in fsets:
            rm = RidgeForecaster(
                feature_sets_map[fset],
                alphas=alphas,
                target_transform=target_transform,
                seed=seed,
            ).fit(train_df, val_df, target_col=target_col)
            _record_preds(
                "ridge",
                fset,
                rm.predict(eval_eval_df),
                {
                    "selection_split": "validation",
                    "selection_rows": int(len(val_df)),
                    "selection_mae_ms": rm.best_val_mae,
                    "params": {"alpha": rm.best_alpha, "target_transform": target_transform},
                },
            )

    # 3. Global LightGBM across configured feature sets with identical HPO trial budget
    lgb_cfg = models_cfg.get("lightgbm", {})
    if bool(lgb_cfg.get("enabled", True)):
        tuning = lgb_cfg.get("tuning", {})
        max_trials = int(
            max_trials_override if max_trials_override is not None else tuning.get("max_trials", 30)
        )
        early_stop = int(tuning.get("early_stopping_rounds", 30))
        fixed = dict(lgb_cfg.get("fixed_params", {}))
        cfg_n_jobs = int(fixed.get("n_jobs", 2))
        n_jobs = int(n_jobs_override if n_jobs_override is not None else (2 if cfg_n_jobs < 0 else cfg_n_jobs))
        fsets = [str(f) for f in lgb_cfg.get("feature_sets", FEATURE_SETS_ORDER) if f in feature_sets_map]
        for fset in fsets:
            lm = GlobalLightGBMForecaster(
                feature_sets_map[fset],
                fixed_params=fixed,
                search_space=tuning.get("search_space", {}),
                max_trials=max_trials,
                early_stopping_rounds=early_stop,
                target_transform=target_transform,
                seed=seed,
                n_jobs=n_jobs,
            ).fit(train_df, val_df, target_col=target_col)
            _record_preds(
                "lightgbm",
                fset,
                lm.predict(eval_eval_df),
                {
                    "trials_evaluated": lm.trials_evaluated,
                    "selection_split": "validation",
                    "selection_rows": len(val_df),
                    "selection_mae_ms": lm.best_val_mae,
                    "params": lm.best_params,
                },
            )
            for row in lm.feature_importances():
                importance_rows.append({"model_name": "lightgbm", "feature_set": fset, **row})

    pred_path = out_root / "predictions.parquet"
    if pred_frames:
        flag_names = [
            col
            for col in _QUALITY_FLAG_COLS
            if col != "is_unseen_in_train_graph" or col in eval_eval_df.columns
        ]
        quality_flags = pa.StructArray.from_arrays(
            [
                pa.array(
                    _coerce_bool_series(eval_eval_df[col]),
                    type=pa.bool_(),
                    from_pandas=True,
                )
                if col in eval_eval_df.columns
                else pa.nulls(len(eval_eval_df), type=pa.bool_())
                for col in flag_names
            ],
            names=flag_names,
        )
        batches = []
        for frame in pred_frames:
            table = pa.Table.from_pandas(frame.assign(run_id=run_id), preserve_index=False)
            table = table.append_column("y_true_mean_rpc_rt_ms", table["y_true"])
            table = table.append_column("y_pred_mean_rpc_rt_ms", table["y_pred"])
            batches.append(table.append_column("quality_flags", quality_flags))
        table = pa.concat_tables(batches)
        pq.write_table(table, pred_path, compression=compression)

    imp_path = out_root / "feature_importances.csv"
    with imp_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["model_name", "feature_set", "feature_name", "importance_gain", "importance_split"])
        for row in sorted(
            importance_rows,
            key=lambda r: (r["model_name"], r["feature_set"], -float(r["importance_gain"])),
        ):
            writer.writerow(
                [
                    row["model_name"],
                    row["feature_set"],
                    row["feature_name"],
                    f"{float(row['importance_gain']):.6f}",
                    int(row["importance_split"]),
                ]
            )

    summary = {
        "stage": "train",
        "run_id": run_id,
        "status": "completed",
        "seed": seed,
        "target_transform": target_transform,
        "cohort_only": cohort_only,
        "split_counts": {
            "train": int(len(train_df)),
            "validation": int(len(val_df)),
            "test": int(len(test_df)),
            "train_services": int(train_df["service_id"].nunique()),
            "test_services": int(test_df["service_id"].nunique()),
        },
        "predictions_path": str(pred_path),
        "feature_importances_path": str(imp_path),
        "models": summary_records,
    }
    (out_root / "training_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )
    return summary
