"""Out-of-core DuckDB SQL + NetworKit feature engineering builder for RQ2 (A, A_id, B, B_dynamic, C).

Strictly enforces:
- Causal millisecond-grid point lags and `RANGE` rolling windows (missing minutes never shift).
- Train-only service encoding and historical service priors (`train_service_mean_rt`, etc.).
- Causal pre-`t` expanding or warmup-only graph snapshots via NetworKit (`distribute_sinks=True`).
- True co-located neighbor host contention excluding own containers (`coloc_other_*`).
- Zero Alibaba Issue #119 `node_cpu - sum(container_cpu)` expressions.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
import re
import shutil
from typing import Any, Mapping, Sequence

import duckdb

from ie212.gold.splits import TemporalSplitBoundaries, compute_expanding_graph_cutoffs
from ie212.graphs.centrality import CentralityConfig, compute_service_centrality

_FORBIDDEN_CPU_SUBTRACT_RE = re.compile(
    r"node_cpu\w*\s*-\s*sum\(\s*(?:instance|container)_cpu",
    re.IGNORECASE,
)

FEATURE_GROUPS: tuple[str, ...] = ("A", "A_id", "B", "B_dynamic", "C")


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_file_list(paths: Sequence[str]) -> str:
    return "[" + ", ".join(_sql_str(p) for p in paths) + "]"


def _resolve_parquet_files(candidates: Sequence[Path]) -> list[str]:
    for cand in candidates:
        files: list[Path] = []
        if cand.is_file():
            files = [cand]
        elif cand.is_dir():
            files = sorted(cand.rglob("*.parquet"))
        if files:
            return [f.resolve().as_posix() for f in files]
    return []


def _validate_no_forbidden_feature_names(columns: Sequence[str]) -> list[str]:
    bad: list[str] = []
    for col in columns:
        norm = " ".join(str(col).strip().lower().split())
        if "node_cpu_usage - sum(instance_cpu_usage)" in norm or _FORBIDDEN_CPU_SUBTRACT_RE.search(norm):
            bad.append(col)
    if bad:
        raise ValueError(f"Forbidden Issue #119 feature column name(s) detected: {bad}")
    return list(columns)


def build_feature_sets_from_gold(
    *,
    gold_dir: str | Path,
    output_dir: str | Path,
    features_cfg: Mapping[str, Any],
    graph_mode: str = "expanding",
    memory_limit: str = "2GB",
    threads: int = 2,
    compression: str = "zstd",
    dry_run: bool = False,
) -> dict[str, Any]:
    """Build `features_table.parquet` and `feature_manifest.json` with A, A_id, B, B_dynamic, C."""
    gold_root = Path(gold_dir)
    out_root = Path(output_dir)

    sm_files = _resolve_parquet_files(
        [gold_root / "service_minute.parquet", gold_root / "service_minute_index.parquet", gold_root / "service_minute"]
    )
    if not sm_files:
        raise FileNotFoundError(f"No service_minute Parquet found in {gold_root}")

    call_files = _resolve_parquet_files(
        [
            gold_root / "canonical_calls.parquet",
            gold_root / "calls_canonical.parquet",
            gold_root / "annotated_calls.parquet",
            gold_root / "train_only_calls.parquet",
            gold_root.parent / "silver" / "calls_canonical",
            gold_root.parent / "silver" / "calls_canonical.parquet",
        ]
    )
    edge_files = _resolve_parquet_files([gold_root / "service_edges.parquet", gold_root / "service_edges"])

    boundaries_path = gold_root / "split_boundaries.json"
    boundaries_raw: dict[str, Any] | None = (
        json.loads(boundaries_path.read_text(encoding="utf-8"))
        if boundaries_path.is_file()
        else None
    )

    if dry_run:
        return {
            "stage": "features",
            "status": "dry_run",
            "gold_dir": str(gold_root),
            "output_dir": str(out_root),
            "graph_mode": graph_mode,
            "service_minute_files": len(sm_files),
            "call_files": len(call_files),
            "edge_files": len(edge_files),
            "has_split_boundaries": boundaries_raw is not None,
        }

    out_root.mkdir(parents=True, exist_ok=True)
    target_cfg = features_cfg.get("target", {})
    step_ms = int(target_cfg.get("expected_window_ms", 60_000))
    fs_cfg = features_cfg.get("feature_sets", {})
    a_cfg = fs_cfg.get("A", {})
    b_cfg = fs_cfg.get("B", {})
    exp_cfg = features_cfg.get("expanding_graph", {})

    lags_min = sorted({int(x) for x in a_cfg.get("lags_minutes", [1, 2, 3, 5, 10, 15]) if int(x) >= 1})
    roll_wins = sorted({int(x) for x in a_cfg.get("rolling_windows_minutes", [5, 15, 30]) if int(x) >= 2})

    con = duckdb.connect(":memory:")
    tmp_dir = (out_root / ".duckdb_tmp").resolve()
    tmp_dir.mkdir(parents=True, exist_ok=True)
    try:
        safe_limit = str(memory_limit).replace("'", "")
        con.execute(f"SET memory_limit = '{safe_limit}'")
        con.execute(f"SET threads = {max(1, int(threads))}")
        con.execute(f"SET temp_directory = {_sql_str(tmp_dir.as_posix())}")

        con.execute(
            f"CREATE TEMP VIEW v_sm_src AS SELECT * FROM read_parquet({_sql_file_list(sm_files)}, union_by_name=true)"
        )
        sm_cols = {r[0] for r in con.execute("DESCRIBE v_sm_src").fetchall()}

        # Ensure optional co-location columns always exist cleanly even on older test Gold tables
        coloc_select = [
            f"CAST({col} AS DOUBLE) AS {col}"
            if col in sm_cols
            else f"CAST(NULL AS DOUBLE) AS {col}"
            for col in (
                "coloc_other_cpu_sum",
                "coloc_other_mem_sum",
                "coloc_other_container_count",
                "coloc_other_service_count",
            )
        ]

        bounds = con.execute("SELECT MIN(minute_ts), MAX(minute_ts) FROM v_sm_src").fetchone()
        min_min = int(bounds[0]) if bounds and bounds[0] is not None else 0
        max_min = int(bounds[1]) if bounds and bounds[1] is not None else step_ms
        span_ms = max(float(max_min - min_min), float(step_ms))

        # ------------------------------------------------------------------
        # Stage 1 (Set A): Causal RANGE rolling windows & exact millisecond lags
        # ------------------------------------------------------------------
        roll_exprs: list[str] = []
        for w in roll_wins:
            lookback_ms = (w - 1) * step_ms
            w_clause = f"OVER (PARTITION BY service_id ORDER BY minute_ts RANGE BETWEEN {lookback_ms} PRECEDING AND CURRENT ROW)"
            roll_exprs.extend(
                [
                    f"AVG(mean_rt_ms) {w_clause} AS rt_roll_mean_{w}m",
                    f"COALESCE(STDDEV_POP(mean_rt_ms) {w_clause}, 0.0) AS rt_roll_std_{w}m",
                    f"MAX(mean_rt_ms) {w_clause} AS rt_roll_max_{w}m",
                    f"AVG(total_provider_rpc_mcr) {w_clause} AS mcr_roll_mean_{w}m",
                    f"AVG(mean_instance_cpu_usage) {w_clause} AS cpu_roll_mean_{w}m",
                    f"AVG(mean_instance_memory_usage) {w_clause} AS mem_roll_mean_{w}m",
                ]
            )
        # Host rolling windows for Set C (strictly causal on minute_ts <= t)
        roll_c_lookback = 4 * step_ms
        c_clause = f"OVER (PARTITION BY service_id ORDER BY minute_ts RANGE BETWEEN {roll_c_lookback} PRECEDING AND CURRENT ROW)"
        roll_exprs.extend(
            [
                f"AVG(mean_host_cpu_usage) {c_clause} AS host_cpu_roll_mean_5m",
                f"AVG(coloc_other_cpu_sum) {c_clause} AS coloc_other_cpu_roll_mean_5m",
            ]
        )

        con.execute(
            f"""
            CREATE TEMP TABLE t_sm_base AS
            SELECT
                service_id,
                CAST(minute_ts AS BIGINT) AS minute_ts,
                CAST(forecast_origin_minute AS BIGINT) AS forecast_origin_minute,
                CAST(target_minute AS BIGINT) AS target_minute,
                split,
                COALESCE(is_train_warmup, FALSE) AS is_train_warmup,
                COALESCE(is_unseen_in_train_graph, FALSE) AS is_unseen_in_train_graph,
                COALESCE(has_valid_target, FALSE) AS has_valid_target,
                COALESCE(has_features_a, FALSE) AS has_features_a,
                COALESCE(has_features_b, FALSE) AS has_features_b,
                COALESCE(has_features_c, FALSE) AS has_features_c,
                CAST(container_count AS DOUBLE) AS container_count,
                CAST(host_count AS DOUBLE) AS host_count,
                CAST(mean_instance_cpu_usage AS DOUBLE) AS mean_instance_cpu_usage,
                CAST(mean_instance_memory_usage AS DOUBLE) AS mean_instance_memory_usage,
                CAST(mean_host_cpu_usage AS DOUBLE) AS mean_host_cpu_usage,
                CAST(mean_host_memory_usage AS DOUBLE) AS mean_host_memory_usage,
                {', '.join(coloc_select)},
                CAST(mean_rt_ms AS DOUBLE) AS mean_rt_ms,
                CAST(total_provider_rpc_mcr AS DOUBLE) AS total_provider_rpc_mcr,
                CAST(y_mean_rpc_rt_ms AS DOUBLE) AS y_mean_rpc_rt_ms,
                SIN(2.0 * PI() * (CAST((forecast_origin_minute / {step_ms}) % 60 AS DOUBLE) / 60.0)) AS minute_of_hour_sin,
                COS(2.0 * PI() * (CAST((forecast_origin_minute / {step_ms}) % 60 AS DOUBLE) / 60.0)) AS minute_of_hour_cos,
                CAST(forecast_origin_minute - {min_min} AS DOUBLE) / {span_ms} AS window_progress,
                {', '.join(roll_exprs)}
            FROM v_sm_src
            """
        )

        # Exact millisecond point lags (self-joins enforce missing minute -> NULL)
        lag_joins: list[str] = []
        lag_cols: list[str] = []
        for idx, k in enumerate(lags_min):
            alias = f"l{idx}"
            offset = k * step_ms
            lag_joins.append(
                f"LEFT JOIN t_sm_base {alias} ON cur.service_id = {alias}.service_id AND {alias}.minute_ts = cur.minute_ts - {offset}"
            )
            lag_cols.extend(
                [
                    f"{alias}.mean_rt_ms AS rt_lag_{k}m",
                    f"{alias}.total_provider_rpc_mcr AS mcr_lag_{k}m",
                    f"{alias}.mean_instance_cpu_usage AS cpu_lag_{k}m",
                ]
            )
            if k == 1:
                lag_cols.extend(
                    [
                        f"(cur.mean_rt_ms - {alias}.mean_rt_ms) AS rt_diff_1m",
                        f"(cur.total_provider_rpc_mcr - {alias}.total_provider_rpc_mcr) AS mcr_diff_1m",
                        f"(cur.mean_instance_cpu_usage - {alias}.mean_instance_cpu_usage) AS cpu_diff_1m",
                    ]
                )

        # ------------------------------------------------------------------
        # Stage 2 (Set A_id): Train-only service encoding & priors
        # ------------------------------------------------------------------
        con.execute(
            """
            CREATE TEMP TABLE t_global_train_prior AS
            SELECT
                COALESCE(AVG(y_mean_rpc_rt_ms), AVG(mean_rt_ms), 0.0) AS g_mean_rt,
                COALESCE(STDDEV_POP(y_mean_rpc_rt_ms), 1.0) AS g_std_rt,
                COALESCE(AVG(total_provider_rpc_mcr), 0.0) AS g_mean_mcr,
                COALESCE(QUANTILE_CONT(y_mean_rpc_rt_ms, 0.50), AVG(mean_rt_ms), 0.0) AS g_p50_rt
            FROM t_sm_base
            WHERE split = 'train' AND NOT is_train_warmup
            """
        )
        con.execute(
            """
            CREATE TEMP TABLE t_train_svc_priors AS
            SELECT
                service_id,
                CAST((ROW_NUMBER() OVER (ORDER BY service_id)) - 1 AS BIGINT) AS service_id_code,
                COALESCE(AVG(CASE WHEN has_valid_target THEN y_mean_rpc_rt_ms END), g.g_mean_rt) AS train_service_mean_rt,
                COALESCE(STDDEV_POP(CASE WHEN has_valid_target THEN y_mean_rpc_rt_ms END), g.g_std_rt) AS train_service_std_rt,
                COALESCE(AVG(total_provider_rpc_mcr), g.g_mean_mcr) AS train_service_mean_mcr,
                COALESCE(QUANTILE_CONT(CASE WHEN has_valid_target THEN y_mean_rpc_rt_ms END, 0.50), g.g_p50_rt) AS train_service_p50_rt
            FROM t_sm_base
            CROSS JOIN t_global_train_prior g
            WHERE split = 'train' AND NOT is_train_warmup
            GROUP BY service_id, g.g_mean_rt, g.g_std_rt, g.g_mean_mcr, g.g_p50_rt
            """
        )

        # ------------------------------------------------------------------
        # Stage 3 & 4 (Set B & B_dynamic): Causal pre-t NetworKit snapshots + 1-hop propagation
        # ------------------------------------------------------------------
        effective_graph_mode = str(graph_mode)
        cutoffs: list[int] = []
        if boundaries_raw is not None:
            b_obj = TemporalSplitBoundaries(
                min_target_minute=int(boundaries_raw["min_target_minute"]),
                max_target_minute=int(boundaries_raw["max_target_minute"]),
                train_end_minute=int(boundaries_raw["train_end_minute"]),
                val_end_minute=int(boundaries_raw["val_end_minute"]),
                graph_warmup_end_minute=int(boundaries_raw["graph_warmup_end_minute"]),
                total_unique_minutes=int(boundaries_raw.get("total_unique_minutes", 0)),
                train_minute_count=int(boundaries_raw.get("train_minute_count", 0)),
                val_minute_count=int(boundaries_raw.get("val_minute_count", 0)),
                test_minute_count=int(boundaries_raw.get("test_minute_count", 0)),
                warmup_minute_count=int(boundaries_raw.get("warmup_minute_count", 0)),
            )
            if (
                effective_graph_mode == "expanding"
                and bool(exp_cfg.get("enabled", True))
                and call_files
            ):
                cutoffs = compute_expanding_graph_cutoffs(
                    b_obj,
                    initial_warmup_minutes=int(exp_cfg.get("initial_warmup_minutes", 60)),
                    step_minutes=int(exp_cfg.get("step_minutes", 60)),
                    minute_ms=step_ms,
                )
            if b_obj.graph_warmup_end_minute not in cutoffs:
                cutoffs.append(b_obj.graph_warmup_end_minute)
            cutoffs = sorted(set(cutoffs))
        else:
            cutoffs = [max_min + step_ms]

        if effective_graph_mode != "expanding":
            # Static causal warmup mode: use warmup boundary if available
            wu = int(boundaries_raw["graph_warmup_end_minute"]) if boundaries_raw else (max_min + step_ms)
            cutoffs = [wu]

        pr_cfg = b_cfg.get("metrics", {}).get("pagerank", {})
        eb_cfg = b_cfg.get("metrics", {}).get("estimate_betweenness", {})
        exclude_self_loops = bool(b_cfg.get("remove_self_loops", True))

        # Load calls or static edges for causal edge building
        has_call_ts = False
        if call_files:
            con.execute(
                f"CREATE TEMP VIEW v_calls_feat AS SELECT * FROM read_parquet({_sql_file_list(call_files)}, union_by_name=true)"
            )
            c_cols = {r[0] for r in con.execute("DESCRIBE v_calls_feat").fetchall()}
            ts_col = "timestamp_ms" if "timestamp_ms" in c_cols else ("timestamp" if "timestamp" in c_cols else None)
            has_call_ts = ts_col is not None
        elif edge_files:
            con.execute(
                f"CREATE TEMP VIEW v_edges_feat AS SELECT * FROM read_parquet({_sql_file_list(edge_files)}, union_by_name=true)"
            )

        con.execute(
            """
            CREATE TEMP TABLE t_snap_centrality (
                snapshot_id BIGINT,
                cutoff_ms BIGINT,
                service_id VARCHAR,
                in_degree DOUBLE,
                out_degree DOUBLE,
                total_degree DOUBLE,
                undirected_degree DOUBLE,
                pagerank DOUBLE,
                approx_betweenness DOUBLE,
                kcore DOUBLE
            )
            """
        )
        con.execute(
            """
            CREATE TEMP TABLE t_snap_edges (
                snapshot_id BIGINT,
                caller_service VARCHAR,
                callee_service VARCHAR,
                observed_call_count DOUBLE
            )
            """
        )
        con.execute("CREATE TEMP TABLE t_snapshots (snapshot_id BIGINT, cutoff_ms BIGINT)")

        snapshot_summaries: list[dict[str, Any]] = []
        for snap_idx, cutoff_ms in enumerate(cutoffs):
            con.execute("INSERT INTO t_snapshots VALUES (?, ?)", [snap_idx, int(cutoff_ms)])
            edge_rows: list[dict[str, Any]] = []
            if call_files and has_call_ts:
                raw_e = con.execute(
                    f"""
                    SELECT
                        TRIM(CAST(um AS VARCHAR)) AS u,
                        TRIM(CAST(dm AS VARCHAR)) AS v,
                        COALESCE(CAST(rpctype AS VARCHAR), 'unknown') AS rpctype,
                        COUNT(*) AS cnt
                    FROM v_calls_feat
                    WHERE TRY_CAST({ts_col} AS BIGINT) IS NOT NULL
                      AND TRY_CAST({ts_col} AS BIGINT) < {int(cutoff_ms)}
                      AND um IS NOT NULL AND dm IS NOT NULL
                      AND TRIM(CAST(um AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL', 'null', 'None')
                      AND TRIM(CAST(dm AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL', 'null', 'None')
                    GROUP BY 1, 2, 3
                    """
                ).fetchall()
                edge_rows = [
                    {
                        "caller_service": r[0],
                        "callee_service": r[1],
                        "rpctype": r[2],
                        "observed_call_count": int(r[3]),
                    }
                    for r in raw_e
                ]
            elif edge_files and snap_idx == 0:
                raw_e = con.execute(
                    "SELECT caller_service, callee_service, rpctype, SUM(observed_call_count) FROM v_edges_feat GROUP BY 1, 2, 3"
                ).fetchall()
                edge_rows = [
                    {
                        "caller_service": r[0],
                        "callee_service": r[1],
                        "rpctype": r[2],
                        "observed_call_count": int(r[3]),
                    }
                    for r in raw_e
                ]

            cent_cfg = CentralityConfig(
                snapshot_name=f"snap_{snap_idx}_{cutoff_ms}",
                exclude_self_loops=exclude_self_loops,
                pagerank_damping=float(pr_cfg.get("damping", 0.85)),
                pagerank_tol=float(pr_cfg.get("tolerance", 1e-6)),
                pagerank_weighted=bool(pr_cfg.get("weighted", True)),
                distribute_sinks=bool(pr_cfg.get("distribute_sinks", True)),
                betweenness_n_samples=int(eb_cfg.get("n_samples", 256)),
                betweenness_normalized=bool(eb_cfg.get("normalized", True)),
                seed=int(eb_cfg.get("seed", 1217)),
            )
            cent_rows, _ = compute_service_centrality(edge_rows, cent_cfg)
            if cent_rows:
                con.executemany(
                    "INSERT INTO t_snap_centrality VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        (
                            snap_idx,
                            int(cutoff_ms),
                            str(r["service_id"]),
                            float(r["in_degree"]),
                            float(r["out_degree"]),
                            float(r["total_degree"]),
                            float(r["undirected_degree"]),
                            float(r["pagerank"]),
                            float(r["approx_betweenness"]),
                            float(r["kcore"]),
                        )
                        for r in cent_rows
                    ],
                )
            # Collapse multi-rpctype edges cleanly for 1-hop dynamic propagation
            collapsed: dict[tuple[str, str], float] = {}
            for e in edge_rows:
                u, v = str(e["caller_service"]), str(e["callee_service"])
                if exclude_self_loops and u == v:
                    continue
                collapsed[(u, v)] = collapsed.get((u, v), 0.0) + float(e["observed_call_count"])
            if collapsed:
                con.executemany(
                    "INSERT INTO t_snap_edges VALUES (?, ?, ?, ?)",
                    [(snap_idx, u, v, w) for (u, v), w in sorted(collapsed.items())],
                )
            snapshot_summaries.append(
                {
                    "snapshot_id": snap_idx,
                    "cutoff_ms": int(cutoff_ms),
                    "node_count": len(cent_rows),
                    "directed_edge_count": len(collapsed),
                }
            )

        # Assign every minute row its strictly causal pre-t snapshot_id: max cutoff_ms <= forecast_origin_minute
        con.execute(
            """
            CREATE TEMP TABLE t_minute_snapshot AS
            SELECT
                m.forecast_origin_minute,
                MAX(CASE WHEN s.cutoff_ms <= m.forecast_origin_minute THEN s.snapshot_id END) AS snapshot_id
            FROM (SELECT DISTINCT forecast_origin_minute FROM t_sm_base) m
            CROSS JOIN t_snapshots s
            GROUP BY m.forecast_origin_minute
            """
        )

        # Assemble Set A + lags table first so 1-hop neighbors can read causal origin t + t-1m
        con.execute(
            f"""
            CREATE TEMP TABLE t_feat_a_and_id AS
            SELECT
                cur.*,
                {', '.join(lag_cols)},
                COALESCE(tp.service_id_code, CAST(-1 AS BIGINT)) AS service_id_code,
                COALESCE(tp.train_service_mean_rt, g.g_mean_rt) AS train_service_mean_rt,
                COALESCE(tp.train_service_std_rt, g.g_std_rt) AS train_service_std_rt,
                COALESCE(tp.train_service_mean_mcr, g.g_mean_mcr) AS train_service_mean_mcr,
                COALESCE(tp.train_service_p50_rt, g.g_p50_rt) AS train_service_p50_rt,
                ms.snapshot_id
            FROM t_sm_base cur
            {' '.join(lag_joins)}
            CROSS JOIN t_global_train_prior g
            LEFT JOIN t_train_svc_priors tp
              ON cur.service_id = tp.service_id
            LEFT JOIN t_minute_snapshot ms
              ON cur.forecast_origin_minute = ms.forecast_origin_minute
            """
        )

        # Compute 1-hop upstream callers -> callee and downstream caller -> callees
        con.execute(
            """
            CREATE TEMP TABLE t_b_dynamic AS
            WITH up_agg AS (
                SELECT
                    f.service_id AS svc,
                    f.minute_ts,
                    SUM(CASE WHEN caller.total_provider_rpc_mcr IS NOT NULL THEN e.observed_call_count * caller.total_provider_rpc_mcr ELSE 0.0 END)
                      / NULLIF(SUM(CASE WHEN caller.total_provider_rpc_mcr IS NOT NULL THEN e.observed_call_count ELSE 0.0 END), 0.0) AS upstream_weighted_mcr_t,
                    SUM(CASE WHEN caller.mcr_diff_1m IS NOT NULL THEN e.observed_call_count * caller.mcr_diff_1m ELSE 0.0 END)
                      / NULLIF(SUM(CASE WHEN caller.mcr_diff_1m IS NOT NULL THEN e.observed_call_count ELSE 0.0 END), 0.0) AS upstream_mcr_delta_1m,
                    CAST(COUNT(DISTINCT CASE WHEN caller.total_provider_rpc_mcr IS NOT NULL THEN caller.service_id END) AS DOUBLE) AS upstream_active_callers
                FROM (SELECT DISTINCT service_id, minute_ts, snapshot_id FROM t_feat_a_and_id WHERE snapshot_id IS NOT NULL) f
                JOIN t_snap_edges e
                  ON e.snapshot_id = f.snapshot_id AND e.callee_service = f.service_id
                LEFT JOIN t_feat_a_and_id caller
                  ON caller.service_id = e.caller_service AND caller.minute_ts = f.minute_ts
                GROUP BY 1, 2
            ),
            down_agg AS (
                SELECT
                    f.service_id AS svc,
                    f.minute_ts,
                    SUM(CASE WHEN callee.mean_rt_ms IS NOT NULL THEN e.observed_call_count * callee.mean_rt_ms ELSE 0.0 END)
                      / NULLIF(SUM(CASE WHEN callee.mean_rt_ms IS NOT NULL THEN e.observed_call_count ELSE 0.0 END), 0.0) AS downstream_weighted_rt_t,
                    SUM(CASE WHEN callee.rt_diff_1m IS NOT NULL THEN e.observed_call_count * callee.rt_diff_1m ELSE 0.0 END)
                      / NULLIF(SUM(CASE WHEN callee.rt_diff_1m IS NOT NULL THEN e.observed_call_count ELSE 0.0 END), 0.0) AS downstream_rt_delta_1m,
                    MAX(
                        CASE
                            WHEN callee.mean_rt_ms IS NOT NULL
                            THEN (callee.mean_rt_ms - callee.train_service_mean_rt) / GREATEST(callee.train_service_std_rt, 1.0)
                        END
                    ) AS downstream_max_rt_zscore,
                    CAST(COUNT(DISTINCT CASE WHEN callee.mean_rt_ms IS NOT NULL THEN callee.service_id END) AS DOUBLE) AS downstream_active_callees
                FROM (SELECT DISTINCT service_id, minute_ts, snapshot_id FROM t_feat_a_and_id WHERE snapshot_id IS NOT NULL) f
                JOIN t_snap_edges e
                  ON e.snapshot_id = f.snapshot_id AND e.caller_service = f.service_id
                LEFT JOIN t_feat_a_and_id callee
                  ON callee.service_id = e.callee_service AND callee.minute_ts = f.minute_ts
                GROUP BY 1, 2
            )
            SELECT
                f.service_id,
                f.minute_ts,
                COALESCE(up.upstream_weighted_mcr_t, 0.0) AS upstream_weighted_mcr_t,
                COALESCE(up.upstream_mcr_delta_1m, 0.0) AS upstream_mcr_delta_1m,
                COALESCE(up.upstream_active_callers, 0.0) AS upstream_active_callers,
                COALESCE(dn.downstream_weighted_rt_t, 0.0) AS downstream_weighted_rt_t,
                COALESCE(dn.downstream_rt_delta_1m, 0.0) AS downstream_rt_delta_1m,
                COALESCE(dn.downstream_max_rt_zscore, 0.0) AS downstream_max_rt_zscore,
                COALESCE(dn.downstream_active_callees, 0.0) AS downstream_active_callees
            FROM t_feat_a_and_id f
            LEFT JOIN up_agg up ON f.service_id = up.svc AND f.minute_ts = up.minute_ts
            LEFT JOIN down_agg dn ON f.service_id = dn.svc AND f.minute_ts = dn.minute_ts
            """
        )

        features_parquet_path = (out_root / "features_table.parquet").resolve()
        comp_map = {"zstd": "ZSTD", "snappy": "SNAPPY", "gzip": "GZIP", "none": "UNCOMPRESSED"}
        comp = comp_map.get(compression.lower(), "ZSTD")

        final_sql = """
            SELECT
                f.* EXCLUDE (snapshot_id),
                COALESCE(sc.in_degree, 0.0) AS in_degree,
                COALESCE(sc.out_degree, 0.0) AS out_degree,
                COALESCE(sc.total_degree, 0.0) AS total_degree,
                COALESCE(sc.undirected_degree, 0.0) AS undirected_degree,
                COALESCE(sc.pagerank, 0.0) AS pagerank,
                COALESCE(sc.approx_betweenness, 0.0) AS approx_betweenness,
                COALESCE(sc.kcore, 0.0) AS kcore,
                CAST(sc.service_id IS NULL AS DOUBLE) AS is_unseen_in_graph,
                bd.upstream_weighted_mcr_t,
                bd.upstream_mcr_delta_1m,
                bd.upstream_active_callers,
                bd.downstream_weighted_rt_t,
                bd.downstream_rt_delta_1m,
                bd.downstream_max_rt_zscore,
                bd.downstream_active_callees
            FROM t_feat_a_and_id f
            LEFT JOIN t_snap_centrality sc
              ON f.snapshot_id = sc.snapshot_id AND f.service_id = sc.service_id
            LEFT JOIN t_b_dynamic bd
              ON f.service_id = bd.service_id AND f.minute_ts = bd.minute_ts
            ORDER BY f.service_id, f.minute_ts
        """
        con.execute(
            f"COPY ({final_sql}) TO {_sql_str(features_parquet_path.as_posix())} (FORMAT PARQUET, COMPRESSION '{comp}')"
        )

        # Build deterministic column lists per feature set
        cols_a: list[str] = [
            "mean_rt_ms",
            "total_provider_rpc_mcr",
            "container_count",
            "mean_instance_cpu_usage",
            "mean_instance_memory_usage",
            "minute_of_hour_sin",
            "minute_of_hour_cos",
            "window_progress",
        ]
        for k in lags_min:
            cols_a.extend([f"rt_lag_{k}m", f"mcr_lag_{k}m", f"cpu_lag_{k}m"])
            if k == 1:
                cols_a.extend(["rt_diff_1m", "mcr_diff_1m", "cpu_diff_1m"])
        for w in roll_wins:
            cols_a.extend(
                [
                    f"rt_roll_mean_{w}m",
                    f"rt_roll_std_{w}m",
                    f"rt_roll_max_{w}m",
                    f"mcr_roll_mean_{w}m",
                    f"cpu_roll_mean_{w}m",
                    f"mem_roll_mean_{w}m",
                ]
            )

        cols_a_id = cols_a + [
            "service_id_code",
            "train_service_mean_rt",
            "train_service_std_rt",
            "train_service_mean_mcr",
            "train_service_p50_rt",
        ]
        cols_b = cols_a_id + [
            "in_degree",
            "out_degree",
            "total_degree",
            "undirected_degree",
            "pagerank",
            "approx_betweenness",
            "kcore",
            "is_unseen_in_graph",
        ]
        cols_b_dyn = cols_b + [
            "upstream_weighted_mcr_t",
            "upstream_mcr_delta_1m",
            "upstream_active_callers",
            "downstream_weighted_rt_t",
            "downstream_rt_delta_1m",
            "downstream_max_rt_zscore",
            "downstream_active_callees",
        ]
        cols_c = cols_b_dyn + [
            "host_count",
            "mean_host_cpu_usage",
            "mean_host_memory_usage",
            "coloc_other_cpu_sum",
            "coloc_other_mem_sum",
            "coloc_other_container_count",
            "coloc_other_service_count",
            "host_cpu_roll_mean_5m",
            "coloc_other_cpu_roll_mean_5m",
        ]

        _validate_no_forbidden_feature_names(cols_c)

        counts = con.execute(
            f"""
            SELECT
                COUNT(*) AS total_rows,
                SUM(CASE WHEN has_valid_target AND split IN ('train','validation','test') AND NOT is_train_warmup AND has_features_a AND has_features_b AND has_features_c THEN 1 ELSE 0 END) AS cohort_rows,
                SUM(CASE WHEN has_valid_target AND split = 'train' AND NOT is_train_warmup AND has_features_a AND has_features_b AND has_features_c THEN 1 ELSE 0 END) AS cohort_train,
                SUM(CASE WHEN has_valid_target AND split = 'validation' AND NOT is_train_warmup AND has_features_a AND has_features_b AND has_features_c THEN 1 ELSE 0 END) AS cohort_val,
                SUM(CASE WHEN has_valid_target AND split = 'test' AND NOT is_train_warmup AND has_features_a AND has_features_b AND has_features_c THEN 1 ELSE 0 END) AS cohort_test
            FROM read_parquet({_sql_str(features_parquet_path.as_posix())})
            """
        ).fetchone()

        manifest = {
            "stage": "features",
            "status": "completed",
            "graph_mode": effective_graph_mode,
            "features_path": str(features_parquet_path),
            "target_column": "y_mean_rpc_rt_ms",
            "categorical_columns": ["service_id_code"],
            "feature_sets": {
                "A": cols_a,
                "A_id": cols_a_id,
                "B": cols_b,
                "B_dynamic": cols_b_dyn,
                "C": cols_c,
            },
            "feature_counts": {
                "A": len(cols_a),
                "A_id": len(cols_a_id),
                "B": len(cols_b),
                "B_dynamic": len(cols_b_dyn),
                "C": len(cols_c),
            },
            "row_counts": {
                "total_rows": int(counts[0] or 0),
                "common_cohort_rows": int(counts[1] or 0),
                "cohort_train": int(counts[2] or 0),
                "cohort_validation": int(counts[3] or 0),
                "cohort_test": int(counts[4] or 0),
            },
            "graph_snapshots": snapshot_summaries,
            "issue119_check_passed": True,
        }
        (out_root / "feature_manifest.json").write_text(
            json.dumps(manifest, indent=2), encoding="utf-8"
        )
        return manifest
    finally:
        con.close()
        shutil.rmtree(tmp_dir, ignore_errors=True)
