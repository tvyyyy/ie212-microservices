"""Out-of-core DuckDB SQL pipeline for Gold aggregation (T18, T19, T20, T24).

Replaces row-by-row `.to_pylist()` Python loops in `scripts/run_gold.py` so the full
12h Alibaba dataset (~80M calls, ~417M RT/QPS rows, ~146M MSResource rows) runs within
strict memory bounds using DuckDB `COPY (...) TO '...parquet'` and streaming queries.
"""

from __future__ import annotations

from dataclasses import asdict
import json
import math
from pathlib import Path
import shutil
from typing import Any, Iterable, Mapping, Sequence

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from ie212.gold.splits import compute_expanding_graph_cutoffs, compute_temporal_split_boundaries
from ie212.graphs.centrality import CentralityConfig, compute_service_centrality
from ie212.silver.traces import ANNOTATED_CALL_SCHEMA

_SENTINELS_SQL = "('', '(?)', 'NAN', 'NULL', 'null', 'None')"
_COMPRESSION_MAP = {
    "zstd": "ZSTD",
    "snappy": "SNAPPY",
    "gzip": "GZIP",
    "uncompressed": "UNCOMPRESSED",
    "none": "UNCOMPRESSED",
}

_ANNOTATED_CALL_DEFAULTS: dict[str, str] = {
    "traceid": "CAST(NULL AS VARCHAR)",
    "rpcid": "CAST(NULL AS VARCHAR)",
    "timestamp_ms": "CAST(NULL AS BIGINT)",
    "rpctype": "CAST(NULL AS VARCHAR)",
    "is_known_rpctype": "FALSE",
    "interface": "CAST(NULL AS VARCHAR)",
    "um": "CAST(NULL AS VARCHAR)",
    "dm": "CAST(NULL AS VARCHAR)",
    "um_is_sentinel": "FALSE",
    "dm_is_sentinel": "FALSE",
    "has_sentinel_endpoint": "FALSE",
    "is_self_loop": "FALSE",
    "observation_side": "'unknown'",
    "raw_rt_ms": "CAST(NULL AS DOUBLE)",
    "caller_rt_ms": "CAST(NULL AS DOUBLE)",
    "callee_rt_ms": "CAST(NULL AS DOUBLE)",
    "other_rt_ms": "CAST(NULL AS DOUBLE)",
    "is_zero_rt": "FALSE",
    "is_invalid_duration": "FALSE",
    "exclude_from_duration_summary": "FALSE",
    "exact_duplicate_count": "CAST(1 AS BIGINT)",
    "observation_count": "CAST(1 AS BIGINT)",
    "repaired_from_pair": "FALSE",
    "repaired_fields": "CAST([] AS VARCHAR[])",
    "source_refs": "CAST([] AS STRUCT(source_file VARCHAR, source_row_offset BIGINT)[])",
    "parent_rpcid": "CAST(NULL AS VARCHAR)",
    "call_depth": "CAST(0 AS BIGINT)",
    "is_valid_rpcid": "FALSE",
    "is_missing_parent": "FALSE",
    "is_parent_endpoint_mismatch": "FALSE",
    "is_duplicate_rpcid": "FALSE",
}


def _resolve_parquet_files(candidates: Sequence[Path]) -> list[str]:
    """Return sorted POSIX Parquet paths for the first non-empty candidate path."""
    for cand in candidates:
        files: list[Path] = []
        if cand.is_file():
            files = [cand]
        elif cand.is_dir():
            files = sorted(cand.rglob("*.parquet"))
        if files:
            return [f.resolve().as_posix() for f in files]
    return []


def _sql_file_list(paths: Sequence[str]) -> str:
    return "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in paths) + "]"


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _copy_select_to_parquet(
    con: duckdb.DuckDBPyConnection,
    select_sql: str,
    output_path: Path,
    compression: str,
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    comp = _COMPRESSION_MAP.get(compression.lower(), "ZSTD")
    target = output_path.resolve().as_posix().replace("'", "''")
    con.execute(f"COPY ({select_sql}) TO '{target}' (FORMAT PARQUET, COMPRESSION '{comp}')")


def _select_annotated_call_columns(existing_cols: set[str], um_expr: str = "um", dm_expr: str = "dm") -> str:
    exprs: list[str] = []
    for name in ANNOTATED_CALL_SCHEMA.names:
        if name == "timestamp_ms" and "timestamp_ms" not in existing_cols and "timestamp" in existing_cols:
            exprs.append("TRY_CAST(timestamp AS BIGINT) AS timestamp_ms")
        elif name in existing_cols:
            if name == "um":
                exprs.append(f"{um_expr} AS um")
            elif name == "dm":
                exprs.append(f"{dm_expr} AS dm")
            else:
                exprs.append(name)
        else:
            default_expr = _ANNOTATED_CALL_DEFAULTS.get(name, "NULL")
            exprs.append(f"{default_expr} AS {name}")
    return ", ".join(exprs)


def run_gold_sql_pipeline(
    *,
    silver_dir: Path,
    bronze_dir: Path | None,
    output_dir: Path,
    features_cfg: Mapping[str, Any],
    compression: str = "zstd",
    memory_limit: str = "2GB",
    threads: int = 2,
    min_container_coverage: float = 0.0,
    allow_repo_t10_fallback: bool = False,
) -> dict[str, Any]:
    """Execute Gold edge, label, service-minute, and split generation out of core via DuckDB SQL."""
    output_dir.mkdir(parents=True, exist_ok=True)
    extras: dict[str, Any] = {}

    search_roots = [silver_dir]
    if bronze_dir is not None:
        search_roots.append(bronze_dir)
    if (silver_dir.parent / "bronze").is_dir():
        search_roots.append(silver_dir.parent / "bronze")
    if allow_repo_t10_fallback:
        t10_silver = Path("artifacts/t10/silver")
        if t10_silver.is_dir() and t10_silver.resolve() != silver_dir.resolve():
            search_roots.append(t10_silver)

    call_files = _resolve_parquet_files(
        [
            silver_dir / "calls_canonical",
            silver_dir / "calls_canonical.parquet",
            silver_dir / "calls_annotated",
            silver_dir / "canonical_calls.parquet",
            silver_dir / "annotated_calls.parquet",
        ]
    )
    node_files = _resolve_parquet_files(
        [
            p
            for root in search_roots
            for p in (
                root / "node_minute",
                root / "node",
                root / "dataset=oss_node",
                root / "node.parquet",
            )
        ]
    )
    res_files = _resolve_parquet_files(
        [
            p
            for root in search_roots
            for p in (
                root / "ms_resource_minute",
                root / "resource_minute",
                root / "ms_resource",
                root / "dataset=oss_msresource",
                root / "ms_resource.parquet",
            )
        ]
    )
    qps_files = _resolve_parquet_files(
        [
            p
            for root in search_roots
            for p in (
                root / "ms_rt_qps",
                root / "dataset=oss_msrtqps",
                root / "metrics_minute",
                root / "ms_rt_qps.parquet",
            )
        ]
    )

    con = duckdb.connect(":memory:")
    try:
        safe_limit = str(memory_limit).replace("'", "")
        con.execute(f"SET memory_limit = '{safe_limit}'")
        con.execute(f"SET threads = {max(1, int(threads))}")
        tmp_dir = (output_dir / ".duckdb_tmp").resolve()
        tmp_dir.mkdir(parents=True, exist_ok=True)
        con.execute(f"SET temp_directory = {_sql_str(tmp_dir.as_posix())}")

        # ------------------------------------------------------------------
        # T18: service_edges.parquet & canonical_calls.parquet
        # ------------------------------------------------------------------
        if call_files:
            con.execute(
                f"CREATE TEMP VIEW v_calls_raw AS SELECT * FROM read_parquet({_sql_file_list(call_files)}, union_by_name=true)"
            )
            call_cols = {r[0] for r in con.execute("DESCRIBE v_calls_raw").fetchall()}
            ts_col = "timestamp_ms" if "timestamp_ms" in call_cols else "timestamp"
            select_calls_sql = (
                f"SELECT {_select_annotated_call_columns(call_cols)} FROM v_calls_raw"
            )
            edges_sql = """
                SELECT
                    CAST(um AS VARCHAR) AS caller_service,
                    CAST(dm AS VARCHAR) AS callee_service,
                    CAST(rpctype AS VARCHAR) AS rpctype,
                    CAST(COUNT(*) AS BIGINT) AS observed_call_count,
                    CAST(um = dm AS BOOLEAN) AS is_self_loop,
                    CAST(LOWER(rpctype) IN ('db', 'mc') AS BOOLEAN) AS is_stateful_callee
                FROM v_calls_raw
                WHERE um IS NOT NULL
                  AND dm IS NOT NULL
                  AND TRIM(CAST(um AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL', 'null', 'None')
                  AND TRIM(CAST(dm AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL', 'null', 'None')
                  AND rpctype IS NOT NULL
                  AND TRIM(CAST(rpctype AS VARCHAR)) <> ''
                GROUP BY um, dm, rpctype
                ORDER BY caller_service, callee_service, rpctype
            """
            _copy_select_to_parquet(con, edges_sql, output_dir / "service_edges.parquet", compression)
            _copy_select_to_parquet(con, select_calls_sql, output_dir / "canonical_calls.parquet", compression)

            edge_count = int(con.execute(f"SELECT COUNT(*) FROM ({edges_sql})").fetchone()[0])
            canonical_call_count = int(con.execute("SELECT COUNT(*) FROM v_calls_raw").fetchone()[0])
        else:
            empty_edges = pa.table(
                {
                    "caller_service": pa.array([], type=pa.string()),
                    "callee_service": pa.array([], type=pa.string()),
                    "rpctype": pa.array([], type=pa.string()),
                    "observed_call_count": pa.array([], type=pa.int64()),
                    "is_self_loop": pa.array([], type=pa.bool_()),
                    "is_stateful_callee": pa.array([], type=pa.bool_()),
                }
            )
            pq.write_table(empty_edges, output_dir / "service_edges.parquet", compression=compression)
            pq.write_table(
                pa.Table.from_pylist([], schema=ANNOTATED_CALL_SCHEMA),
                output_dir / "canonical_calls.parquet",
                compression=compression,
            )
            edge_count = 0
            canonical_call_count = 0

        extras["service_edge_count"] = edge_count
        extras["canonical_call_count"] = canonical_call_count
        extras["service_edges_path"] = str(output_dir / "service_edges.parquet")

        if not (node_files and res_files and qps_files):
            return extras

        target_cfg = features_cfg.get("target", {})
        expected_window_ms = int(target_cfg.get("expected_window_ms", 60_000))
        horizon_minutes = int(target_cfg.get("horizon_minutes", 1))
        step_ms = horizon_minutes * expected_window_ms
        half_step_ms = expected_window_ms // 2
        effective_min_cov = float(min_container_coverage)

        split_cfg = features_cfg.get("temporal_split", {})
        ratios = split_cfg.get("ratios", {"train": 0.70, "validation": 0.15, "test": 0.15})
        warmup_minutes = int(split_cfg.get("warmup_window_minutes", 180))
        warmup_fallback = float(split_cfg.get("warmup_fraction_fallback", 0.35))
        c_cfg = features_cfg.get("feature_sets", {}).get("C", {})
        weighting = str(c_cfg.get("host_to_service_weighting", "container_count_weighted"))
        b_cfg = features_cfg.get("feature_sets", {}).get("B", {})
        b_metrics = b_cfg.get("metrics", {})

        # ------------------------------------------------------------------
        # Telemetry ingestion & 30s -> 60s alignment in SQL
        # ------------------------------------------------------------------
        con.execute(
            f"CREATE TEMP VIEW v_node_raw AS SELECT * FROM read_parquet({_sql_file_list(node_files)}, union_by_name=true)"
        )
        con.execute(
            f"CREATE TEMP VIEW v_res_raw AS SELECT * FROM read_parquet({_sql_file_list(res_files)}, union_by_name=true)"
        )
        con.execute(
            f"CREATE TEMP VIEW v_qps_raw AS SELECT * FROM read_parquet({_sql_file_list(qps_files)}, union_by_name=true)"
        )

        node_cols = {r[0] for r in con.execute("DESCRIBE v_node_raw").fetchall()}
        res_cols = {r[0] for r in con.execute("DESCRIBE v_res_raw").fetchall()}
        qps_cols = {r[0] for r in con.execute("DESCRIBE v_qps_raw").fetchall()}

        node_align_stats: dict[str, Any] = {}
        if "minute_ts" in node_cols:
            con.execute(
                f"""
                CREATE TEMP TABLE t_node_min AS
                SELECT
                    TRIM(CAST(nodeid AS VARCHAR)) AS nodeid,
                    CAST(minute_ts AS BIGINT) AS minute_ts,
                    AVG(CASE WHEN node_cpu_usage IS NOT NULL AND isfinite(TRY_CAST(node_cpu_usage AS DOUBLE)) AND TRY_CAST(node_cpu_usage AS DOUBLE) >= 0 THEN TRY_CAST(node_cpu_usage AS DOUBLE) END) AS node_cpu_usage,
                    AVG(CASE WHEN node_memory_usage IS NOT NULL AND isfinite(TRY_CAST(node_memory_usage AS DOUBLE)) AND TRY_CAST(node_memory_usage AS DOUBLE) >= 0 THEN TRY_CAST(node_memory_usage AS DOUBLE) END) AS node_memory_usage
                FROM v_node_raw
                WHERE nodeid IS NOT NULL
                  AND TRIM(CAST(nodeid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                  AND minute_ts IS NOT NULL
                GROUP BY 1, 2
                """
            )
            in_cnt = int(con.execute("SELECT COUNT(*) FROM v_node_raw").fetchone()[0])
            out_cnt = int(con.execute("SELECT COUNT(*) FROM t_node_min").fetchone()[0])
            node_align_stats = {
                "input_row_count": in_cnt,
                "misaligned_row_count": 0,
                "output_minute_row_count": out_cnt,
                "partial_minute_count": 0,
                "fan_out_factor": (out_cnt / in_cnt) if in_cnt > 0 else 0.0,
                "is_unique_key": True,
            }
        else:
            con.execute(
                f"""
                CREATE TEMP TABLE t_node_30s AS
                SELECT
                    TRIM(CAST(nodeid AS VARCHAR)) AS nodeid,
                    TRY_CAST(timestamp AS BIGINT) AS ts,
                    AVG(CASE WHEN isfinite(TRY_CAST(node_cpu_usage AS DOUBLE)) AND TRY_CAST(node_cpu_usage AS DOUBLE) >= 0 THEN TRY_CAST(node_cpu_usage AS DOUBLE) END) AS node_cpu_usage,
                    AVG(CASE WHEN isfinite(TRY_CAST(node_memory_usage AS DOUBLE)) AND TRY_CAST(node_memory_usage AS DOUBLE) >= 0 THEN TRY_CAST(node_memory_usage AS DOUBLE) END) AS node_memory_usage
                FROM v_node_raw
                WHERE nodeid IS NOT NULL
                  AND TRIM(CAST(nodeid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                  AND TRY_CAST(timestamp AS BIGINT) IS NOT NULL
                  AND TRY_CAST(timestamp AS BIGINT) >= 0
                  AND TRY_CAST(timestamp AS BIGINT) % {half_step_ms} = 0
                GROUP BY 1, 2
                """
            )
            con.execute(
                f"""
                CREATE TEMP TABLE t_node_min AS
                SELECT
                    nodeid,
                    (ts // {expected_window_ms}) * {expected_window_ms} AS minute_ts,
                    COUNT(DISTINCT ts) AS half_window_sample_count,
                    AVG(node_cpu_usage) AS node_cpu_usage,
                    AVG(node_memory_usage) AS node_memory_usage
                FROM t_node_30s
                GROUP BY 1, 2
                """
            )
            in_cnt = int(con.execute("SELECT COUNT(*) FROM v_node_raw").fetchone()[0])
            out_cnt = int(con.execute("SELECT COUNT(*) FROM t_node_min").fetchone()[0])
            partial_cnt = int(con.execute("SELECT COUNT(*) FROM t_node_min WHERE half_window_sample_count <> 2").fetchone()[0])
            misaligned_cnt = int(
                con.execute(
                    f"SELECT COUNT(*) FROM v_node_raw WHERE TRY_CAST(timestamp AS BIGINT) IS NULL OR TRY_CAST(timestamp AS BIGINT) < 0 OR TRY_CAST(timestamp AS BIGINT) % {half_step_ms} <> 0"
                ).fetchone()[0]
            )
            node_align_stats = {
                "input_row_count": in_cnt,
                "misaligned_row_count": misaligned_cnt,
                "output_minute_row_count": out_cnt,
                "partial_minute_count": partial_cnt,
                "fan_out_factor": (out_cnt / in_cnt) if in_cnt > 0 else 0.0,
                "is_unique_key": True,
            }

        res_align_stats: dict[str, Any] = {}
        if "minute_ts" in res_cols:
            has_nodeids_obs = "nodeids_observed" in res_cols
            has_nodeids = "nodeids" in res_cols
            has_nodeid_col = "nodeid" in res_cols
            list_col = "nodeids_observed" if has_nodeids_obs else ("nodeids" if has_nodeids else None)
            single_nid_expr = (
                f"""ANY_VALUE(
                        CASE
                            WHEN nodeid IS NOT NULL AND TRIM(CAST(nodeid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                            THEN TRIM(CAST(nodeid AS VARCHAR))
                            ELSE NULL
                        END
                    )"""
                if has_nodeid_col
                else "CAST(NULL AS VARCHAR)"
            )

            con.execute(
                f"""
                CREATE TEMP TABLE t_res_min AS
                SELECT
                    TRIM(CAST(msname AS VARCHAR)) AS msname,
                    TRIM(CAST(msinstanceid AS VARCHAR)) AS msinstanceid,
                    CAST(minute_ts AS BIGINT) AS minute_ts,
                    {single_nid_expr} AS single_nodeid,
                    {f'ANY_VALUE({list_col}) AS node_list,' if list_col else 'CAST([] AS VARCHAR[]) AS node_list,'}
                    AVG(CASE WHEN instance_cpu_usage IS NOT NULL AND isfinite(TRY_CAST(instance_cpu_usage AS DOUBLE)) AND TRY_CAST(instance_cpu_usage AS DOUBLE) >= 0 THEN TRY_CAST(instance_cpu_usage AS DOUBLE) END) AS instance_cpu_usage,
                    AVG(CASE WHEN instance_memory_usage IS NOT NULL AND isfinite(TRY_CAST(instance_memory_usage AS DOUBLE)) AND TRY_CAST(instance_memory_usage AS DOUBLE) >= 0 THEN TRY_CAST(instance_memory_usage AS DOUBLE) END) AS instance_memory_usage
                FROM v_res_raw
                WHERE msname IS NOT NULL AND msinstanceid IS NOT NULL
                  AND TRIM(CAST(msname AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                  AND TRIM(CAST(msinstanceid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                  AND minute_ts IS NOT NULL
                GROUP BY 1, 2, 3
                """
            )
            con.execute(
                f"""
                CREATE TEMP TABLE t_res_host_exploded AS
                SELECT DISTINCT
                    msname,
                    msinstanceid,
                    minute_ts,
                    TRIM(CAST(nid AS VARCHAR)) AS nodeid,
                    instance_cpu_usage,
                    instance_memory_usage
                FROM (
                    SELECT
                        msname, msinstanceid, minute_ts, instance_cpu_usage, instance_memory_usage,
                        UNNEST(
                            CASE
                                WHEN node_list IS NOT NULL AND len(node_list) > 0 THEN node_list
                                WHEN single_nodeid IS NOT NULL THEN [single_nodeid]
                                ELSE CAST([] AS VARCHAR[])
                            END
                        ) AS nid
                    FROM t_res_min
                ) sub
                WHERE nid IS NOT NULL AND TRIM(CAST(nid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                """
            )
            in_cnt = int(con.execute("SELECT COUNT(*) FROM v_res_raw").fetchone()[0])
            out_cnt = int(con.execute("SELECT COUNT(*) FROM t_res_min").fetchone()[0])
            res_align_stats = {
                "input_row_count": in_cnt,
                "misaligned_row_count": 0,
                "output_minute_row_count": out_cnt,
                "partial_minute_count": 0,
                "fan_out_factor": (out_cnt / in_cnt) if in_cnt > 0 else 0.0,
                "is_unique_key": True,
            }
        else:
            con.execute(
                f"""
                CREATE TEMP TABLE t_res_30s AS
                SELECT
                    TRIM(CAST(msname AS VARCHAR)) AS msname,
                    TRIM(CAST(msinstanceid AS VARCHAR)) AS msinstanceid,
                    TRY_CAST(timestamp AS BIGINT) AS ts,
                    ANY_VALUE(
                        CASE WHEN nodeid IS NOT NULL AND TRIM(CAST(nodeid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                        THEN TRIM(CAST(nodeid AS VARCHAR)) ELSE NULL END
                    ) AS nodeid,
                    AVG(CASE WHEN isfinite(TRY_CAST(instance_cpu_usage AS DOUBLE)) AND TRY_CAST(instance_cpu_usage AS DOUBLE) >= 0 THEN TRY_CAST(instance_cpu_usage AS DOUBLE) END) AS instance_cpu_usage,
                    AVG(CASE WHEN isfinite(TRY_CAST(instance_memory_usage AS DOUBLE)) AND TRY_CAST(instance_memory_usage AS DOUBLE) >= 0 THEN TRY_CAST(instance_memory_usage AS DOUBLE) END) AS instance_memory_usage
                FROM v_res_raw
                WHERE msname IS NOT NULL AND msinstanceid IS NOT NULL
                  AND TRIM(CAST(msname AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                  AND TRIM(CAST(msinstanceid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                  AND TRY_CAST(timestamp AS BIGINT) IS NOT NULL
                  AND TRY_CAST(timestamp AS BIGINT) >= 0
                  AND TRY_CAST(timestamp AS BIGINT) % {half_step_ms} = 0
                GROUP BY 1, 2, 3
                """
            )
            con.execute(
                f"""
                CREATE TEMP TABLE t_res_min AS
                SELECT
                    msname,
                    msinstanceid,
                    (ts // {expected_window_ms}) * {expected_window_ms} AS minute_ts,
                    COUNT(DISTINCT ts) AS half_window_sample_count,
                    AVG(instance_cpu_usage) AS instance_cpu_usage,
                    AVG(instance_memory_usage) AS instance_memory_usage
                FROM t_res_30s
                GROUP BY 1, 2, 3
                """
            )
            con.execute(
                f"""
                CREATE TEMP TABLE t_res_host_exploded AS
                SELECT
                    msname,
                    msinstanceid,
                    (ts // {expected_window_ms}) * {expected_window_ms} AS minute_ts,
                    nodeid,
                    AVG(instance_cpu_usage) AS instance_cpu_usage,
                    AVG(instance_memory_usage) AS instance_memory_usage
                FROM t_res_30s
                WHERE nodeid IS NOT NULL
                GROUP BY 1, 2, 3, 4
                """
            )
            in_cnt = int(con.execute("SELECT COUNT(*) FROM v_res_raw").fetchone()[0])
            out_cnt = int(con.execute("SELECT COUNT(*) FROM t_res_min").fetchone()[0])
            partial_cnt = int(con.execute("SELECT COUNT(*) FROM t_res_min WHERE half_window_sample_count <> 2").fetchone()[0])
            misaligned_cnt = int(
                con.execute(
                    f"SELECT COUNT(*) FROM v_res_raw WHERE TRY_CAST(timestamp AS BIGINT) IS NULL OR TRY_CAST(timestamp AS BIGINT) < 0 OR TRY_CAST(timestamp AS BIGINT) % {half_step_ms} <> 0"
                ).fetchone()[0]
            )
            res_align_stats = {
                "input_row_count": in_cnt,
                "misaligned_row_count": misaligned_cnt,
                "output_minute_row_count": out_cnt,
                "partial_minute_count": partial_cnt,
                "fan_out_factor": (out_cnt / in_cnt) if in_cnt > 0 else 0.0,
                "is_unique_key": True,
            }

        # Normalize per-container-host weights so migrated containers split weight 1.0 across hosts
        con.execute(
            """
            CREATE TEMP TABLE t_res_host_weights AS
            SELECT
                e.msname,
                e.msinstanceid,
                e.minute_ts,
                e.nodeid,
                1.0 / CAST(COUNT(*) OVER (PARTITION BY e.msname, e.msinstanceid, e.minute_ts) AS DOUBLE) AS host_weight,
                COALESCE(e.instance_cpu_usage, r.instance_cpu_usage) AS instance_cpu_usage,
                COALESCE(e.instance_memory_usage, r.instance_memory_usage) AS instance_memory_usage
            FROM t_res_host_exploded e
            JOIN t_res_min r
              ON e.msname = r.msname AND e.msinstanceid = r.msinstanceid AND e.minute_ts = r.minute_ts
            """
        )

        # ------------------------------------------------------------------
        # T19: Traffic-weighted RT labels in SQL (exact match with gold/labels.py)
        # ------------------------------------------------------------------
        suspect_filter = "AND NOT COALESCE(CAST(http_metric_suspect AS BOOLEAN), FALSE)" if "http_metric_suspect" in qps_cols else ""
        con.execute(
            f"""
            CREATE TEMP TABLE t_qps_filtered AS
            SELECT
                TRIM(CAST(msname AS VARCHAR)) AS service_id,
                TRIM(CAST(msinstanceid AS VARCHAR)) AS msinstanceid,
                TRY_CAST(timestamp AS BIGINT) AS ts,
                TRIM(CAST(metric AS VARCHAR)) AS metric,
                TRY_CAST(value AS DOUBLE) AS val
            FROM v_qps_raw
            WHERE msname IS NOT NULL AND msinstanceid IS NOT NULL
              AND TRIM(CAST(msname AS VARCHAR)) NOT IN {_SENTINELS_SQL}
              AND TRIM(CAST(msinstanceid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
              AND TRY_CAST(timestamp AS BIGINT) IS NOT NULL
              AND TRIM(CAST(metric AS VARCHAR)) IN ('providerRPC_RT', 'providerRPC_MCR')
              {suspect_filter}
            """
        )
        con.execute(
            f"""
            CREATE TEMP TABLE t_qps_incompat AS
            SELECT
                service_id,
                (ts // {expected_window_ms}) * {expected_window_ms} AS minute_ts,
                COUNT(*) AS incompat_count
            FROM t_qps_filtered
            WHERE ts % {expected_window_ms} <> 0
            GROUP BY 1, 2
            """
        )
        con.execute(
            f"""
            CREATE TEMP TABLE t_qps_containers AS
            SELECT
                service_id,
                msinstanceid,
                ts AS minute_ts,
                MAX(CASE WHEN metric = 'providerRPC_RT' THEN val END) AS rt,
                MAX(CASE WHEN metric = 'providerRPC_MCR' THEN val END) AS mcr
            FROM t_qps_filtered
            WHERE ts % {expected_window_ms} = 0
            GROUP BY 1, 2, 3
            """
        )
        con.execute(
            """
            CREATE TEMP TABLE t_qps_cur AS
            SELECT
                COALESCE(c.service_id, i.service_id) AS service_id,
                COALESCE(c.minute_ts, i.minute_ts) AS forecast_origin_minute,
                COALESCE(c.valid_cnt, 0) AS valid_container_count,
                COALESCE(c.zero_cnt, 0) AS zero_mcr_container_count,
                COALESCE(c.dropped_cnt, 0) AS dropped_container_count,
                COALESCE(i.incompat_count, 0) AS incompatible_window_count,
                CASE
                    WHEN COALESCE(c.valid_cnt, 0) + COALESCE(c.dropped_cnt, 0) > 0
                    THEN CAST(COALESCE(c.valid_cnt, 0) AS DOUBLE) / CAST(COALESCE(c.valid_cnt, 0) + COALESCE(c.dropped_cnt, 0) AS DOUBLE)
                    ELSE 0.0
                END AS container_coverage_ratio,
                COALESCE(c.w_den, 0.0) AS total_provider_rpc_mcr,
                c.w_num AS _w_num,
                COALESCE(c.obs_cnt, 0) AS _obs_cnt
            FROM (
                SELECT
                    service_id,
                    minute_ts,
                    COUNT(*) AS obs_cnt,
                    SUM(CASE WHEN rt IS NOT NULL AND mcr IS NOT NULL AND isfinite(rt) AND isfinite(mcr) AND rt >= 0 AND mcr > 0 THEN 1 ELSE 0 END) AS valid_cnt,
                    SUM(CASE WHEN rt IS NOT NULL AND mcr IS NOT NULL AND isfinite(rt) AND isfinite(mcr) AND rt >= 0 AND mcr = 0 THEN 1 ELSE 0 END) AS zero_cnt,
                    SUM(CASE WHEN rt IS NULL OR mcr IS NULL OR NOT isfinite(rt) OR NOT isfinite(mcr) OR rt < 0 OR mcr < 0 THEN 1 ELSE 0 END) AS dropped_cnt,
                    SUM(CASE WHEN rt IS NOT NULL AND mcr IS NOT NULL AND isfinite(rt) AND isfinite(mcr) AND rt >= 0 AND mcr > 0 THEN mcr * rt ELSE 0.0 END) AS w_num,
                    SUM(CASE WHEN rt IS NOT NULL AND mcr IS NOT NULL AND isfinite(rt) AND isfinite(mcr) AND rt >= 0 AND mcr > 0 THEN mcr ELSE 0.0 END) AS w_den
                FROM t_qps_containers
                GROUP BY 1, 2
            ) c
            FULL OUTER JOIN t_qps_incompat i
              ON c.service_id = i.service_id AND c.minute_ts = i.minute_ts
            """
        )
        cov_cond = (
            f"container_coverage_ratio < {effective_min_cov}"
            if effective_min_cov > 0.0
            else "FALSE"
        )
        con.execute(
            f"""
            CREATE TEMP TABLE t_cur_labeled AS
            SELECT
                service_id,
                forecast_origin_minute,
                CASE
                    WHEN total_provider_rpc_mcr > 0.0 AND valid_container_count > 0 AND NOT ({cov_cond})
                    THEN _w_num / total_provider_rpc_mcr
                    ELSE NULL
                END AS mean_rt_ms,
                total_provider_rpc_mcr,
                CAST(valid_container_count AS BIGINT) AS valid_container_count,
                CAST(zero_mcr_container_count AS BIGINT) AS zero_mcr_container_count,
                CAST(dropped_container_count AS BIGINT) AS dropped_container_count,
                CAST(container_coverage_ratio AS DOUBLE) AS container_coverage_ratio,
                CAST(incompatible_window_count AS BIGINT) AS incompatible_window_count,
                CASE
                    WHEN total_provider_rpc_mcr > 0.0 AND valid_container_count > 0 THEN
                        CASE WHEN ({cov_cond}) THEN 'low_container_coverage' ELSE 'valid' END
                    WHEN zero_mcr_container_count > 0 AND valid_container_count = 0 AND dropped_container_count = 0
                    THEN 'zero_denominator'
                    WHEN incompatible_window_count > 0 AND _obs_cnt = 0
                    THEN 'window_incompatible'
                    ELSE 'missing_metric'
                END AS label_status
            FROM t_qps_cur
            """
        )
        labels_select_sql = f"""
            SELECT
                cur.service_id,
                cur.forecast_origin_minute,
                cur.mean_rt_ms,
                cur.total_provider_rpc_mcr,
                cur.valid_container_count,
                cur.zero_mcr_container_count,
                cur.dropped_container_count,
                cur.container_coverage_ratio,
                cur.incompatible_window_count,
                cur.label_status,
                (cur.forecast_origin_minute + {step_ms}) AS target_minute,
                CASE WHEN nxt.label_status = 'valid' THEN nxt.mean_rt_ms ELSE NULL END AS y_mean_rpc_rt_ms,
                CAST(COALESCE(nxt.label_status = 'valid', FALSE) AS BOOLEAN) AS has_valid_target,
                CASE
                    WHEN nxt.service_id IS NULL THEN 'missing_next_minute'
                    WHEN nxt.label_status <> 'valid' THEN 'target_' || nxt.label_status
                    ELSE NULL
                END AS target_missing_reason
            FROM t_cur_labeled cur
            LEFT JOIN t_cur_labeled nxt
              ON cur.service_id = nxt.service_id
             AND (cur.forecast_origin_minute + {step_ms}) = nxt.forecast_origin_minute
            ORDER BY cur.service_id, cur.forecast_origin_minute
        """
        _copy_select_to_parquet(con, labels_select_sql, output_dir / "labels.parquet", compression)
        label_count = int(con.execute("SELECT COUNT(*) FROM t_cur_labeled").fetchone()[0])

        # ------------------------------------------------------------------
        # T20: Complete (service_id, minute_ts) index & true co-location contention
        # ------------------------------------------------------------------
        con.execute(
            f"""
            CREATE TEMP TABLE t_services AS
            SELECT DISTINCT service_id FROM (
                SELECT DISTINCT TRIM(CAST(msname AS VARCHAR)) AS service_id FROM v_qps_raw
                WHERE msname IS NOT NULL AND TRIM(CAST(msname AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                UNION
                SELECT DISTINCT msname AS service_id FROM t_res_min
            ) s
            ORDER BY service_id
            """
        )
        bounds_row = con.execute(
            f"""
            SELECT MIN(m), MAX(m) FROM (
                SELECT minute_ts AS m FROM t_node_min
                UNION ALL
                SELECT minute_ts AS m FROM t_res_min
                UNION ALL
                SELECT (TRY_CAST(timestamp AS BIGINT) // {expected_window_ms}) * {expected_window_ms} AS m
                FROM v_qps_raw
                WHERE TRY_CAST(timestamp AS BIGINT) IS NOT NULL
                  AND TRY_CAST(timestamp AS BIGINT) >= 0
            ) allm
            WHERE m IS NOT NULL
            """
        ).fetchone()
        if bounds_row is None or bounds_row[0] is None or bounds_row[1] is None:
            return extras
        min_minute_ts = int(bounds_row[0])
        max_minute_ts = int(bounds_row[1])

        con.execute(
            f"""
            CREATE TEMP TABLE t_minutes AS
            SELECT CAST(m AS BIGINT) AS minute_ts
            FROM range({min_minute_ts}, {max_minute_ts + 1}, {expected_window_ms}) t(m)
            """
        )

        # Service-level container CPU & MEM means at (service_id, minute_ts)
        con.execute(
            """
            CREATE TEMP TABLE t_svc_res AS
            SELECT
                msname AS service_id,
                minute_ts,
                COUNT(DISTINCT msinstanceid) AS container_count,
                AVG(instance_cpu_usage) AS mean_instance_cpu_usage,
                AVG(instance_memory_usage) AS mean_instance_memory_usage
            FROM t_res_min
            GROUP BY 1, 2
            """
        )

        # Host-level totals from container observations (non-leaky co-location baseline)
        con.execute(
            """
            CREATE TEMP TABLE t_host_totals AS
            SELECT
                nodeid,
                minute_ts,
                SUM(host_weight * COALESCE(instance_cpu_usage, 0.0)) AS host_total_inst_cpu,
                SUM(host_weight * COALESCE(instance_memory_usage, 0.0)) AS host_total_inst_mem,
                SUM(host_weight) AS host_total_containers,
                COUNT(DISTINCT msname) AS host_distinct_services
            FROM t_res_host_weights
            GROUP BY 1, 2
            """
        )

        # Per (service_id, nodeid, minute_ts) slice + co-located neighbor contention
        weight_col_expr = "s.svc_host_weight" if weighting == "container_count_weighted" else "1.0"
        con.execute(
            f"""
            CREATE TEMP TABLE t_svc_host_stats AS
            SELECT
                s.service_id,
                s.minute_ts,
                CAST(COUNT(DISTINCT s.nodeid) AS BIGINT) AS host_count,
                LIST(s.nodeid ORDER BY s.nodeid) AS host_ids,
                CASE
                    WHEN SUM(CASE WHEN n.node_cpu_usage IS NOT NULL THEN {weight_col_expr} ELSE 0.0 END) > 0
                    THEN SUM(CASE WHEN n.node_cpu_usage IS NOT NULL THEN ({weight_col_expr}) * n.node_cpu_usage ELSE 0.0 END)
                         / SUM(CASE WHEN n.node_cpu_usage IS NOT NULL THEN {weight_col_expr} ELSE 0.0 END)
                    ELSE NULL
                END AS mean_host_cpu_usage,
                CASE
                    WHEN SUM(CASE WHEN n.node_memory_usage IS NOT NULL THEN {weight_col_expr} ELSE 0.0 END) > 0
                    THEN SUM(CASE WHEN n.node_memory_usage IS NOT NULL THEN ({weight_col_expr}) * n.node_memory_usage ELSE 0.0 END)
                         / SUM(CASE WHEN n.node_memory_usage IS NOT NULL THEN {weight_col_expr} ELSE 0.0 END)
                    ELSE NULL
                END AS mean_host_memory_usage,
                SUM(GREATEST(ht.host_total_inst_cpu - s.svc_host_cpu_sum, 0.0) * s.svc_host_weight) / SUM(s.svc_host_weight) AS coloc_other_cpu_sum,
                SUM(GREATEST(ht.host_total_inst_mem - s.svc_host_mem_sum, 0.0) * s.svc_host_weight) / SUM(s.svc_host_weight) AS coloc_other_mem_sum,
                SUM(GREATEST(ht.host_total_containers - s.svc_host_weight, 0.0) * s.svc_host_weight) / SUM(s.svc_host_weight) AS coloc_other_container_count,
                SUM(CAST(GREATEST(ht.host_distinct_services - 1, 0) AS DOUBLE) * s.svc_host_weight) / SUM(s.svc_host_weight) AS coloc_other_service_count
            FROM (
                SELECT
                    msname AS service_id,
                    nodeid,
                    minute_ts,
                    SUM(host_weight) AS svc_host_weight,
                    SUM(host_weight * COALESCE(instance_cpu_usage, 0.0)) AS svc_host_cpu_sum,
                    SUM(host_weight * COALESCE(instance_memory_usage, 0.0)) AS svc_host_mem_sum
                FROM t_res_host_weights
                GROUP BY 1, 2, 3
            ) s
            LEFT JOIN t_node_min n
              ON s.nodeid = n.nodeid AND s.minute_ts = n.minute_ts
            LEFT JOIN t_host_totals ht
              ON s.nodeid = ht.nodeid AND s.minute_ts = ht.minute_ts
            GROUP BY 1, 2
            """
        )

        # Materialize labels view for grid join
        lbl_parquet_lit = _sql_str((output_dir / "labels.parquet").resolve().as_posix())
        con.execute(f"CREATE TEMP VIEW v_labels_out AS SELECT * FROM read_parquet({lbl_parquet_lit})")

        con.execute(
            f"""
            CREATE TEMP TABLE t_grid_base AS
            SELECT
                svc.service_id,
                m.minute_ts,
                m.minute_ts AS forecast_origin_minute,
                COALESCE(lbl.target_minute, m.minute_ts + {step_ms}) AS target_minute,
                CAST(COALESCE(sr.container_count, 0) AS BIGINT) AS container_count,
                CAST(COALESCE(sh.host_count, 0) AS BIGINT) AS host_count,
                COALESCE(sh.host_ids, CAST([] AS VARCHAR[])) AS host_ids,
                sr.mean_instance_cpu_usage,
                sr.mean_instance_memory_usage,
                sh.mean_host_cpu_usage,
                sh.mean_host_memory_usage,
                sh.coloc_other_cpu_sum,
                sh.coloc_other_mem_sum,
                sh.coloc_other_container_count,
                sh.coloc_other_service_count,
                CAST(COALESCE(sr.container_count, 0) > 0 AS BOOLEAN) AS has_resource_mapping,
                CAST(COALESCE(sh.host_count, 0) > 0 AS BOOLEAN) AS has_host_mapping,
                CAST(lbl.service_id IS NOT NULL AS BOOLEAN) AS has_label_record,
                lbl.mean_rt_ms,
                lbl.total_provider_rpc_mcr,
                COALESCE(lbl.label_status, 'missing_label_record') AS label_status,
                lbl.y_mean_rpc_rt_ms,
                CAST(COALESCE(lbl.has_valid_target, FALSE) AND lbl.y_mean_rpc_rt_ms IS NOT NULL AS BOOLEAN) AS has_valid_target,
                CASE
                    WHEN lbl.service_id IS NOT NULL THEN lbl.target_missing_reason
                    ELSE 'missing_label_record'
                END AS target_missing_reason,
                CAST(
                    COALESCE(sr.container_count, 0) > 0
                    AND sr.mean_instance_cpu_usage IS NOT NULL
                    AND sr.mean_instance_memory_usage IS NOT NULL
                    AND lbl.mean_rt_ms IS NOT NULL
                    AND lbl.total_provider_rpc_mcr IS NOT NULL
                    AS BOOLEAN
                ) AS has_features_a,
                CAST(
                    COALESCE(sr.container_count, 0) > 0
                    AND sr.mean_instance_cpu_usage IS NOT NULL
                    AND sr.mean_instance_memory_usage IS NOT NULL
                    AND lbl.mean_rt_ms IS NOT NULL
                    AND lbl.total_provider_rpc_mcr IS NOT NULL
                    AS BOOLEAN
                ) AS has_features_b,
                CAST(
                    COALESCE(sr.container_count, 0) > 0
                    AND sr.mean_instance_cpu_usage IS NOT NULL
                    AND sr.mean_instance_memory_usage IS NOT NULL
                    AND lbl.mean_rt_ms IS NOT NULL
                    AND lbl.total_provider_rpc_mcr IS NOT NULL
                    AND sh.mean_host_cpu_usage IS NOT NULL
                    AND sh.mean_host_memory_usage IS NOT NULL
                    AS BOOLEAN
                ) AS has_features_c
            FROM t_services svc
            CROSS JOIN t_minutes m
            LEFT JOIN t_svc_res sr
              ON svc.service_id = sr.service_id AND m.minute_ts = sr.minute_ts
            LEFT JOIN t_svc_host_stats sh
              ON svc.service_id = sh.service_id AND m.minute_ts = sh.minute_ts
            LEFT JOIN v_labels_out lbl
              ON svc.service_id = lbl.service_id AND m.minute_ts = lbl.forecast_origin_minute
            ORDER BY svc.service_id, m.minute_ts
            """
        )

        svc_count = int(con.execute("SELECT COUNT(*) FROM t_services").fetchone()[0])
        min_count = int(con.execute("SELECT COUNT(*) FROM t_minutes").fetchone()[0])
        actual_rows = int(con.execute("SELECT COUNT(*) FROM t_grid_base").fetchone()[0])
        unique_keys = int(con.execute("SELECT COUNT(*) FROM (SELECT DISTINCT service_id, minute_ts FROM t_grid_base)").fetchone()[0])
        expected_rows = svc_count * min_count
        grid_stats: dict[str, Any] = {
            "service_count": svc_count,
            "minute_count": min_count,
            "expected_grid_rows": expected_rows,
            "actual_grid_rows": actual_rows,
            "unique_key_count": unique_keys,
            "is_unique_service_minute": actual_rows == unique_keys,
            "row_multiplication_factor": (actual_rows / expected_rows) if expected_rows > 0 else 1.0,
            "host_to_service_weighting": weighting,
            "node_alignment": node_align_stats,
            "resource_alignment": res_align_stats,
            "matched_resource_minutes": int(con.execute("SELECT COUNT(*) FROM t_grid_base WHERE has_resource_mapping").fetchone()[0]),
            "matched_host_minutes": int(con.execute("SELECT COUNT(*) FROM t_grid_base WHERE has_host_mapping").fetchone()[0]),
            "matched_label_minutes": int(con.execute("SELECT COUNT(*) FROM t_grid_base WHERE has_label_record").fetchone()[0]),
        }

        unique_targets = [
            int(r[0])
            for r in con.execute("SELECT DISTINCT target_minute FROM t_grid_base ORDER BY 1").fetchall()
        ]

        boundaries_dict: dict[str, Any] | None = None
        split_counts: dict[str, int] | None = None
        cohort_loss: dict[str, Any] | None = None

        if len(unique_targets) >= 5:
            boundaries = compute_temporal_split_boundaries(
                unique_targets,
                train_ratio=float(ratios.get("train", 0.70)),
                val_ratio=float(ratios.get("validation", 0.15)),
                test_ratio=float(ratios.get("test", 0.15)),
                warmup_minutes=warmup_minutes,
                warmup_fraction_fallback=warmup_fallback,
            )
            boundaries_dict = asdict(boundaries)

            exp_cfg = features_cfg.get("expanding_graph", {})
            if bool(exp_cfg.get("enabled", False)):
                exp_cutoffs = compute_expanding_graph_cutoffs(
                    boundaries,
                    initial_warmup_minutes=int(exp_cfg.get("initial_warmup_minutes", 60)),
                    step_minutes=int(exp_cfg.get("step_minutes", 60)),
                    minute_ms=expected_window_ms,
                )
                (output_dir / "expanding_graph_cutoffs.json").write_text(
                    json.dumps(exp_cutoffs, indent=2), encoding="utf-8"
                )

            # T24: train_only_calls strictly timestamp_ms < boundaries.graph_warmup_end_minute
            if call_files:
                cutoff_ms = int(boundaries.graph_warmup_end_minute)
                call_cols = {r[0] for r in con.execute("DESCRIBE v_calls_raw").fetchall()}
                ts_col = "timestamp_ms" if "timestamp_ms" in call_cols else "timestamp"
                train_calls_sql = (
                    f"SELECT {_select_annotated_call_columns(call_cols)} FROM v_calls_raw "
                    f"WHERE TRY_CAST({ts_col} AS BIGINT) IS NOT NULL AND TRY_CAST({ts_col} AS BIGINT) < {cutoff_ms}"
                )
                _copy_select_to_parquet(
                    con, train_calls_sql, output_dir / "train_only_calls.parquet", compression
                )
                train_edges_sql = f"""
                    SELECT
                        CAST(um AS VARCHAR) AS caller_service,
                        CAST(dm AS VARCHAR) AS callee_service,
                        CAST(rpctype AS VARCHAR) AS rpctype,
                        CAST(COUNT(*) AS BIGINT) AS observed_call_count,
                        CAST(um = dm AS BOOLEAN) AS is_self_loop,
                        CAST(LOWER(rpctype) IN ('db', 'mc') AS BOOLEAN) AS is_stateful_callee
                    FROM v_calls_raw
                    WHERE TRY_CAST({ts_col} AS BIGINT) IS NOT NULL
                      AND TRY_CAST({ts_col} AS BIGINT) < {cutoff_ms}
                      AND um IS NOT NULL AND dm IS NOT NULL
                      AND TRIM(CAST(um AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL', 'null', 'None')
                      AND TRIM(CAST(dm AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL', 'null', 'None')
                      AND rpctype IS NOT NULL AND TRIM(CAST(rpctype AS VARCHAR)) <> ''
                    GROUP BY um, dm, rpctype
                """
                # Small service graph (~6k services max) -> compute NetworKit centrality to identify known services
                train_edge_rows = [
                    {
                        "caller_service": r[0],
                        "callee_service": r[1],
                        "rpctype": r[2],
                        "observed_call_count": int(r[3]),
                        "is_self_loop": bool(r[4]),
                        "is_stateful_callee": bool(r[5]),
                    }
                    for r in con.execute(train_edges_sql).fetchall()
                ]
                pr_cfg = b_metrics.get("pagerank", {})
                eb_cfg = b_metrics.get("estimate_betweenness", {})
                cent_cfg = CentralityConfig(
                    snapshot_name=str(
                        split_cfg.get("graph_snapshots", {}).get("predictive", "train_only")
                    ),
                    exclude_self_loops=bool(b_cfg.get("remove_self_loops", True)),
                    pagerank_damping=float(pr_cfg.get("damping", 0.85)),
                    pagerank_tol=float(pr_cfg.get("tolerance", 1e-6)),
                    pagerank_weighted=bool(pr_cfg.get("weighted", True)),
                    distribute_sinks=bool(pr_cfg.get("distribute_sinks", True)),
                    betweenness_n_samples=int(eb_cfg.get("n_samples", 256)),
                    betweenness_normalized=bool(eb_cfg.get("normalized", True)),
                    seed=int(eb_cfg.get("seed", 1217)),
                )
                train_cent, _ = compute_service_centrality(train_edge_rows, cent_cfg)
                train_svcs = sorted({str(r["service_id"]) for r in train_cent})
            else:
                pq.write_table(
                    pa.Table.from_pylist([], schema=ANNOTATED_CALL_SCHEMA),
                    output_dir / "train_only_calls.parquet",
                    compression=compression,
                )
                train_svcs = []

            con.execute("CREATE TEMP TABLE t_train_graph_svcs (service_id VARCHAR)")
            if train_svcs:
                con.executemany(
                    "INSERT INTO t_train_graph_svcs VALUES (?)",
                    [(s,) for s in train_svcs],
                )

            wu_end = int(boundaries.graph_warmup_end_minute)
            tr_end = int(boundaries.train_end_minute)
            va_end = int(boundaries.val_end_minute)

            sm_final_sql = f"""
                SELECT
                    g.*,
                    CASE
                        WHEN g.target_minute <= {wu_end} THEN 'train_warmup'
                        WHEN g.target_minute <= {tr_end} THEN 'train'
                        WHEN g.target_minute <= {va_end} THEN 'validation'
                        ELSE 'test'
                    END AS split,
                    CAST(g.target_minute <= {wu_end} AS BOOLEAN) AS is_train_warmup,
                    CAST(tsvc.service_id IS NULL AS BOOLEAN) AS is_unseen_in_train_graph
                FROM t_grid_base g
                LEFT JOIN t_train_graph_svcs tsvc
                  ON g.service_id = tsvc.service_id
                ORDER BY g.service_id, g.minute_ts
            """
            _copy_select_to_parquet(
                con, sm_final_sql, output_dir / "service_minute.parquet", compression
            )

            sm_out_lit = _sql_str((output_dir / "service_minute.parquet").resolve().as_posix())
            con.execute(f"CREATE TEMP VIEW v_sm_final AS SELECT * FROM read_parquet({sm_out_lit})")

            sc_rows = con.execute(
                "SELECT split, COUNT(*), SUM(CASE WHEN is_unseen_in_train_graph THEN 1 ELSE 0 END) FROM v_sm_final GROUP BY split"
            ).fetchall()
            split_counts = {
                "train_warmup": 0,
                "train": 0,
                "validation": 0,
                "test": 0,
                "unseen_rows": 0,
            }
            for sp, cnt, uns in sc_rows:
                if sp in split_counts:
                    split_counts[sp] = int(cnt)
                split_counts["unseen_rows"] += int(uns or 0)

            cl = con.execute(
                """
                SELECT
                    COUNT(*) AS n_total,
                    SUM(CASE WHEN has_valid_target THEN 1 ELSE 0 END) AS n_valid_t,
                    SUM(CASE WHEN has_valid_target AND split IN ('train','validation','test') AND NOT is_train_warmup THEN 1 ELSE 0 END) AS n_post,
                    SUM(CASE WHEN has_valid_target AND split IN ('train','validation','test') AND NOT is_train_warmup AND has_features_a THEN 1 ELSE 0 END) AS n_a,
                    SUM(CASE WHEN has_valid_target AND split IN ('train','validation','test') AND NOT is_train_warmup AND has_features_a AND has_features_b THEN 1 ELSE 0 END) AS n_b,
                    SUM(CASE WHEN has_valid_target AND split IN ('train','validation','test') AND NOT is_train_warmup AND has_features_a AND has_features_b AND has_features_c THEN 1 ELSE 0 END) AS n_c,
                    COUNT(DISTINCT service_id) AS s_total,
                    COUNT(DISTINCT CASE WHEN has_valid_target THEN service_id END) AS s_valid_t,
                    COUNT(DISTINCT CASE WHEN has_valid_target AND split IN ('train','validation','test') AND NOT is_train_warmup THEN service_id END) AS s_post,
                    COUNT(DISTINCT CASE WHEN has_valid_target AND split IN ('train','validation','test') AND NOT is_train_warmup AND has_features_a THEN service_id END) AS s_a,
                    COUNT(DISTINCT CASE WHEN has_valid_target AND split IN ('train','validation','test') AND NOT is_train_warmup AND has_features_a AND has_features_b THEN service_id END) AS s_b,
                    COUNT(DISTINCT CASE WHEN has_valid_target AND split IN ('train','validation','test') AND NOT is_train_warmup AND has_features_a AND has_features_b AND has_features_c THEN service_id END) AS s_c,
                    SUM(CASE WHEN has_valid_target AND split = 'train' AND NOT is_train_warmup AND has_features_a AND has_features_b AND has_features_c THEN 1 ELSE 0 END) AS c_tr,
                    SUM(CASE WHEN has_valid_target AND split = 'validation' AND NOT is_train_warmup AND has_features_a AND has_features_b AND has_features_c THEN 1 ELSE 0 END) AS c_va,
                    SUM(CASE WHEN has_valid_target AND split = 'test' AND NOT is_train_warmup AND has_features_a AND has_features_b AND has_features_c THEN 1 ELSE 0 END) AS c_te
                FROM v_sm_final
                """
            ).fetchone()
            n_tot, n_vt, n_post, n_a, n_b, n_c, s_tot, s_vt, s_post, s_a, s_b, s_c, c_tr, c_va, c_te = [
                int(x or 0) for x in cl
            ]
            cohort_loss = {
                "total_rows": n_tot,
                "after_valid_target": n_vt,
                "dropped_invalid_target": n_tot - n_vt,
                "after_exclude_warmup": n_post,
                "dropped_warmup": n_vt - n_post,
                "after_feature_set_A": n_a,
                "dropped_missing_A": n_post - n_a,
                "after_feature_set_B": n_b,
                "dropped_missing_B": n_a - n_b,
                "after_feature_set_C_common_cohort": n_c,
                "dropped_missing_C": n_b - n_c,
                "common_cohort_service_count": s_c,
                "total_service_count": s_tot,
                "after_valid_target_service_count": s_vt,
                "dropped_invalid_target_services": s_tot - s_vt,
                "after_exclude_warmup_service_count": s_post,
                "dropped_warmup_services": s_vt - s_post,
                "after_feature_set_A_service_count": s_a,
                "dropped_missing_A_services": s_post - s_a,
                "after_feature_set_B_service_count": s_b,
                "dropped_missing_B_services": s_a - s_b,
                "dropped_missing_C_services": s_b - s_c,
                "common_cohort_split_counts": {"train": c_tr, "validation": c_va, "test": c_te},
            }
            (output_dir / "split_boundaries.json").write_text(
                json.dumps(boundaries_dict, indent=2), encoding="utf-8"
            )
            (output_dir / "cohort_loss.json").write_text(
                json.dumps(cohort_loss, indent=2), encoding="utf-8"
            )
        else:
            sm_no_split_sql = """
                SELECT
                    *,
                    CAST(NULL AS VARCHAR) AS split,
                    FALSE AS is_train_warmup,
                    FALSE AS is_unseen_in_train_graph
                FROM t_grid_base
                ORDER BY service_id, minute_ts
            """
            _copy_select_to_parquet(
                con, sm_no_split_sql, output_dir / "service_minute.parquet", compression
            )

        (output_dir / "grid_stats.json").write_text(
            json.dumps(grid_stats, indent=2), encoding="utf-8"
        )
        extras.update(
            {
                "label_count": label_count,
                "service_minute_count": actual_rows,
                "grid_stats": grid_stats,
                "split_boundaries": boundaries_dict,
                "split_counts": split_counts,
                "cohort_loss": cohort_loss,
                "labels_path": str(output_dir / "labels.parquet"),
                "service_minute_path": str(output_dir / "service_minute.parquet"),
            }
        )
        return extras
    finally:
        con.close()
        shutil.rmtree(tmp_dir, ignore_errors=True)
