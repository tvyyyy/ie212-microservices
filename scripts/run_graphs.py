"""CLI entrypoint for the RQ1 service dependency graph & centrality stage (T21-T23)."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from ie212.config import (
    ConfigError,
    load_config,
    load_project_configs,
    validate_features_config,
)
from ie212.gold.service_edges import build_service_edges
from ie212.graphs.analysis import (
    compute_centrality_telemetry_association_sql,
    compute_degree_distribution,
    compute_load_concentration,
    compute_luo_fig4_four_curve_degrees,
    compute_luo_fig4_four_curve_degrees_sql,
    compute_rq1_sensitivity_suite,
    fit_discrete_size_distributions,
)
from ie212.graphs.centrality import CentralityConfig, compute_service_centrality
from ie212.graphs.reporting import generate_rq1_report_artifacts

STAGE = "graphs"
DEFAULT_CONFIG = "configs/features.yaml"

CENTRALITY_SCHEMA = pa.schema(
    [
        pa.field("snapshot_name", pa.string()),
        pa.field("service_id", pa.string()),
        pa.field("in_degree", pa.int64()),
        pa.field("out_degree", pa.int64()),
        pa.field("total_degree", pa.int64()),
        pa.field("undirected_degree", pa.int64()),
        pa.field("pagerank", pa.float64()),
        pa.field("approx_betweenness", pa.float64()),
        pa.field("kcore", pa.int64()),
    ]
)

DEGREE_SCHEMA = pa.schema(
    [
        pa.field("service_id", pa.string()),
        pa.field("in_degree", pa.int64()),
        pa.field("out_degree", pa.int64()),
        pa.field("total_degree", pa.int64()),
        pa.field("in_call_count", pa.int64()),
        pa.field("out_call_count", pa.int64()),
        pa.field("total_incident_calls", pa.int64()),
    ]
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="IE212 RQ1 service dependency graph, NetworKit centrality, and reporting CLI (T21-T23).",
    )
    parser.add_argument(
        "--config",
        default=DEFAULT_CONFIG,
        help=f"Path to primary stage YAML configuration (default: {DEFAULT_CONFIG}).",
    )
    parser.add_argument(
        "--config-dir",
        default="configs",
        help="Path to directory containing project YAML configurations (default: configs).",
    )
    parser.add_argument(
        "--dotenv",
        default=".env",
        help="Optional .env file for environment variable interpolation (default: .env).",
    )
    parser.add_argument(
        "--check-config",
        action="store_true",
        help="Validate stage and project YAML configurations and exit.",
    )
    parser.add_argument(
        "--input-dir",
        "--gold-dir",
        dest="input_dir",
        default=None,
        help="Gold directory containing trace_stats, service_edges, and/or annotated_calls Parquet files.",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Output directory for graph centrality Parquet and rq1_summary.json.",
    )
    parser.add_argument(
        "--figures-dir",
        default=None,
        help="Optional figures directory (default: <output_dir>/figures when --output-dir is set, else reports/figures).",
    )
    parser.add_argument(
        "--tables-dir",
        default=None,
        help="Optional tables directory (default: <output_dir>/tables when --output-dir is set, else reports/tables).",
    )
    parser.add_argument(
        "--snapshot-name",
        default=None,
        help="Graph snapshot name (defaults to features.yaml temporal_split.graph_snapshots.descriptive).",
    )
    parser.add_argument(
        "--scope-note",
        default="synthetic_or_sample_validation",
        help="Provenance scope note stamped on RQ1 figures and comparison tables.",
    )
    parser.add_argument(
        "--memory-limit",
        default="2GB",
        help="DuckDB memory_limit setting (default: 2GB).",
    )
    return parser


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


def _read_parquet_rows(con: duckdb.DuckDBPyConnection, candidates: Sequence[Path]) -> list[dict[str, Any]]:
    for cand in candidates:
        files: list[Path] = []
        if cand.is_file():
            files = [cand]
        elif cand.is_dir():
            files = sorted(cand.rglob("*.parquet"))
        if files:
            posix_files = [f.resolve().as_posix() for f in files]
            rel = con.read_parquet(posix_files)
            tbl = rel.to_arrow_table()
            return tbl.to_pylist()
    return []


def _build_centrality_config(features_cfg: dict[str, Any], snapshot_name: str) -> CentralityConfig:
    b_cfg = features_cfg.get("feature_sets", {}).get("B", {})
    metrics = b_cfg.get("metrics", {})
    pr = metrics.get("pagerank", {})
    eb = metrics.get("estimate_betweenness", {})
    return CentralityConfig(
        snapshot_name=snapshot_name,
        exclude_self_loops=bool(b_cfg.get("remove_self_loops", True)),
        pagerank_damping=float(pr.get("damping", 0.85)),
        pagerank_tol=float(pr.get("tolerance", 1e-6)),
        pagerank_weighted=bool(pr.get("weighted", True)),
        distribute_sinks=bool(pr.get("distribute_sinks", True)),
        betweenness_n_samples=int(eb.get("n_samples", 256)),
        betweenness_normalized=bool(eb.get("normalized", True)),
        seed=int(eb.get("seed", 1217)),
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        stage_cfg = load_config(args.config, dotenv_path=args.dotenv)
        validate_features_config(stage_cfg)
        project_configs = load_project_configs(args.config_dir, dotenv_path=args.dotenv)
    except (FileNotFoundError, ConfigError, ValueError, yaml.YAMLError) as exc:
        print(f"Configuration error in stage '{STAGE}': {exc}", file=sys.stderr)
        return 1

    if args.check_config:
        payload = {
            "stage": STAGE,
            "status": "config_valid",
            "config_loaded": str(Path(args.config)),
            "project_configs": sorted(project_configs.keys()),
            "check_config": True,
        }
        print(json.dumps(payload, indent=2))
        return 0

    fallback_dir = Path(project_configs["lakehouse"]["duckdb"]["parquet_fallback_dir"])
    input_dir = Path(args.input_dir) if args.input_dir else (fallback_dir / "gold")
    if not input_dir.exists():
        print(f"RQ1 graph stage failed: input directory does not exist: {input_dir}", file=sys.stderr)
        return 1

    output_dir = Path(args.output_dir) if args.output_dir else (fallback_dir / "graphs")
    figures_dir = (
        Path(args.figures_dir)
        if args.figures_dir
        else (output_dir / "figures" if args.output_dir else Path("reports/figures"))
    )
    tables_dir = (
        Path(args.tables_dir)
        if args.tables_dir
        else (output_dir / "tables" if args.output_dir else Path("reports/tables"))
    )

    snapshot_name = args.snapshot_name or str(
        stage_cfg.get("temporal_split", {})
        .get("graph_snapshots", {})
        .get("descriptive", "descriptive_full_window")
    )

    trace_stat_files = _resolve_parquet_files(
        [input_dir / "trace_stats.parquet", input_dir / "trace_stats"]
    )
    edge_files = _resolve_parquet_files(
        [input_dir / "service_edges.parquet", input_dir / "service_edges"]
    )
    call_files = _resolve_parquet_files(
        [
            input_dir / "annotated_calls.parquet",
            input_dir / "canonical_calls.parquet",
            input_dir / "calls_canonical",
            input_dir.parent / "silver" / "calls_canonical",
        ]
    )

    if not trace_stat_files and not edge_files and not call_files:
        print(
            f"RQ1 graph stage failed: no Gold trace_stats, service_edges, or annotated_calls found in {input_dir}",
            file=sys.stderr,
        )
        return 1

    memory_limit = str(args.memory_limit or "2GB")
    base_tmp = (os.environ.get("TMPDIR") or os.environ.get("SPARK_LOCAL_DIRS") or "").strip()
    if base_tmp and Path(base_tmp.split(os.pathsep)[0]).is_dir():
        tmp_dir = Path(tempfile.mkdtemp(prefix="ie212_graphs_duckdb_", dir=base_tmp.split(os.pathsep)[0]))
    else:
        tmp_dir = Path(tempfile.mkdtemp(prefix="ie212_graphs_duckdb_"))
    con = duckdb.connect(":memory:")
    try:
        safe_limit = memory_limit.replace("'", "")
        safe_tmp = tmp_dir.resolve().as_posix().replace("'", "''")
        con.execute(f"SET memory_limit = '{safe_limit}'")
        con.execute("SET threads = 2")
        con.execute(f"SET temp_directory = '{safe_tmp}'")

        service_edges: list[dict[str, Any]] = []
        if edge_files:
            service_edges = con.read_parquet(edge_files).to_arrow_table().to_pylist()
        elif call_files:
            lit = "[" + ", ".join("'" + s.replace("'", "''") + "'" for s in call_files) + "]"
            edge_sql = f"""
                SELECT
                    CAST(um AS VARCHAR) AS caller_service,
                    CAST(dm AS VARCHAR) AS callee_service,
                    CAST(rpctype AS VARCHAR) AS rpctype,
                    CAST(COUNT(*) AS BIGINT) AS observed_call_count,
                    CAST(um = dm AS BOOLEAN) AS is_self_loop,
                    CAST(LOWER(rpctype) IN ('db', 'mc') AS BOOLEAN) AS is_stateful_callee
                FROM read_parquet({lit}, union_by_name=true)
                WHERE um IS NOT NULL AND dm IS NOT NULL
                  AND TRIM(CAST(um AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL', 'null', 'None')
                  AND TRIM(CAST(dm AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL', 'null', 'None')
                GROUP BY 1, 2, 3
                ORDER BY 1, 2, 3
            """
            service_edges = con.execute(edge_sql).fetch_arrow_table().to_pylist()

        sizes: list[int] = []
        depths: list[int] = []
        trace_count = 0
        if trace_stat_files:
            lit_ts = "[" + ", ".join("'" + s.replace("'", "''") + "'" for s in trace_stat_files) + "]"
            con.execute(f"CREATE TEMP VIEW v_ts AS SELECT * FROM read_parquet({lit_ts}, union_by_name=true)")
            ts_cols = {r[0] for r in con.execute("DESCRIBE v_ts").fetchall()}
            trace_count = int(con.execute("SELECT COUNT(*) FROM v_ts").fetchone()[0])
            size_col = (
                "COALESCE(unique_service_count, call_count)"
                if {"unique_service_count", "call_count"}.issubset(ts_cols)
                else ("unique_service_count" if "unique_service_count" in ts_cols else "call_count")
            )
            arrs = con.execute(
                f"SELECT CAST({size_col} AS BIGINT) AS sz, CAST(max_depth AS BIGINT) AS dp FROM v_ts WHERE {size_col} >= 1 OR max_depth >= 1"
            ).fetchnumpy()
            sizes = [int(v) for v in np.ma.compressed(arrs["sz"]) if int(v) >= 1]
            depths = [int(v) for v in np.ma.compressed(arrs["dp"]) if int(v) >= 1]

        comm_by_depth_rows = _read_parquet_rows(con, [input_dir / "comm_type_by_depth.parquet"])

        comm_8b_payload: Any = None
        fig8b_json = input_dir / "luo_fig8b_comm_breakdown.json"
        if fig8b_json.is_file():
            comm_8b_payload = json.loads(fig8b_json.read_text(encoding="utf-8"))
        elif comm_by_depth_rows:
            comm_8b_payload = comm_by_depth_rows
        elif call_files:
            lit = "[" + ", ".join("'" + s.replace("'", "''") + "'" for s in call_files) + "]"
            comm_rows = con.execute(
                f"""
                SELECT LOWER(TRIM(CAST(rpctype AS VARCHAR))) AS rpctype, COUNT(*) AS cnt
                FROM read_parquet({lit}, union_by_name=true)
                WHERE rpctype IS NOT NULL
                GROUP BY 1
                ORDER BY 2 DESC
                """
            ).fetchall()
            tot_c = sum(int(r[1]) for r in comm_rows)
            if tot_c > 0:
                comm_8b_payload = [
                    {"rpctype": str(r[0]), "call_count": int(r[1]), "share": int(r[1]) / tot_c}
                    for r in comm_rows
                ]
    finally:
        con.close()
        shutil.rmtree(tmp_dir, ignore_errors=True)

    cent_cfg = _build_centrality_config(stage_cfg, snapshot_name)
    centrality_rows, cent_meta = compute_service_centrality(service_edges, cent_cfg)
    degree_rows = compute_degree_distribution(
        service_edges, exclude_self_loops=cent_cfg.exclude_self_loops
    )
    four_curve = compute_luo_fig4_four_curve_degrees_sql(
        calls_parquet_paths=call_files,
        edges_parquet_paths=edge_files,
        exclude_self_loops=cent_cfg.exclude_self_loops,
        memory_limit=memory_limit,
    )
    load_map = {r["service_id"]: float(r["in_call_count"]) for r in degree_rows}
    load_conc = compute_load_concentration(load_map)
    incident_load_conc = compute_load_concentration(
        {r["service_id"]: float(r["total_incident_calls"]) for r in degree_rows}
    )

    size_fit: dict[str, Any] | None = None
    if len(sizes) >= 10:
        size_fit = fit_discrete_size_distributions(sizes, truncate_quantile=0.99)

    sensitivity = compute_rq1_sensitivity_suite(
        service_edges=service_edges,
        trace_stats_paths=trace_stat_files,
        exclude_self_loops=cent_cfg.exclude_self_loops,
        memory_limit=memory_limit,
    )

    service_minute_files = _resolve_parquet_files(
        [input_dir / "service_minute.parquet", input_dir / "service_minute"]
    )
    telemetry_association = compute_centrality_telemetry_association_sql(
        centrality_rows=centrality_rows,
        service_minute_paths=service_minute_files,
        memory_limit=memory_limit,
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pylist(centrality_rows, schema=CENTRALITY_SCHEMA),
        output_dir / "service_centrality.parquet",
        compression="zstd",
    )
    pq.write_table(
        pa.Table.from_pylist(degree_rows, schema=DEGREE_SCHEMA),
        output_dir / "degree_distribution.parquet",
        compression="zstd",
    )
    (output_dir / "rq1_sensitivity.json").write_text(
        json.dumps(sensitivity, indent=2), encoding="utf-8"
    )
    (output_dir / "rq1_centrality_telemetry.json").write_text(
        json.dumps(telemetry_association, indent=2), encoding="utf-8"
    )

    artifacts = generate_rq1_report_artifacts(
        figures_dir=figures_dir,
        tables_dir=tables_dir,
        size_fit=size_fit,
        sizes=sizes,
        depths=depths,
        comm_8b=comm_8b_payload,
        four_curve_degrees=four_curve,
        centrality_rows=centrality_rows,
        load_concentration=load_conc,
        sensitivity=sensitivity,
        telemetry_association=telemetry_association,
        scope_note=args.scope_note,
    )

    summary = {
        "stage": STAGE,
        "status": "completed",
        "snapshot_name": snapshot_name,
        "scope_note": args.scope_note,
        "trace_count": trace_count,
        "edge_count": len(service_edges),
        "centrality_metadata": cent_meta,
        "load_concentration": {
            "metric": "in_call_count",
            "service_count": load_conc["service_count"],
            "total_load": load_conc["total_load"],
            "gini": load_conc["gini"],
            "top_shares": load_conc["top_shares"],
        },
        "incident_load_concentration": {
            "metric": "total_incident_calls",
            "service_count": incident_load_conc["service_count"],
            "total_load": incident_load_conc["total_load"],
            "gini": incident_load_conc["gini"],
            "top_shares": incident_load_conc["top_shares"],
        },
        "size_fit": size_fit,
        "sensitivity": sensitivity,
        "telemetry_association": telemetry_association,
        "artifacts": artifacts,
    }
    (output_dir / "rq1_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
