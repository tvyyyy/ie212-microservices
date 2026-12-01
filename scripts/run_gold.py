"""CLI entrypoint for the Gold aggregation stage (T17, T18, T19, T20, T24)."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import asdict
import json
from pathlib import Path
import sys
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from ie212.config import (
    ConfigError,
    load_config,
    load_project_configs,
    validate_features_config,
    validate_lakehouse_config,
)
from ie212.gold.labels import compute_service_minute_labels
from ie212.gold.service_edges import build_service_edges
from ie212.gold.service_minute import align_30s_to_60s, build_service_minute_index
from ie212.gold.splits import (
    assign_split_and_warmup_flags,
    build_common_cohort,
    compute_temporal_split_boundaries,
    filter_calls_for_train_only_graph,
)
from ie212.gold.trace_stats import build_trace_stats_from_parquet
from ie212.graphs.centrality import CentralityConfig, compute_service_centrality
from ie212.silver.traces import ANNOTATED_CALL_SCHEMA, _prepare_annotated_call_row

STAGE = "gold"
DEFAULT_CONFIG = "configs/lakehouse.yaml"

SERVICE_EDGES_SCHEMA = pa.schema(
    [
        pa.field("caller_service", pa.string()),
        pa.field("callee_service", pa.string()),
        pa.field("rpctype", pa.string()),
        pa.field("observed_call_count", pa.int64()),
        pa.field("is_self_loop", pa.bool_()),
    ]
)

LABELS_SCHEMA = pa.schema(
    [
        pa.field("service_id", pa.string()),
        pa.field("forecast_origin_minute", pa.int64()),
        pa.field("mean_rt_ms", pa.float64()),
        pa.field("total_provider_rpc_mcr", pa.float64()),
        pa.field("valid_container_count", pa.int64()),
        pa.field("zero_mcr_container_count", pa.int64()),
        pa.field("dropped_container_count", pa.int64()),
        pa.field("incompatible_window_count", pa.int64()),
        pa.field("label_status", pa.string()),
        pa.field("target_minute", pa.int64()),
        pa.field("y_mean_rpc_rt_ms", pa.float64()),
        pa.field("has_valid_target", pa.bool_()),
        pa.field("target_missing_reason", pa.string()),
    ]
)

SERVICE_MINUTE_SCHEMA = pa.schema(
    [
        pa.field("service_id", pa.string()),
        pa.field("minute_ts", pa.int64()),
        pa.field("forecast_origin_minute", pa.int64()),
        pa.field("target_minute", pa.int64()),
        pa.field("container_count", pa.int64()),
        pa.field("host_count", pa.int64()),
        pa.field("host_ids", pa.list_(pa.string())),
        pa.field("mean_instance_cpu_usage", pa.float64()),
        pa.field("mean_instance_memory_usage", pa.float64()),
        pa.field("mean_host_cpu_usage", pa.float64()),
        pa.field("mean_host_memory_usage", pa.float64()),
        pa.field("has_resource_mapping", pa.bool_()),
        pa.field("has_host_mapping", pa.bool_()),
        pa.field("has_label_record", pa.bool_()),
        pa.field("mean_rt_ms", pa.float64()),
        pa.field("total_provider_rpc_mcr", pa.float64()),
        pa.field("label_status", pa.string()),
        pa.field("y_mean_rpc_rt_ms", pa.float64()),
        pa.field("has_valid_target", pa.bool_()),
        pa.field("target_missing_reason", pa.string()),
        pa.field("has_features_a", pa.bool_()),
        pa.field("has_features_b", pa.bool_()),
        pa.field("has_features_c", pa.bool_()),
        pa.field("split", pa.string()),
        pa.field("is_train_warmup", pa.bool_()),
        pa.field("is_unseen_in_train_graph", pa.bool_()),
    ]
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="IE212 Gold aggregation CLI (T17, T18, T19, T20, T24).",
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
        "--silver-dir",
        "--input-dir",
        dest="silver_dir",
        default=None,
        help="Silver Parquet directory containing calls_canonical and trace_validation (default: <duckdb.parquet_fallback_dir>/silver).",
    )
    parser.add_argument(
        "--bronze-dir",
        default=None,
        help="Optional Bronze/Silver metrics directory containing node, ms_resource, and ms_rt_qps Parquet inputs.",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Gold Parquet/JSON output directory (default: <duckdb.parquet_fallback_dir>/gold).",
    )
    parser.add_argument(
        "--only-complete-traces",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Filter depth/Luo Fig. 8b breakdowns to structurally complete traces (default: True).",
    )
    parser.add_argument(
        "--only-clean-traces",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Filter Luo Fig. 8b breakdown to clean traces (default: False).",
    )
    parser.add_argument(
        "--memory-limit",
        default="2GB",
        help="DuckDB memory_limit setting (default: 2GB).",
    )
    parser.add_argument(
        "--compression",
        choices=("zstd", "snappy", "gzip", "none"),
        default="zstd",
        help="Parquet compression codec (default: zstd).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Discover Silver partitions and report planned Gold outputs without writing.",
    )
    return parser


def _read_first_existing_parquet(
    con: duckdb.DuckDBPyConnection,
    candidates: Sequence[Path],
) -> list[dict[str, Any]]:
    for cand in candidates:
        files: list[Path] = []
        if cand.is_file():
            files = [cand]
        elif cand.is_dir():
            files = sorted(cand.rglob("*.parquet"))
        if files:
            posix_files = [f.resolve().as_posix() for f in files]
            return con.read_parquet(posix_files).to_arrow_table().to_pylist()
    return []


def _write_parquet(
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    dest: Path,
    compression: str,
) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    codec = "none" if compression == "none" else compression
    table = pa.Table.from_pylist(rows, schema=schema)
    with pq.ParquetWriter(dest, schema, compression=codec) as writer:
        writer.write_table(table)


def _run_gold_edges_and_telemetry(
    *,
    silver_dir: Path,
    bronze_dir: Path | None,
    output_dir: Path,
    features_cfg: dict[str, Any],
    compression: str,
    memory_limit: str,
) -> dict[str, Any]:
    """Build Gold service_edges (T18) and, if telemetry is present, labels/service_minute/splits (T19/T20/T24)."""
    extras: dict[str, Any] = {}
    search_roots = [silver_dir]
    if bronze_dir is not None:
        search_roots.append(bronze_dir)
    if (silver_dir.parent / "bronze").is_dir():
        search_roots.append(silver_dir.parent / "bronze")

    con = duckdb.connect(":memory:")
    try:
        safe_limit = str(memory_limit).replace("'", "")
        con.execute(f"SET memory_limit = '{safe_limit}'")
        con.execute("SET threads = 2")

        canonical_calls = _read_first_existing_parquet(
            con,
            [
                silver_dir / "calls_canonical",
                silver_dir / "calls_annotated",
                silver_dir / "canonical_calls.parquet",
                silver_dir / "annotated_calls.parquet",
            ],
        )
        node_rows = _read_first_existing_parquet(
            con,
            [
                p
                for root in search_roots
                for p in (root / "node_minute", root / "node", root / "node.parquet")
            ],
        )
        res_rows = _read_first_existing_parquet(
            con,
            [
                p
                for root in search_roots
                for p in (
                    root / "ms_resource_minute",
                    root / "resource_minute",
                    root / "ms_resource",
                    root / "ms_resource.parquet",
                )
            ],
        )
        qps_rows = _read_first_existing_parquet(
            con,
            [
                p
                for root in search_roots
                for p in (
                    root / "ms_rt_qps",
                    root / "metrics_minute",
                    root / "ms_rt_qps.parquet",
                )
            ],
        )
    finally:
        con.close()

    # T18: service_edges & canonical_calls snapshot in Gold
    service_edges = build_service_edges(canonical_calls)
    _write_parquet(
        service_edges,
        SERVICE_EDGES_SCHEMA,
        output_dir / "service_edges.parquet",
        compression,
    )
    prepared_calls = [_prepare_annotated_call_row(r) for r in canonical_calls]
    _write_parquet(
        prepared_calls,
        ANNOTATED_CALL_SCHEMA,
        output_dir / "canonical_calls.parquet",
        compression,
    )
    extras["service_edge_count"] = len(service_edges)
    extras["canonical_call_count"] = len(prepared_calls)
    extras["service_edges_path"] = str(output_dir / "service_edges.parquet")

    # T19 + T20 + T24: labels, 30s->60s alignment, service_minute index, and chronological splits
    if node_rows and res_rows and qps_rows:
        target_cfg = features_cfg.get("target", {})
        expected_window_ms = int(target_cfg.get("expected_window_ms", 60_000))
        horizon_minutes = int(target_cfg.get("horizon_minutes", 1))
        split_cfg = features_cfg.get("temporal_split", {})
        ratios = split_cfg.get("ratios", {"train": 0.70, "validation": 0.15, "test": 0.15})
        warmup_minutes = int(split_cfg.get("warmup_window_minutes", 180))
        warmup_fallback = float(split_cfg.get("warmup_fraction_fallback", 0.35))
        c_cfg = features_cfg.get("feature_sets", {}).get("C", {})
        weighting = str(c_cfg.get("host_to_service_weighting", "container_count_weighted"))
        b_cfg = features_cfg.get("feature_sets", {}).get("B", {})
        b_metrics = b_cfg.get("metrics", {})

        if "minute_ts" in node_rows[0]:
            node_min = node_rows
        else:
            node_min, _ = align_30s_to_60s(
                node_rows, ("nodeid",), ("node_cpu_usage", "node_memory_usage")
            )

        if "minute_ts" in res_rows[0]:
            res_min = []
            for r in res_rows:
                copied = dict(r)
                if "nodeids_observed" in copied and "nodeids" not in copied:
                    copied["nodeids"] = copied["nodeids_observed"]
                res_min.append(copied)
        else:
            res_min, _ = align_30s_to_60s(
                res_rows,
                ("msname", "msinstanceid"),
                ("instance_cpu_usage", "instance_memory_usage"),
                passthrough_keys=("nodeid",),
            )

        labels = compute_service_minute_labels(
            qps_rows,
            expected_window_ms=expected_window_ms,
            horizon_minutes=horizon_minutes,
        )
        _write_parquet(labels, LABELS_SCHEMA, output_dir / "labels.parquet", compression)

        services = sorted(
            {
                str(r["msname"])
                for r in (*qps_rows, *res_min)
                if r.get("msname") is not None and str(r["msname"]).strip() != ""
            }
        )
        all_mins = [
            int(r["minute_ts"])
            for r in (*node_min, *res_min)
            if r.get("minute_ts") is not None
        ]
        all_mins.extend(
            (int(r["timestamp"]) // expected_window_ms) * expected_window_ms
            for r in qps_rows
            if r.get("timestamp") is not None
        )
        min_minute_ts = min(all_mins)
        max_minute_ts = max(all_mins)

        grid, grid_stats = build_service_minute_index(
            services=services,
            min_minute_ts=min_minute_ts,
            max_minute_ts=max_minute_ts,
            resource_minute_rows=res_min,
            node_minute_rows=node_min,
            label_rows=labels,
            minute_step_ms=expected_window_ms,
            host_to_service_weighting=weighting,
        )

        unique_targets = {int(r["target_minute"]) for r in grid}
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

            train_only_calls, _ = filter_calls_for_train_only_graph(canonical_calls, boundaries)
            train_edges = build_service_edges(train_only_calls)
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
                betweenness_n_samples=int(eb_cfg.get("n_samples", 256)),
                betweenness_normalized=bool(eb_cfg.get("normalized", True)),
                seed=int(eb_cfg.get("seed", 1217)),
            )
            train_cent, _ = compute_service_centrality(train_edges, cent_cfg)
            train_svcs = {r["service_id"] for r in train_cent}

            flagged_grid, split_counts = assign_split_and_warmup_flags(
                grid, boundaries, train_graph_services=train_svcs
            )
            _, cohort_loss = build_common_cohort(flagged_grid)

            prepared_train_calls = [_prepare_annotated_call_row(r) for r in train_only_calls]
            _write_parquet(
                prepared_train_calls,
                ANNOTATED_CALL_SCHEMA,
                output_dir / "train_only_calls.parquet",
                compression,
            )
            (output_dir / "split_boundaries.json").write_text(
                json.dumps(boundaries_dict, indent=2), encoding="utf-8"
            )
            (output_dir / "cohort_loss.json").write_text(
                json.dumps(cohort_loss, indent=2), encoding="utf-8"
            )
        else:
            flagged_grid = [
                {
                    **r,
                    "split": None,
                    "is_train_warmup": False,
                    "is_unseen_in_train_graph": False,
                }
                for r in grid
            ]

        _write_parquet(
            flagged_grid,
            SERVICE_MINUTE_SCHEMA,
            output_dir / "service_minute.parquet",
            compression,
        )
        (output_dir / "grid_stats.json").write_text(
            json.dumps(grid_stats, indent=2), encoding="utf-8"
        )
        extras.update(
            {
                "label_count": len(labels),
                "service_minute_count": len(flagged_grid),
                "grid_stats": grid_stats,
                "split_boundaries": boundaries_dict,
                "split_counts": split_counts,
                "cohort_loss": cohort_loss,
                "labels_path": str(output_dir / "labels.parquet"),
                "service_minute_path": str(output_dir / "service_minute.parquet"),
            }
        )

    return extras


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        stage_cfg = load_config(args.config, dotenv_path=args.dotenv)
        validate_lakehouse_config(stage_cfg)
        project_configs = load_project_configs(args.config_dir, dotenv_path=args.dotenv)
        validate_features_config(project_configs["features"])
    except (FileNotFoundError, ConfigError, ValueError, yaml.YAMLError) as exc:
        print(f"Configuration error in stage '{STAGE}': {exc}", file=sys.stderr)
        return 1

    fallback_dir = Path(stage_cfg["duckdb"]["parquet_fallback_dir"])
    silver_dir = Path(args.silver_dir) if args.silver_dir else (fallback_dir / "silver")
    output_dir = Path(args.output_dir) if args.output_dir else (fallback_dir / "gold")
    bronze_dir = Path(args.bronze_dir) if args.bronze_dir else None

    if args.check_config:
        payload = {
            "stage": STAGE,
            "status": "config_valid",
            "config_loaded": str(Path(args.config)),
            "project_configs": sorted(project_configs.keys()),
            "parquet_fallback_dir": str(fallback_dir),
            "default_silver_dir": str(fallback_dir / "silver"),
            "default_output_dir": str(fallback_dir / "gold"),
            "check_config": True,
        }
        print(json.dumps(payload, indent=2))
        return 0

    try:
        summary = build_trace_stats_from_parquet(
            silver_dir=silver_dir,
            output_dir=output_dir,
            only_complete_traces=args.only_complete_traces,
            only_clean_traces=args.only_clean_traces,
            memory_limit=args.memory_limit,
            compression=args.compression,
            dry_run=args.dry_run,
        )
        if not args.dry_run:
            extras = _run_gold_edges_and_telemetry(
                silver_dir=silver_dir,
                bronze_dir=bronze_dir,
                output_dir=output_dir,
                features_cfg=project_configs["features"],
                compression=args.compression,
                memory_limit=args.memory_limit,
            )
            summary.update(extras)
    except (FileNotFoundError, ValueError, OSError) as exc:
        print(f"Gold aggregation failed: {exc}", file=sys.stderr)
        return 1

    print(json.dumps({"stage": STAGE, **summary}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
