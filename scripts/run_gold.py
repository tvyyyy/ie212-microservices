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
from ie212.gold.sql_pipeline import run_gold_sql_pipeline
from ie212.gold.trace_stats import build_trace_stats_from_parquet

STAGE = "gold"
DEFAULT_CONFIG = "configs/lakehouse.yaml"

SERVICE_EDGES_SCHEMA = pa.schema(
    [
        pa.field("caller_service", pa.string()),
        pa.field("callee_service", pa.string()),
        pa.field("rpctype", pa.string()),
        pa.field("observed_call_count", pa.int64()),
        pa.field("is_self_loop", pa.bool_()),
        pa.field("is_stateful_callee", pa.bool_()),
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
        pa.field("container_coverage_ratio", pa.float64()),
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
        pa.field("coloc_other_cpu_sum", pa.float64()),
        pa.field("coloc_other_mem_sum", pa.float64()),
        pa.field("coloc_other_container_count", pa.float64()),
        pa.field("coloc_other_service_count", pa.float64()),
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
        "--min-container-coverage",
        type=float,
        default=0.0,
        help="Minimum valid-container coverage ratio in [0, 1] required for a valid RT label (default: 0.0; use 0.80 on full 12h production runs).",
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
    min_container_coverage: float = 0.0,
    allow_repo_t10_fallback: bool = False,
) -> dict[str, Any]:
    """Build Gold service_edges (T18) and telemetry/labels/service_minute/splits (T19/T20/T24) out of core."""
    return run_gold_sql_pipeline(
        silver_dir=silver_dir,
        bronze_dir=bronze_dir,
        output_dir=output_dir,
        features_cfg=features_cfg,
        compression=compression,
        memory_limit=memory_limit,
        min_container_coverage=min_container_coverage,
        allow_repo_t10_fallback=allow_repo_t10_fallback,
    )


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
                min_container_coverage=float(args.min_container_coverage),
                allow_repo_t10_fallback=(args.silver_dir is None),
            )
            summary.update(extras)
    except (FileNotFoundError, ValueError, OSError) as exc:
        print(f"Gold aggregation failed: {exc}", file=sys.stderr)
        return 1

    print(json.dumps({"stage": STAGE, **summary}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
