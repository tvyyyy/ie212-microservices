"""CLI entrypoint for the RQ3 isolated engine comparative benchmark suite (DuckDB vs Pandas vs Spark)."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path
import sys

import yaml

from ie212.benchmarks.runner import run_benchmark_suite
from ie212.config import ConfigError, load_config, load_project_configs, validate_benchmarks_config

STAGE = "benchmark"
DEFAULT_CONFIG = "configs/benchmarks.yaml"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="IE212 RQ3 subprocess-isolated engine benchmark CLI (DuckDB vs Pandas vs Spark).",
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
        help="Silver directory containing benchmark Parquet inputs.",
    )
    parser.add_argument(
        "--gold-dir",
        default=None,
        help="Optional Gold directory containing canonical_calls.parquet.",
    )
    parser.add_argument(
        "--bronze-dir",
        default=None,
        help="Optional Bronze directory fallback for telemetry inputs.",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Output directory for rq3_summary.json and rq3_equivalence_check.json.",
    )
    parser.add_argument(
        "--tables-dir",
        default=None,
        help="Optional tables directory (default: <output_dir>/tables when --output-dir is set, else reports/tables).",
    )
    parser.add_argument(
        "--figures-dir",
        default=None,
        help="Optional figures directory (default: <output_dir>/figures when --output-dir is set, else reports/figures).",
    )
    parser.add_argument(
        "--engines",
        nargs="+",
        default=None,
        choices=("duckdb", "pandas", "spark"),
        help="Engines to benchmark (default: all enabled engines in configs/benchmarks.yaml).",
    )
    parser.add_argument(
        "--workloads",
        nargs="+",
        default=None,
        help="Workloads to benchmark (default: all configured workloads).",
    )
    parser.add_argument(
        "--fractions",
        nargs="+",
        type=float,
        default=None,
        help="Dataset fractions in (0, 1] (default: from configs/benchmarks.yaml).",
    )
    parser.add_argument(
        "--cores",
        type=int,
        default=None,
        help="Allocated worker CPU cores for size-scaling sweep (default: execution_policy.fixed_cpu_limit).",
    )
    parser.add_argument(
        "--memory-limit-gb",
        type=int,
        default=None,
        help="Worker subprocess memory limit in GB (default: execution_policy.fixed_memory_limit_gb).",
    )
    parser.add_argument(
        "--scaling-cores",
        nargs="+",
        type=int,
        default=None,
        help="Core counts for parallel scaling sweep (default: core_scaling.cores).",
    )
    parser.add_argument(
        "--warmup-runs",
        type=int,
        default=None,
        help="Unmeasured warm-up runs per subprocess cell (default: execution_policy.warmup_runs).",
    )
    parser.add_argument(
        "--timed-runs",
        type=int,
        default=None,
        help="Measured timed runs per subprocess cell (default: repetitions in configs/benchmarks.yaml).",
    )
    parser.add_argument(
        "--timeout-sec",
        type=int,
        default=None,
        help="Subprocess timeout in seconds (default: execution_policy.timeout_seconds).",
    )
    parser.add_argument(
        "--scope-note",
        default="synthetic_or_sample_validation",
        help="Provenance scope note stamped on RQ3 benchmark outputs.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        stage_cfg = load_config(args.config, dotenv_path=args.dotenv)
        validate_benchmarks_config(stage_cfg)
        project_configs = load_project_configs(args.config_dir, dotenv_path=args.dotenv)
    except (FileNotFoundError, ConfigError, ValueError, yaml.YAMLError) as exc:
        print(f"Configuration error in stage '{STAGE}': {exc}", file=sys.stderr)
        return 1

    lh_duckdb = project_configs.get("lakehouse", {}).get("duckdb", {})
    fallback_dir = Path(lh_duckdb.get("parquet_fallback_dir", "artifacts"))
    silver_dir = Path(args.silver_dir) if args.silver_dir else (fallback_dir / "silver")
    gold_dir = Path(args.gold_dir) if args.gold_dir else (fallback_dir / "gold")
    bronze_dir = Path(args.bronze_dir) if args.bronze_dir else None
    output_dir = Path(args.output_dir) if args.output_dir else Path(
        stage_cfg.get("output_dir", str(fallback_dir / "benchmarks"))
    )
    tables_dir = (
        Path(args.tables_dir)
        if args.tables_dir
        else (output_dir / "tables" if args.output_dir else Path("reports/tables"))
    )
    figures_dir = (
        Path(args.figures_dir)
        if args.figures_dir
        else (output_dir / "figures" if args.output_dir else Path("reports/figures"))
    )

    if args.check_config:
        payload = {
            "stage": STAGE,
            "status": "config_valid",
            "config_loaded": str(Path(args.config)),
            "project_configs": sorted(project_configs.keys()),
            "default_silver_dir": str(silver_dir),
            "default_output_dir": str(output_dir),
            "check_config": True,
        }
        print(json.dumps(payload, indent=2))
        return 0

    try:
        summary = run_benchmark_suite(
            silver_dir=silver_dir,
            benchmarks_cfg=stage_cfg,
            output_dir=output_dir,
            tables_dir=tables_dir,
            figures_dir=figures_dir,
            gold_dir=gold_dir if gold_dir.is_dir() else None,
            bronze_dir=bronze_dir,
            engines_override=args.engines,
            workloads_override=args.workloads,
            fractions_override=args.fractions,
            cores_override=args.cores,
            memory_limit_gb_override=args.memory_limit_gb,
            scaling_cores_override=args.scaling_cores,
            warmup_runs_override=args.warmup_runs,
            timed_runs_override=args.timed_runs,
            timeout_seconds_override=args.timeout_sec,
            scope_note=args.scope_note,
        )
    except (FileNotFoundError, ValueError, OSError) as exc:
        print(f"RQ3 benchmark suite failed: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(summary, indent=2))
    return 0 if summary["equivalence_all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
