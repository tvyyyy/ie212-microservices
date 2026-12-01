"""Unified CLI entrypoint for Silver transformations (T10 metrics & T13/T14/T16 calls/traces)."""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
from pathlib import Path
import sys
from typing import Any

import yaml

from ie212.config import (
    ConfigError,
    load_config,
    load_project_configs,
    validate_lakehouse_config,
)
from ie212.quality.reports import (
    build_data_quality_v1_report,
    build_synthetic_baseline_data_quality_v1_report,
    write_data_quality_v1_report,
)
from ie212.silver.calls import (
    DEFAULT_SENTINEL_TOKENS,
    VALID_RPCTYPES,
    CallProcessingConfig,
)
from ie212.silver.traces import validate_traces_parquet_partitions
from ie212.smoke_test import collect_runtime_secrets, sanitize_secret_text

STAGE = "silver"
DEFAULT_CONFIG = "configs/lakehouse.yaml"
DEFAULT_QUALITY_REPORT_PATH = "reports/data_quality/data_quality_v1.md"
_METRICS_ONLY_FLAGS: tuple[str, ...] = (
    "--bronze-root",
    "--report",
    "--dataset",
    "--namespace",
    "--threads",
    "--target",
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="IE212 Silver lakehouse transformation CLI (T10 metrics + T13/T14/T16 calls/traces).",
    )
    parser.add_argument(
        "--mode",
        choices=("auto", "calls", "metrics", "all"),
        default="auto",
        help="Execution mode: calls (T13/T14/T16 DuckDB), metrics (T10 Spark/Iceberg), all, or auto-detect (default: auto).",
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
    # T13/T14/T16 Calls & Trace Validation arguments
    parser.add_argument(
        "--input-dir",
        default=None,
        help="Directory containing Bronze/Silver call Parquet partitions (T13/T14).",
    )
    parser.add_argument(
        "--input-parquet",
        dest="input_parquets",
        action="append",
        nargs="+",
        default=[],
        help="Explicit input Parquet file(s) or directory(ies) (repeatable, T13/T14).",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Silver output directory (default: <duckdb.parquet_fallback_dir>/silver for calls, artifacts/t10/silver for metrics).",
    )
    parser.add_argument(
        "--quality-report-path",
        default=None,
        help=f"Optional Markdown output path for data_quality_v1 (e.g. {DEFAULT_QUALITY_REPORT_PATH}).",
    )
    parser.add_argument(
        "--write-synthetic-quality-report",
        action="store_true",
        help="Generate deterministic synthetic baseline data_quality_v1.md and exit.",
    )
    parser.add_argument(
        "--scope-note",
        default="synthetic_or_sample_validation",
        help="Provenance scope note for generated data_quality_v1 report.",
    )
    parser.add_argument(
        "--memory-limit",
        default="2GB",
        help="DuckDB memory_limit setting for calls/traces processing (default: 2GB).",
    )
    parser.add_argument(
        "--compression",
        choices=("zstd", "snappy", "gzip", "none"),
        default="zstd",
        help="Parquet compression codec for calls/traces output (default: zstd).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Discover input partitions and report planned Silver calls outputs without writing.",
    )
    # T10 Spark/Iceberg Metrics arguments
    parser.add_argument(
        "--bronze-root",
        default="data/raw/bronze_t10",
        help="Bronze Parquet root directory for T10 OSS datasets (default: data/raw/bronze_t10).",
    )
    parser.add_argument(
        "--report",
        default="reports/data_quality/t10_silver_acceptance.json",
        help="Acceptance JSON report path for T10 Silver metrics.",
    )
    parser.add_argument(
        "--dataset",
        choices=("all", "oss_node", "oss_msresource", "oss_msrtqps"),
        default="all",
        help="T10 dataset selector (default: all).",
    )
    parser.add_argument(
        "--namespace",
        default="silver",
        help="Iceberg namespace for T10 metrics tables (default: silver).",
    )
    parser.add_argument(
        "--threads",
        type=int,
        choices=(1, 2, 4),
        default=2,
        help="Spark local thread count for T10 metrics (default: 2).",
    )
    parser.add_argument(
        "--target",
        choices=("local", "container"),
        default="container",
        help="Lakehouse endpoint target for T10 metrics (default: container).",
    )
    return parser


def _flatten(nested: Sequence[Sequence[str]]) -> list[str]:
    return [item for group in nested for item in group]


def _has_explicit_metrics_flag(raw_argv: Sequence[str]) -> bool:
    for token in raw_argv:
        for flag in _METRICS_ONLY_FLAGS:
            if token == flag or token.startswith(f"{flag}="):
                return True
    return False


def _build_call_config(stage_cfg: Mapping[str, Any]) -> CallProcessingConfig:
    sc_cfg = stage_cfg.get("silver_calls", {})
    if not isinstance(sc_cfg, Mapping):
        return CallProcessingConfig()
    sentinel_tokens = sc_cfg.get("sentinel_tokens")
    valid_rpctypes = sc_cfg.get("valid_rpctypes")
    return CallProcessingConfig(
        timestamp_tolerance_ms=int(sc_cfg.get("timestamp_tolerance_ms", 1000)),
        allow_unambiguous_endpoint_repair=bool(
            sc_cfg.get("allow_unambiguous_endpoint_repair", True)
        ),
        sentinel_tokens=(
            frozenset(str(x) for x in sentinel_tokens)
            if sentinel_tokens is not None
            else DEFAULT_SENTINEL_TOKENS
        ),
        valid_rpctypes=(
            frozenset(str(x) for x in valid_rpctypes)
            if valid_rpctypes is not None
            else VALID_RPCTYPES
        ),
    )


def _run_calls_mode(
    args: argparse.Namespace,
    stage_cfg: Mapping[str, Any],
    flat_inputs: list[str],
    output_dir: Path,
) -> dict[str, Any]:
    call_cfg = _build_call_config(stage_cfg)
    summary = validate_traces_parquet_partitions(
        input_paths=flat_inputs,
        output_dir=output_dir,
        call_config=call_cfg,
        memory_limit=args.memory_limit,
        compression=args.compression,
        dry_run=args.dry_run,
    )
    if args.quality_report_path and not args.dry_run:
        dq_report = build_data_quality_v1_report(
            call_stats=summary["call_stats"],
            trace_stats=summary["trace_stats"],
            service_call_set=summary["service_call_set"],
            scope_note=args.scope_note,
            provenance={
                "stage": STAGE,
                "partition_count": summary["partition_count"],
                "data_source_type": (
                    "full_12h"
                    if "full_12h" in args.scope_note and "pending" not in args.scope_note
                    else "sample"
                ),
            },
        )
        written_path = write_data_quality_v1_report(dq_report, args.quality_report_path)
        summary["quality_report_path"] = str(written_path)
    return summary


def _run_metrics_mode(
    args: argparse.Namespace,
    stage_cfg: dict[str, Any],
    metrics_output_dir: Path,
) -> dict[str, Any]:
    from ie212.silver.metrics import SPECS
    from ie212.silver.pipeline import run_silver_metrics

    datasets = list(SPECS) if args.dataset == "all" else [args.dataset]
    return run_silver_metrics(
        stage_cfg,
        Path(args.bronze_root),
        metrics_output_dir,
        Path(args.report),
        datasets,
        args.namespace,
        args.threads,
        args.target,
    )


def main(argv: Sequence[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    parser = build_parser()
    args = parser.parse_args(raw_argv)

    try:
        stage_cfg = load_config(args.config, dotenv_path=args.dotenv)
        validate_lakehouse_config(stage_cfg)
        project_configs = load_project_configs(args.config_dir, dotenv_path=args.dotenv)
    except (FileNotFoundError, ConfigError, ValueError, yaml.YAMLError) as exc:
        print(f"Configuration error in stage '{STAGE}': {exc}", file=sys.stderr)
        return 1

    fallback_dir = Path(stage_cfg["duckdb"]["parquet_fallback_dir"])
    default_calls_output_dir = fallback_dir / "silver"
    calls_output_dir = Path(args.output_dir) if args.output_dir else default_calls_output_dir
    metrics_output_dir = Path(args.output_dir) if args.output_dir else Path("artifacts/t10/silver")

    if args.check_config:
        payload = {
            "stage": STAGE,
            "status": "config_valid",
            "tasks": ["T10", "T13", "T14", "T16"],
            "config_loaded": str(Path(args.config)),
            "project_configs": sorted(project_configs.keys()),
            "parquet_fallback_dir": str(fallback_dir),
            "default_output_dir": str(default_calls_output_dir),
            "check_config": True,
        }
        print(json.dumps(payload, indent=2))
        return 0

    if args.write_synthetic_quality_report and not args.input_dir and not args.input_parquets:
        report = build_synthetic_baseline_data_quality_v1_report()
        report_target = Path(args.quality_report_path or DEFAULT_QUALITY_REPORT_PATH)
        written_path = write_data_quality_v1_report(
            report, report_target, is_synthetic=True
        )
        print(
            json.dumps(
                {
                    "stage": STAGE,
                    "status": "synthetic_quality_report_written",
                    "quality_report_path": str(written_path),
                    "report_version": report["report_version"],
                    "scope_note": report["scope_note"],
                },
                indent=2,
            )
        )
        return 0

    flat_inputs: list[str] = []
    if args.input_dir:
        flat_inputs.append(args.input_dir)
    flat_inputs.extend(_flatten(args.input_parquets))
    has_calls_input = bool(flat_inputs)
    has_metrics_flag = _has_explicit_metrics_flag(raw_argv)

    if args.mode == "auto":
        if has_calls_input and has_metrics_flag:
            mode = "all"
        elif has_calls_input:
            mode = "calls"
        elif has_metrics_flag:
            mode = "metrics"
        else:
            print(
                "Error: provide --input-dir or --input-parquet "
                "(or pass --mode metrics / --bronze-root / --check-config / --write-synthetic-quality-report).",
                file=sys.stderr,
            )
            return 2
    else:
        mode = args.mode

    if mode in ("calls", "all") and not has_calls_input:
        print(
            "Error: provide --input-dir or --input-parquet for Silver calls mode.",
            file=sys.stderr,
        )
        return 2

    try:
        if mode == "calls":
            calls_summary = _run_calls_mode(args, stage_cfg, flat_inputs, calls_output_dir)
            print(json.dumps({"stage": STAGE, "mode": "calls", **calls_summary}, indent=2))
            return 0
        if mode == "metrics":
            metrics_summary = _run_metrics_mode(args, stage_cfg, metrics_output_dir)
            print(json.dumps({"stage": STAGE, "mode": "metrics", **metrics_summary}, indent=2))
            return 0
        # mode == "all"
        metrics_summary = _run_metrics_mode(args, stage_cfg, metrics_output_dir)
        calls_summary = _run_calls_mode(args, stage_cfg, flat_inputs, calls_output_dir)
        print(
            json.dumps(
                {
                    "stage": STAGE,
                    "mode": "all",
                    "status": "completed",
                    "metrics": metrics_summary,
                    "calls": calls_summary,
                },
                indent=2,
            )
        )
        return 0
    except Exception as exc:
        secrets = collect_runtime_secrets(lakehouse_cfg=stage_cfg, dotenv_path=args.dotenv)
        sanitized = sanitize_secret_text(str(exc), secrets)
        print(f"Silver transformation failed ({type(exc).__name__}): {sanitized}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
