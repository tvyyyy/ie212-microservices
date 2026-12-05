"""Unified CLI entrypoint for Silver transformations (T10 metrics & T13/T14/T16 calls/traces)."""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping, Sequence
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
from typing import Any

import duckdb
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
    compute_join_coverage,
    write_data_quality_v1_report,
)
from ie212.silver.calls import (
    DEFAULT_SENTINEL_TOKENS,
    VALID_RPCTYPES,
    CallProcessingConfig,
)
from ie212.silver.traces import validate_traces_parquet_partitions
from ie212.smoke_test import (
    collect_runtime_secrets,
    detect_java_major_version,
    sanitize_secret_text,
)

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
        "--bronze-dir",
        default=None,
        help="Unified Bronze directory containing dataset=oss_* and/or dataset=casper_mscallgraph partitions.",
    )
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
        help="Silver output directory (default: <duckdb.parquet_fallback_dir>/silver).",
    )
    parser.add_argument(
        "--shuffle-partitions",
        type=int,
        default=None,
        help="Override spark.sql.shuffle.partitions for T10 Silver metrics (e.g., 160 for 12h).",
    )
    parser.add_argument(
        "--local-snapshot",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Export local Parquet snapshots alongside Iceberg tables in T10 metrics mode (default: True).",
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


def _resolve_parquet_files(candidates: Sequence[Path]) -> list[str]:
    for cand in candidates:
        files: list[Path] = []
        if cand.is_file() and cand.suffix.lower() == ".parquet":
            files = [cand]
        elif cand.is_dir():
            files = sorted(f for f in cand.rglob("*.parquet") if f.is_file())
        if files:
            return [f.resolve().as_posix() for f in files]
    return []


def _create_duckdb_temp_dir(fallback_dir: Path | None = None) -> Path:
    env_raw = (os.environ.get("TMPDIR") or os.environ.get("SPARK_LOCAL_DIRS") or "").strip()
    if env_raw:
        first_env = env_raw.split(",")[0].strip()
        if first_env:
            try:
                base = Path(first_env)
                base.mkdir(parents=True, exist_ok=True)
                return Path(tempfile.mkdtemp(prefix="ie212_duckdb_", dir=str(base)))
            except OSError:
                pass
    if fallback_dir is not None:
        try:
            fallback_dir.mkdir(parents=True, exist_ok=True)
            return Path(tempfile.mkdtemp(prefix=".duckdb_tmp_", dir=str(fallback_dir)))
        except OSError:
            pass
    return Path(tempfile.mkdtemp(prefix="ie212_duckdb_"))


def _collect_silver_metric_context(
    output_dir: Path,
    bronze_root: Path | None,
    metrics_summary: Mapping[str, Any] | None,
    service_call_set: Iterable[str],
    memory_limit: str = "2GB",
) -> tuple[set[str], dict[str, dict[str, Any]]]:
    candidates: list[Path] = [
        output_dir / "ms_rt_qps",
        output_dir / "ms_resource_minute",
        output_dir / "ms_resource",
    ]
    if bronze_root is not None and bronze_root.exists():
        candidates.extend(
            [
                bronze_root / "dataset=oss_msrtqps",
                bronze_root / "dataset=oss_msresource",
            ]
        )

    metric_services: set[str] = set()
    parquet_files = _resolve_parquet_files(candidates)
    if parquet_files:
        lit = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in parquet_files) + "]"
        duck_tmp = _create_duckdb_temp_dir(output_dir)
        con = duckdb.connect(":memory:")
        try:
            safe_limit = str(memory_limit or "2GB").replace("'", "")
            safe_tmp = duck_tmp.resolve().as_posix().replace("'", "''")
            con.execute(f"SET memory_limit = '{safe_limit}'")
            con.execute("SET threads = 2")
            con.execute(f"SET temp_directory = '{safe_tmp}'")
            rows = con.execute(
                f"""
                SELECT DISTINCT TRIM(CAST(msname AS VARCHAR))
                FROM read_parquet({lit}, union_by_name=true)
                WHERE msname IS NOT NULL
                  AND TRIM(CAST(msname AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL', 'null', 'None')
                """
            ).fetchall()
            metric_services = {str(r[0]) for r in rows if r and r[0] is not None}
        finally:
            try:
                con.close()
            finally:
                shutil.rmtree(duck_tmp, ignore_errors=True)

    call_svcs = {
        str(s).strip()
        for s in service_call_set
        if s is not None and str(s).strip() != ""
    }
    join_coverages: dict[str, dict[str, Any]] = {}
    if call_svcs and metric_services:
        join_coverages["call_vs_metric_services"] = compute_join_coverage(
            left_keys=call_svcs,
            right_keys=metric_services,
            joined_row_count=len(call_svcs & metric_services),
            left_row_count=len(call_svcs),
        )

    if metrics_summary is not None:
        jv = metrics_summary.get("join_validation")
        if isinstance(jv, Mapping):
            m_keys = int(jv.get("metric_container_minutes", 0) or 0)
            r_keys = int(jv.get("resource_minutes", 0) or 0)
            mr_matched = int(jv.get("resource_matched_keys", 0) or 0)
            mr_joined = int(jv.get("metric_resource_left_join_rows", m_keys) or 0)
            join_coverages["metric_to_resource_container_minute"] = {
                "left_unique_keys": m_keys,
                "right_unique_keys": r_keys,
                "matched_unique_keys": mr_matched,
                "left_key_coverage": (mr_matched / m_keys) if m_keys > 0 else 0.0,
                "right_key_coverage": (mr_matched / r_keys) if r_keys > 0 else 0.0,
                "left_row_count": m_keys,
                "joined_row_count": mr_joined,
                "row_multiplication_factor": (mr_joined / m_keys) if m_keys > 0 else 0.0,
            }

            host_matched = int(jv.get("host_matched_rows", 0) or 0)
            rn_joined = int(jv.get("resource_host_left_join_rows", r_keys) or 0)
            join_coverages["resource_to_node_minute"] = {
                "left_unique_keys": r_keys,
                "right_unique_keys": host_matched,
                "matched_unique_keys": host_matched,
                "left_key_coverage": (host_matched / r_keys) if r_keys > 0 else 0.0,
                "right_key_coverage": 1.0 if host_matched > 0 else 0.0,
                "left_row_count": r_keys,
                "joined_row_count": rn_joined,
                "row_multiplication_factor": (rn_joined / r_keys) if r_keys > 0 else 0.0,
            }

    return metric_services, join_coverages


def _run_calls_mode(
    args: argparse.Namespace,
    stage_cfg: Mapping[str, Any],
    flat_inputs: list[str],
    output_dir: Path,
    *,
    metrics_summary: Mapping[str, Any] | None = None,
    bronze_root: Path | None = None,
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
        metric_services, join_coverages = _collect_silver_metric_context(
            output_dir=output_dir,
            bronze_root=bronze_root,
            metrics_summary=metrics_summary,
            service_call_set=summary["service_call_set"],
            memory_limit=args.memory_limit,
        )
        dq_report = build_data_quality_v1_report(
            call_stats=summary["call_stats"],
            trace_stats=summary["trace_stats"],
            service_call_set=summary["service_call_set"],
            service_metric_set=sorted(metric_services),
            join_coverages=join_coverages,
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
    bronze_root: Path | None = None,
) -> dict[str, Any]:
    from ie212.silver.metrics import SPECS
    from ie212.silver.pipeline import run_silver_metrics

    datasets = list(SPECS) if args.dataset == "all" else [args.dataset]
    resolved_bronze_root = bronze_root if bronze_root is not None else Path(args.bronze_root)
    return run_silver_metrics(
        stage_cfg,
        resolved_bronze_root,
        metrics_output_dir,
        Path(args.report),
        datasets,
        args.namespace,
        args.threads,
        args.target,
        shuffle_partitions=args.shuffle_partitions,
        export_local_parquet=args.local_snapshot,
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
    metrics_output_dir = Path(args.output_dir) if args.output_dir else default_calls_output_dir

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
    effective_bronze_root = Path(args.bronze_root)
    has_explicit_bronze_root = any(
        tok == "--bronze-root" or tok.startswith("--bronze-root=") for tok in raw_argv
    )
    has_metrics_flag = _has_explicit_metrics_flag(raw_argv)

    if args.bronze_dir:
        bdir = Path(args.bronze_dir)
        has_oss_dirs = any(
            (bdir / f"dataset={ds}").is_dir()
            for ds in ("oss_node", "oss_msresource", "oss_msrtqps")
        )
        has_casper_dirs = any(
            (bdir / sub).is_dir()
            for sub in ("dataset=casper_mscallgraph", "dataset=ms_call_graph", "calls_canonical")
        ) or (not has_oss_dirs and bdir.is_dir() and any(bdir.rglob("*.parquet")))
        if has_oss_dirs and not has_explicit_bronze_root:
            effective_bronze_root = bdir
        if has_casper_dirs and not flat_inputs:
            flat_inputs.append(str(bdir))
        if has_oss_dirs and args.mode == "auto":
            java_major = detect_java_major_version()
            if (java_major is not None and java_major >= 17) or not bool(flat_inputs):
                has_metrics_flag = True
            else:
                print(
                    f"Note: Java {java_major} < 17 detected; auto mode skipping Spark T10 metrics and running Silver calls only.",
                    file=sys.stderr,
                )

    has_calls_input = bool(flat_inputs)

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
                "(or pass --mode metrics / --bronze-root / --bronze-dir / --check-config / --write-synthetic-quality-report).",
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

    explicit_metrics_bronze_root = (
        effective_bronze_root if (args.bronze_dir or has_explicit_bronze_root) else None
    )
    try:
        if mode == "calls":
            calls_summary = _run_calls_mode(
                args,
                stage_cfg,
                flat_inputs,
                calls_output_dir,
                bronze_root=explicit_metrics_bronze_root,
            )
            print(json.dumps({"stage": STAGE, "mode": "calls", **calls_summary}, indent=2))
            return 0
        if mode == "metrics":
            metrics_summary = _run_metrics_mode(
                args, stage_cfg, metrics_output_dir, bronze_root=effective_bronze_root
            )
            print(json.dumps({"stage": STAGE, "mode": "metrics", **metrics_summary}, indent=2))
            return 0
        # mode == "all"
        metrics_summary = _run_metrics_mode(
            args, stage_cfg, metrics_output_dir, bronze_root=effective_bronze_root
        )
        calls_summary = _run_calls_mode(
            args,
            stage_cfg,
            flat_inputs,
            calls_output_dir,
            metrics_summary=metrics_summary,
            bronze_root=effective_bronze_root,
        )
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
