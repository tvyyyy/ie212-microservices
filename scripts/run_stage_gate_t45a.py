"""CLI entrypoint for the P2 anti-leakage stage gate audit (T45a)."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path
import sys
from typing import Any

import duckdb
import yaml

from ie212.config import (
    ConfigError,
    load_config,
    load_project_configs,
    validate_features_config,
)
from ie212.quality.leakage_audit import run_stage_gate_t45a_audit

STAGE = "stage_gate_t45a"
DEFAULT_CONFIG = "configs/features.yaml"
DEFAULT_REPORT_PATH = "reports/data_quality/stage_gate_t45a.md"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="IE212 Stage Gate T45a P2 anti-leakage audit CLI.",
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
        help="Gold directory containing labels/service_minute/calls/split metadata to audit.",
    )
    parser.add_argument(
        "--output",
        "--report-path",
        dest="report_path",
        default=None,
        help=f"Markdown report output path (default: {DEFAULT_REPORT_PATH}).",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Optional directory in which to write stage_gate_t45a.md when --output is omitted.",
    )
    parser.add_argument(
        "--scope-note",
        default="synthetic_or_sample_validation",
        help="Provenance scope note for the T45a audit report.",
    )
    return parser


def _read_parquet_rows(con: duckdb.DuckDBPyConnection, candidates: Sequence[Path]) -> list[dict[str, Any]]:
    for cand in candidates:
        files: list[Path] = []
        if cand.is_file():
            files = [cand]
        elif cand.is_dir():
            files = sorted(cand.rglob("*.parquet"))
        if files:
            posix_files = [f.resolve().as_posix() for f in files]
            tbl = con.read_parquet(posix_files).to_arrow_table()
            return tbl.to_pylist()
    return []


def _load_optional_json(path: Path) -> dict[str, Any] | None:
    if path.is_file():
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return data
    return None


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
        print(f"T45a audit failed: input directory does not exist: {input_dir}", file=sys.stderr)
        return 1

    if not any(input_dir.rglob("*.parquet")):
        print(f"T45a audit failed: no Parquet inputs found in {input_dir}", file=sys.stderr)
        return 1

    if args.report_path:
        report_path = Path(args.report_path)
    elif args.output_dir:
        report_path = Path(args.output_dir) / "stage_gate_t45a.md"
    else:
        report_path = Path(DEFAULT_REPORT_PATH)

    con = duckdb.connect(":memory:")
    try:
        labels = _read_parquet_rows(con, [input_dir / "labels.parquet", input_dir / "labels"])
        service_minute = _read_parquet_rows(
            con,
            [
                input_dir / "service_minute.parquet",
                input_dir / "service_minute_index.parquet",
                input_dir / "service_minute",
            ],
        )
        canonical_calls = _read_parquet_rows(
            con,
            [
                input_dir / "canonical_calls.parquet",
                input_dir / "annotated_calls.parquet",
                input_dir / "calls_canonical",
                input_dir.parent / "silver" / "calls_canonical",
            ],
        )
        train_only_calls = _read_parquet_rows(
            con,
            [input_dir / "train_only_calls.parquet", input_dir / "train_only_calls"],
        )
    finally:
        con.close()

    boundaries = _load_optional_json(input_dir / "split_boundaries.json")
    grid_stats = _load_optional_json(input_dir / "grid_stats.json")

    target_cfg = stage_cfg.get("target", {})
    expected_window_ms = int(target_cfg.get("expected_window_ms", 60_000))
    horizon_minutes = int(target_cfg.get("horizon_minutes", 1))

    result = run_stage_gate_t45a_audit(
        labels=labels,
        service_minute_rows=service_minute,
        grid_stats=grid_stats,
        canonical_calls=canonical_calls,
        train_only_calls=train_only_calls,
        boundaries=boundaries,
        report_path=report_path,
        expected_window_ms=expected_window_ms,
        horizon_minutes=horizon_minutes,
        scope_note=args.scope_note,
    )

    print(json.dumps(result, indent=2))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
