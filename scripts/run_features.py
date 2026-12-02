"""CLI entrypoint for the RQ2 causal feature engineering stage (A, A_id, B, B_dynamic, C)."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path
import sys

import yaml

from ie212.config import ConfigError, load_config, load_project_configs, validate_features_config
from ie212.features.builder import build_feature_sets_from_gold

STAGE = "features"
DEFAULT_CONFIG = "configs/features.yaml"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="IE212 RQ2 causal feature engineering CLI (A, A_id, B, B_dynamic, C).",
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
        "--gold-dir",
        "--input-dir",
        dest="gold_dir",
        default=None,
        help="Gold directory containing service_minute.parquet and split_boundaries.json.",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Output directory for features_table.parquet and feature_manifest.json.",
    )
    parser.add_argument(
        "--graph-mode",
        choices=("expanding", "static_warmup"),
        default="expanding",
        help="Causal graph snapshot mode for Sets B and B_dynamic (default: expanding).",
    )
    parser.add_argument(
        "--memory-limit",
        default=None,
        help="DuckDB memory_limit override (default: from configs/lakehouse.yaml).",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=2,
        help="DuckDB worker threads (default: 2).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Discover Gold inputs and report planned feature groups without writing.",
    )
    return parser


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

    lh_duckdb = project_configs.get("lakehouse", {}).get("duckdb", {})
    fallback_dir = Path(lh_duckdb.get("parquet_fallback_dir", "artifacts"))
    gold_dir = Path(args.gold_dir) if args.gold_dir else (fallback_dir / "gold")
    output_dir = Path(args.output_dir) if args.output_dir else (fallback_dir / "features")

    if args.check_config:
        payload = {
            "stage": STAGE,
            "status": "config_valid",
            "config_loaded": str(Path(args.config)),
            "project_configs": sorted(project_configs.keys()),
            "default_gold_dir": str(gold_dir),
            "default_output_dir": str(output_dir),
            "check_config": True,
        }
        print(json.dumps(payload, indent=2))
        return 0

    memory_limit = str(args.memory_limit or lh_duckdb.get("memory_limit", "2GB"))
    try:
        summary = build_feature_sets_from_gold(
            gold_dir=gold_dir,
            output_dir=output_dir,
            features_cfg=stage_cfg,
            graph_mode=args.graph_mode,
            memory_limit=memory_limit,
            threads=args.threads,
            dry_run=args.dry_run,
        )
    except (FileNotFoundError, ValueError, OSError) as exc:
        print(f"Feature engineering failed: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
