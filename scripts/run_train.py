"""CLI entrypoint for RQ2 forecasting model training (Baselines, Ridge, Global LightGBM)."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path
import sys

import yaml

from ie212.config import ConfigError, load_config, load_project_configs, validate_experiments_config
from ie212.models.forecasters import train_rq2_models_from_features

STAGE = "train"
DEFAULT_CONFIG = "configs/experiments.yaml"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="IE212 RQ2 forecasting model training CLI (Baselines, Ridge, Global LightGBM).",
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
        "--features-dir",
        "--input-dir",
        dest="features_dir",
        default=None,
        help="Features directory containing features_table.parquet and feature_manifest.json.",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Output directory for predictions.parquet, training_summary.json, and feature_importances.csv.",
    )
    parser.add_argument(
        "--max-trials",
        type=int,
        default=None,
        help="Optional override for LightGBM deterministic HPO trial budget (default: from configs/experiments.yaml).",
    )
    parser.add_argument(
        "--n-jobs",
        type=int,
        default=None,
        help="Optional override for LightGBM thread count.",
    )
    parser.add_argument(
        "--cohort-only",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Train/evaluate strictly on the A/B/C common cohort (default: True).",
    )
    parser.add_argument("--run-id", help="Identifier shared by prediction rows and training_summary.json.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        stage_cfg = load_config(args.config, dotenv_path=args.dotenv)
        validate_experiments_config(stage_cfg)
        project_configs = load_project_configs(args.config_dir, dotenv_path=args.dotenv)
    except (FileNotFoundError, ConfigError, ValueError, yaml.YAMLError) as exc:
        print(f"Configuration error in stage '{STAGE}': {exc}", file=sys.stderr)
        return 1

    lh_duckdb = project_configs.get("lakehouse", {}).get("duckdb", {})
    fallback_dir = Path(lh_duckdb.get("parquet_fallback_dir", "artifacts"))
    features_dir = Path(args.features_dir) if args.features_dir else (fallback_dir / "features")
    output_dir = Path(args.output_dir) if args.output_dir else Path(
        stage_cfg.get("run", {}).get("artifacts_models_dir", str(fallback_dir / "models"))
    )

    if args.check_config:
        payload = {
            "stage": STAGE,
            "status": "config_valid",
            "config_loaded": str(Path(args.config)),
            "project_configs": sorted(project_configs.keys()),
            "default_features_dir": str(features_dir),
            "default_output_dir": str(output_dir),
            "check_config": True,
        }
        print(json.dumps(payload, indent=2))
        return 0

    try:
        summary = train_rq2_models_from_features(
            features_dir=features_dir,
            output_dir=output_dir,
            experiments_cfg=stage_cfg,
            run_id=args.run_id,
            max_trials_override=args.max_trials,
            n_jobs_override=args.n_jobs,
            cohort_only=args.cohort_only,
        )
    except (FileNotFoundError, ValueError, OSError) as exc:
        print(f"Model training failed: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
