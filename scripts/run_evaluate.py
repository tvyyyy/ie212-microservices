"""CLI entrypoint for RQ2 forecasting evaluation, statistical ablation tests, and Stage Gate T45b."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path
import sys

import yaml

from ie212.config import ConfigError, load_config, load_project_configs, validate_experiments_config
from ie212.evaluation.metrics import evaluate_rq2_predictions

STAGE = "evaluate"
DEFAULT_CONFIG = "configs/experiments.yaml"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="IE212 RQ2 evaluation, Wilcoxon/Holm/bootstrap ablations, and Stage Gate T45b CLI.",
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
        "--predictions-dir",
        "--input-dir",
        dest="predictions_dir",
        default=None,
        help="Directory containing predictions.parquet and feature_importances.csv.",
    )
    parser.add_argument(
        "--gold-dir",
        default=None,
        help="Optional Gold directory (used for conditional super-service p95 extension).",
    )
    parser.add_argument(
        "--features-dir",
        default=None,
        help="Optional Features directory (used for conditional super-service p95 extension).",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Output directory for rq2_evaluation_summary.json and stage_gate_t45b.md.",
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
        "--gate-report-path",
        default=None,
        help="Optional explicit path for stage_gate_t45b.md.",
    )
    parser.add_argument(
        "--n-bootstrap",
        type=int,
        default=None,
        help="Optional override for moving-block bootstrap resamples (default: from configs/experiments.yaml).",
    )
    parser.add_argument(
        "--scope-note",
        default="synthetic_or_sample_validation",
        help="Provenance scope note stamped on RQ2 outputs.",
    )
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
    predictions_dir = Path(args.predictions_dir) if args.predictions_dir else Path(
        stage_cfg.get("run", {}).get("artifacts_models_dir", str(fallback_dir / "models"))
    )
    output_dir = Path(args.output_dir) if args.output_dir else (fallback_dir / "evaluation")
    tables_dir = (
        Path(args.tables_dir)
        if args.tables_dir
        else (output_dir / "tables" if args.output_dir else Path(stage_cfg.get("run", {}).get("reports_tables_dir", "reports/tables")))
    )
    figures_dir = (
        Path(args.figures_dir)
        if args.figures_dir
        else (output_dir / "figures" if args.output_dir else Path("reports/figures"))
    )
    gold_dir = Path(args.gold_dir) if args.gold_dir else (fallback_dir / "gold")
    features_dir = Path(args.features_dir) if args.features_dir else (fallback_dir / "features")

    if args.check_config:
        payload = {
            "stage": STAGE,
            "status": "config_valid",
            "config_loaded": str(Path(args.config)),
            "project_configs": sorted(project_configs.keys()),
            "default_predictions_dir": str(predictions_dir),
            "default_output_dir": str(output_dir),
            "check_config": True,
        }
        print(json.dumps(payload, indent=2))
        return 0

    try:
        summary = evaluate_rq2_predictions(
            predictions_dir=predictions_dir,
            experiments_cfg=stage_cfg,
            output_dir=output_dir,
            tables_dir=tables_dir,
            figures_dir=figures_dir,
            gold_dir=gold_dir if gold_dir.is_dir() else None,
            features_dir=features_dir if features_dir.is_dir() else None,
            gate_report_path=args.gate_report_path,
            n_bootstrap_override=args.n_bootstrap,
            scope_note=args.scope_note,
        )
    except (FileNotFoundError, ValueError, OSError) as exc:
        print(f"RQ2 evaluation failed: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(summary, indent=2))
    return 0 if summary["stage_gate_t45b"]["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
