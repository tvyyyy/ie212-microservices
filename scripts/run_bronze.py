"""CLI entrypoint for the idempotent Bronze ingestion stage (T09)."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml

from ie212.config import (
    ConfigError,
    load_config,
    load_project_configs,
    validate_data_config,
    validate_lakehouse_config,
)
from ie212.ingestion.bronze import ingest_bronze
from ie212.ingestion.manifest import DEFAULT_BRONZE_MANIFEST_PATH, validate_manifest_path
from ie212.ingestion.schemas import BronzeError, resolve_oss_archive_urls

STAGE = "bronze"
DEFAULT_CONFIG = "configs/data.yaml"
DEFAULT_LAKEHOUSE_CONFIG = "configs/lakehouse.yaml"
DATASET_CHOICES = (
    "casper_mscallgraph",
    "oss_node",
    "oss_msresource",
    "oss_msrtqps",
    "oss_mscallgraph",
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="IE212 Idempotent Bronze Ingestion Pipeline CLI (T09).",
    )
    parser.add_argument(
        "--config",
        default=DEFAULT_CONFIG,
        help=f"Path to primary data YAML configuration (default: {DEFAULT_CONFIG}).",
    )
    parser.add_argument(
        "--lakehouse-config",
        default=DEFAULT_LAKEHOUSE_CONFIG,
        help=f"Path to lakehouse YAML configuration (default: {DEFAULT_LAKEHOUSE_CONFIG}).",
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
        help="Validate Bronze and project YAML configurations and exit.",
    )
    parser.add_argument(
        "--dataset",
        choices=DATASET_CHOICES,
        help="Target Bronze dataset key from configs/data.yaml.",
    )
    parser.add_argument(
        "--input",
        dest="inputs",
        action="append",
        nargs="+",
        default=[],
        help="Local .csv, .csv.gz, or .tar.gz input file(s) (repeatable).",
    )
    parser.add_argument(
        "--url",
        dest="urls",
        action="append",
        nargs="+",
        default=[],
        help="Remote HTTP/OSS archive URL(s) to stream with resumable Range downloads (repeatable).",
    )
    parser.add_argument(
        "--stream-full-oss",
        action="store_true",
        help="Resolve and stream-convert all archive URLs from configs/data.yaml for enabled OSS datasets (or --dataset).",
    )
    parser.add_argument(
        "--include-local-casper",
        action="store_true",
        help="When used with --stream-full-oss, also ingest local CASPER partition_id=*.csv.gz files into --output-dir.",
    )
    parser.add_argument(
        "--casper-dir",
        default=None,
        help="Directory containing CASPER partition_id=*.csv.gz files for --include-local-casper (default: <paths.raw_dir>/mscallgraph).",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Override Bronze Parquet output directory (default from configs/data.yaml).",
    )
    parser.add_argument(
        "--download-dir",
        default=None,
        help="Optional directory for temporary downloaded archives (default: ephemeral temp dir).",
    )
    parser.add_argument(
        "--manifest-path",
        default=None,
        help=(
            "Path to Bronze JSON manifest (default: <bronze.manifest_dir>/bronze_manifest.json "
            "from configs/data.yaml; refuses protected sample_manifest.json)."
        ),
    )
    parser.add_argument(
        "--compression",
        choices=("zstd", "snappy"),
        default=None,
        help="Parquet compression codec (default from configs/data.yaml: zstd).",
    )
    parser.add_argument(
        "--chunk-rows",
        type=int,
        default=100_000,
        help="Number of CSV rows per streaming chunk (default: 100000).",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        choices=(1, 2),
        default=None,
        help="Bounded low-concurrency worker count (1 or 2).",
    )
    parser.add_argument(
        "--expected-sha256",
        default=None,
        help="Optional expected SHA-256 hex digest for single-input verification.",
    )
    parser.add_argument(
        "--expected-md5",
        default=None,
        help="Optional expected MD5 hex digest for single-input verification.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force re-ingestion and atomic partition overwrite even if checksums match.",
    )
    parser.add_argument(
        "--cleanup-temp-archives",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Delete temporary downloaded .tar.gz/.csv.gz archives after ingestion (default from config).",
    )
    parser.add_argument(
        "--upload-s3",
        action="store_true",
        help="Upload partitioned Bronze Parquet files to MinIO/S3 using lakehouse.yaml.",
    )
    parser.add_argument(
        "--s3-endpoint",
        default=None,
        help="Optional MinIO/S3 endpoint URL override when --upload-s3 is enabled.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate schemas/inputs and report planned Bronze outputs without writing Parquet.",
    )
    return parser


def _flatten(nested: Sequence[Sequence[str]]) -> list[str]:
    return [item for group in nested for item in group]


def _resolve_effective_download_dir(explicit_download_dir: str | None) -> str | None:
    if explicit_download_dir:
        return explicit_download_dir
    spark_local = os.environ.get("SPARK_LOCAL_DIRS", "")
    for raw_entry in spark_local.split(","):
        candidate = raw_entry.strip()
        if candidate and Path(candidate).is_dir():
            return str(Path(candidate) / "bronze_dl")
    return None


def _resolve_manifest_path(manifest_path: str | None, data_cfg: Mapping[str, Any]) -> Path:
    if manifest_path is not None:
        return Path(manifest_path)
    bronze_cfg = data_cfg.get("bronze", {})
    if isinstance(bronze_cfg, Mapping):
        manifest_dir = bronze_cfg.get("manifest_dir")
        if isinstance(manifest_dir, str) and manifest_dir.strip():
            return Path(manifest_dir.strip()) / "bronze_manifest.json"
    return DEFAULT_BRONZE_MANIFEST_PATH


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        data_cfg = load_config(args.config, dotenv_path=args.dotenv)
        validate_data_config(data_cfg)
        lakehouse_cfg = load_config(args.lakehouse_config, dotenv_path=args.dotenv)
        validate_lakehouse_config(lakehouse_cfg)
        project_configs = load_project_configs(args.config_dir, dotenv_path=args.dotenv)
        effective_manifest_path = _resolve_manifest_path(args.manifest_path, data_cfg)
        validate_manifest_path(effective_manifest_path)
    except (FileNotFoundError, ConfigError, ValueError, yaml.YAMLError) as exc:
        print(f"Configuration error in stage '{STAGE}': {exc}", file=sys.stderr)
        return 1

    if args.check_config:
        payload = {
            "stage": STAGE,
            "status": "config_valid",
            "config_loaded": str(Path(args.config)),
            "lakehouse_config_loaded": str(Path(args.lakehouse_config)),
            "project_configs": sorted(project_configs.keys()),
            "datasets": sorted(data_cfg.get("datasets", {}).keys()),
            "manifest_path": str(effective_manifest_path),
            "check_config": True,
        }
        print(json.dumps(payload, indent=2))
        return 0

    effective_download_dir = _resolve_effective_download_dir(args.download_dir)

    if args.stream_full_oss:
        target_datasets = (
            [args.dataset]
            if args.dataset
            else ["oss_node", "oss_msresource", "oss_msrtqps"]
        )
        summaries: dict[str, Any] = {}
        try:
            cleanup_flag = True if args.cleanup_temp_archives is None else args.cleanup_temp_archives
            if args.include_local_casper:
                raw_root = str(data_cfg.get("paths", {}).get("raw_dir", "data/raw"))
                casper_root = Path(args.casper_dir) if args.casper_dir else (Path(raw_root) / "mscallgraph")
                casper_files = sorted(casper_root.glob("partition_id=*.csv.gz"))
                if not casper_files:
                    raise FileNotFoundError(
                        f"No partition_id=*.csv.gz files found in {casper_root} for --include-local-casper"
                    )
                summaries["casper_mscallgraph"] = ingest_bronze(
                    dataset="casper_mscallgraph",
                    input_paths=[str(p) for p in casper_files],
                    urls=[],
                    output_dir=args.output_dir,
                    manifest_path=effective_manifest_path,
                    download_dir=effective_download_dir,
                    data_cfg=data_cfg,
                    lakehouse_cfg=lakehouse_cfg,
                    compression=args.compression,
                    chunk_rows=args.chunk_rows,
                    concurrency=args.concurrency,
                    force=args.force,
                    cleanup_temp_archives=False,
                    upload_s3=args.upload_s3,
                    s3_endpoint=args.s3_endpoint,
                    dry_run=args.dry_run,
                )
            for ds_name in target_datasets:
                ds_urls = resolve_oss_archive_urls(ds_name, data_cfg)
                summaries[ds_name] = ingest_bronze(
                    dataset=ds_name,
                    input_paths=[],
                    urls=ds_urls,
                    output_dir=args.output_dir,
                    manifest_path=effective_manifest_path,
                    download_dir=effective_download_dir,
                    data_cfg=data_cfg,
                    lakehouse_cfg=lakehouse_cfg,
                    compression=args.compression,
                    chunk_rows=args.chunk_rows,
                    concurrency=args.concurrency,
                    force=args.force,
                    cleanup_temp_archives=cleanup_flag,
                    upload_s3=args.upload_s3,
                    s3_endpoint=args.s3_endpoint,
                    dry_run=args.dry_run,
                )
        except (BronzeError, FileNotFoundError, ValueError, OSError) as exc:
            print(f"Bronze full-OSS streaming failed: {exc}", file=sys.stderr)
            return 1
        print(json.dumps({"stage": STAGE, "mode": "stream_full_oss", "datasets": summaries}, indent=2))
        return 0

    if not args.dataset:
        print("Error: --dataset is required unless --check-config or --stream-full-oss is specified.", file=sys.stderr)
        return 2

    flat_inputs = _flatten(args.inputs)
    flat_urls = _flatten(args.urls)
    if not flat_inputs and not flat_urls:
        print(
            "Error: provide at least one --input file or --url (or pass --check-config).",
            file=sys.stderr,
        )
        return 2

    try:
        summary = ingest_bronze(
            dataset=args.dataset,
            input_paths=flat_inputs,
            urls=flat_urls,
            output_dir=args.output_dir,
            manifest_path=effective_manifest_path,
            download_dir=effective_download_dir,
            data_cfg=data_cfg,
            lakehouse_cfg=lakehouse_cfg,
            compression=args.compression,
            chunk_rows=args.chunk_rows,
            concurrency=args.concurrency,
            expected_sha256=args.expected_sha256,
            expected_md5=args.expected_md5,
            force=args.force,
            cleanup_temp_archives=args.cleanup_temp_archives,
            upload_s3=args.upload_s3,
            s3_endpoint=args.s3_endpoint,
            dry_run=args.dry_run,
        )
    except (BronzeError, FileNotFoundError, ValueError, OSError) as exc:
        print(f"Bronze ingestion failed: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
