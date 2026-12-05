"""Verify Silver against complete traces in a fixed Bronze shard.

Run from the repo root: python scripts/verify_t13_sample.py
Local replay inputs and Silver outputs live under artifacts/t13_replay.
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Sequence
import json
from pathlib import Path
import shutil

import duckdb
import pyarrow.parquet as pq

from ie212.silver.calls import VALID_RPCTYPES
from ie212.silver.traces import validate_traces_parquet_partitions

DEFAULT_SHARD = Path(
    "artifacts/full12h/bronze/dataset=casper_mscallgraph/source_file_stem=partition_id_-10"
)
DEFAULT_WORK_DIR = Path("artifacts/t13_replay")
DEFAULT_REPORT = Path("reports/data_quality/t13_trace_sample.json")


def _describe_shard(shard: Path) -> str:
    if not shard.is_absolute():
        return shard.as_posix()
    try:
        return shard.resolve().relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        if shard.parent.name and shard.parent != shard:
            return f"{shard.parent.name}/{shard.name}"
        return shard.name


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify Silver against 512 complete traces in CASPER partition -10."
    )
    parser.add_argument(
        "--shard",
        type=Path,
        default=DEFAULT_SHARD,
        help="Path to Bronze CASPER partition -10 Parquet shard.",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=DEFAULT_WORK_DIR,
        help="Temporary replay directory for T13 sample outputs.",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=DEFAULT_REPORT,
        help="Output JSON report path.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    shard = args.shard
    root = args.work_dir
    root.mkdir(parents=True, exist_ok=True)
    duck_tmp = root / ".duckdb_tmp"
    duck_tmp.mkdir(parents=True, exist_ok=True)
    db = duckdb.connect(config={"threads": 1, "memory_limit": "384MB"})
    try:
        safe_tmp = duck_tmp.resolve().as_posix().replace("'", "''")
        db.execute(f"SET temp_directory = '{safe_tmp}'")
        sample = db.sql(
            """
            WITH observations AS (SELECT * FROM read_parquet(?)),
            selected AS (
                SELECT DISTINCT traceid FROM observations
                WHERE traceid IS NOT NULL
                  AND TRIM(CAST(traceid AS VARCHAR)) NOT IN ('', '(?)', 'NAN', 'NULL')
                ORDER BY traceid LIMIT 512
            )
            SELECT o.* FROM observations o JOIN selected USING (traceid)
            ORDER BY source_row_offset
            """,
            params=[(shard / "*.parquet").as_posix()],
        ).to_arrow_table()
    finally:
        try:
            db.close()
        finally:
            shutil.rmtree(duck_tmp, ignore_errors=True)

    input_path = root / "observations.parquet"
    pq.write_table(sample, input_path, compression="zstd")
    result = validate_traces_parquet_partitions(input_path, root / "silver")
    expected = Counter(
        zip(sample["source_file"].to_pylist(), sample["source_row_offset"].to_pylist())
    )
    observed: Counter[tuple[str, int]] = Counter()
    for name in ("calls_canonical", "calls_ambiguous"):
        for path in sorted((root / "silver" / name).rglob("*.parquet")):
            for refs in pq.ParquetFile(path).read(columns=["source_refs"])["source_refs"].to_pylist():
                observed.update((r["source_file"], r["source_row_offset"]) for r in refs)
    protocols = Counter(sample["rpctype"].to_pylist())
    if set(protocols) != VALID_RPCTYPES or len(expected) != len(sample) or observed != expected:
        raise ValueError("Silver lineage or six-protocol coverage check failed")
    trace_count = len(set(sample["traceid"].to_pylist()))
    if trace_count != 512 or result["trace_stats"]["total_trace_count"] != trace_count:
        raise ValueError("Trace count mismatch")

    scope_label = (
        "first 512 distinct trace IDs sorted lexically in CASPER partition -10"
        if shard == DEFAULT_SHARD
        else f"first 512 distinct trace IDs sorted lexically in {_describe_shard(shard)}"
    )
    report = {
        "scope": scope_label,
        "source_sha256": sorted(set(sample["source_sha256"].to_pylist())),
        "trace_count": trace_count,
        "rows_by_protocol": dict(sorted(protocols.items())),
        "verified_source_references": len(observed),
        "call_stats": result["call_stats"],
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
