"""Verify Silver against complete traces in a fixed Bronze shard.

Run from the repo root: python scripts/verify_t13_sample.py
Local replay inputs and Silver outputs live under artifacts/t13_replay.
"""

import argparse
from collections import Counter
from collections.abc import Sequence
import json
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from ie212.silver.calls import VALID_RPCTYPES
from ie212.silver.traces import validate_traces_parquet_partitions


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Verify Silver against 512 complete traces in CASPER partition -10.")
    parser.add_argument(
        "--shard",
        type=Path,
        default=Path("artifacts/full12h/bronze/dataset=casper_mscallgraph/source_file_stem=partition_id_-10"),
        help="Path to Bronze CASPER partition -10 Parquet shard.",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=Path("artifacts/t13_replay"),
        help="Temporary replay directory for T13 sample outputs.",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=Path("reports/data_quality/t13_trace_sample.json"),
        help="Output JSON report path.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    shard = args.shard
    root = args.work_dir
    root.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(config={"threads": 1, "memory_limit": "384MB"}) as db:
        sample = db.execute("""
            WITH observations AS (SELECT * FROM read_parquet(?)),
            selected AS (SELECT DISTINCT traceid FROM observations
                         WHERE traceid IS NOT NULL ORDER BY traceid LIMIT 512)
            SELECT o.* FROM observations o JOIN selected USING (traceid)
            ORDER BY source_row_offset
        """, [str(shard / "*.parquet")]).to_arrow_table()
    input_path = root / "observations.parquet"
    pq.write_table(sample, input_path, compression="zstd")
    result = validate_traces_parquet_partitions(input_path, root / "silver")
    expected = Counter(zip(sample["source_file"].to_pylist(), sample["source_row_offset"].to_pylist()))
    observed = Counter()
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
    report = {
        "scope": "first 512 distinct trace IDs sorted lexically in CASPER partition -10",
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
