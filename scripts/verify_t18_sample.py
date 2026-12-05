"""After verify_t13_sample.py, check every directed Gold edge against Silver."""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Sequence
import json
from pathlib import Path

import pyarrow.parquet as pq

from ie212.gold.sql_pipeline import run_gold_sql_pipeline

DEFAULT_WORK_DIR = Path("artifacts/t13_replay")
DEFAULT_REPORT = Path("reports/data_quality/t18_edge_sample.json")


def _describe_silver_source(work_dir: Path, silver_dir: Path) -> str:
    if not silver_dir.is_absolute():
        return silver_dir.as_posix()
    try:
        return silver_dir.resolve().relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        return f"{work_dir.name}/{silver_dir.name}"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify directed Gold edge weights against Silver T13 replay."
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=DEFAULT_WORK_DIR,
        help="Replay directory produced by verify_t13_sample.py.",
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
    root = args.work_dir
    silver = root / "silver"
    gold = root / "gold"
    paths = sorted((silver / "calls_canonical").rglob("*.parquet"))
    if not paths:
        raise FileNotFoundError("Run scripts/verify_t13_sample.py first")
    expected: Counter[tuple[str, str, str]] = Counter()
    excluded = 0
    for path in paths:
        calls = pq.ParquetFile(path).read(columns=["um", "dm", "rpctype"])
        for caller, callee, protocol in zip(*(column.to_pylist() for column in calls.columns)):
            if caller is None or callee is None:
                excluded += 1
            else:
                expected[caller, callee, protocol] += 1
    run_gold_sql_pipeline(
        silver_dir=silver,
        bronze_dir=None,
        output_dir=gold,
        features_cfg={},
        memory_limit="384MB",
        threads=1,
    )
    edges = pq.read_table(gold / "service_edges.parquet").to_pylist()
    actual = {}
    for row in edges:
        caller, callee, protocol = row["caller_service"], row["callee_service"], row["rpctype"]
        key = caller, callee, protocol
        if key in actual or row["is_self_loop"] != (caller == callee):
            raise ValueError(f"Duplicate or incorrectly classified edge: {key}")
        if row["is_stateful_callee"] != (protocol in {"db", "mc"}):
            raise ValueError(f"Stateful flag mismatch: {key}")
        actual[key] = row["observed_call_count"]
    if actual != expected or not actual:
        raise ValueError("Directed edge keys or weights differ from Silver")

    input_cohort = (
        "reports/data_quality/t13_trace_sample.json"
        if root == DEFAULT_WORK_DIR
        else _describe_silver_source(root, silver)
    )
    report = {
        "input_cohort": input_cohort,
        "verified_directed_protocol_edges": len(actual),
        "known_endpoint_calls": sum(expected.values()),
        "excluded_missing_endpoint_calls": excluded,
        "self_loop_calls": sum(n for (u, v, _), n in expected.items() if u == v),
        "stateful_callee_calls": sum(n for (_, _, p), n in expected.items() if p in {"db", "mc"}),
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf-8"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
