"""Compare production Gold SQL labels to the Python reference on audited T10 telemetry."""

import argparse
from collections import Counter
from collections.abc import Sequence
import json
from math import isclose
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow.parquet as pq

from ie212.gold.labels import compute_service_minute_labels
from ie212.gold.sql_pipeline import run_gold_sql_pipeline


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Verify production Gold SQL labels against Python reference on T10 telemetry.")
    parser.add_argument(
        "--silver-source",
        type=Path,
        default=Path("artifacts/t10/silver"),
        help="T10 Silver telemetry directory.",
    )
    parser.add_argument(
        "--work-parent",
        type=Path,
        default=Path("artifacts"),
        help="Parent directory for temporary verification artifacts.",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=Path("reports/data_quality/t19_label_sample.json"),
        help="Output JSON report path.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    source = args.silver_source
    args.work_parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=str(args.work_parent)) as work:
        root = Path(work)
        silver = root / "silver"
        silver.mkdir()
        with duckdb.connect(config={"threads": 1, "memory_limit": "384MB"}) as db:
            metrics = db.read_parquet(str(source / "ms_rt_qps/*.parquet"))
            metrics.create_view("metrics")
            db.sql("""CREATE TEMP TABLE cohort AS SELECT DISTINCT msname FROM metrics
                      WHERE metric = 'providerRPC_MCR' ORDER BY msname LIMIT 24""")
            metrics = db.sql("""SELECT msname, msinstanceid, timestamp, metric, value, http_metric_suspect
                                FROM metrics SEMI JOIN cohort USING (msname)""")
            metric_path = silver / "metrics_minute"
            metric_path.mkdir()
            metrics.write_parquet(str(metric_path / "part.parquet"))
            resources = db.read_parquet(str(source / "ms_resource_minute/*.parquet"))
            resources.create_view("resources")
            res = db.sql("SELECT * EXCLUDE (source_lineage) FROM resources SEMI JOIN cohort USING (msname)")
            (silver / "ms_resource_minute").mkdir()
            res.write_parquet(str(silver / "ms_resource_minute/part.parquet"))
            nodes = db.read_parquet(str(source / "node_minute/*.parquet"))
            nodes.create_view("nodes")
            db.sql("""SELECT * EXCLUDE (source_lineage) FROM nodes WHERE nodeid IN
                      (SELECT nodeid FROM resources SEMI JOIN cohort USING (msname))""").write_parquet(
                str(silver / "node.parquet"))
        run_gold_sql_pipeline(silver_dir=silver, bronze_dir=None, output_dir=root / "gold",
                              features_cfg={}, threads=1, memory_limit="384MB", min_container_coverage=0.8)
        expected = compute_service_minute_labels(pq.read_table(metric_path).to_pylist(), min_container_coverage=0.8)
        key = lambda r: (r["service_id"], r["forecast_origin_minute"])
        actual = pq.read_table(root / "gold/labels.parquet").to_pylist()
        by_key = {key(r): r for r in actual}
        if len(actual) != len(expected) or set(by_key) != {key(r) for r in expected} or not expected:
            raise ValueError("Gold and reference service-minute keys differ or cohort is empty")
        reasons = Counter()
        for reference in expected:
            row = by_key[key(reference)]
            for field in ("target_minute", "label_status", "has_valid_target", "target_missing_reason",
                          "mean_rt_ms", "y_mean_rpc_rt_ms", "container_coverage_ratio", "total_provider_rpc_mcr"):
                value = reference[field]
                matches = (row[field] is not None and isclose(row[field], value, rel_tol=1e-10, abs_tol=1e-10)
                           if isinstance(value, float) else row[field] == value)
                if not matches:
                    raise ValueError(f"Label mismatch for {key(row)}, {field}: {row[field]} vs {value}")
            reasons[row["target_missing_reason"] or "valid"] += 1
        report = {"input": "t10_20261125T190326Z", "selection": "first 24 lexical service IDs with providerRPC_MCR",
                  "services": len({r["service_id"] for r in expected}), "min_container_coverage": 0.8,
                  "verified_service_minutes": len(expected), "target_outcomes": dict(sorted(reasons.items()))}
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
