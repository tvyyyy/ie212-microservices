"""Independent DuckDB verification of exported T10 snapshots and rerun counts."""
from __future__ import annotations
import argparse
from collections.abc import Sequence
import json
from pathlib import Path
import shutil
import duckdb
from ie212.quality.sample_profile import literal, ident, records


def verify(report_path: Path, snapshots: Path, first_run: Path | None = None):
    report = json.loads(report_path.read_text(encoding="utf-8"))
    if report["status"] != "passed":
        raise ValueError("Silver must finish successfully before independent verification")
    spill = snapshots.parent / "verify-spill"
    spill.mkdir(parents=True, exist_ok=True)
    connection: duckdb.DuckDBPyConnection | None = None
    checks = {}
    try:
        connection = duckdb.connect()
        connection.execute("SET memory_limit='1GB'")
        connection.execute("SET threads=2")
        connection.execute(f"SET temp_directory={literal(spill)}")
        for dataset, stats in report["datasets"].items():
            name = {"oss_node":"node", "oss_msresource":"ms_resource", "oss_msrtqps":"ms_rt_qps"}[dataset]
            entities = ["nodeid"] if dataset == "oss_node" else ["msname", "msinstanceid"]
            keys = entities + ["timestamp"] + (["metric"] if dataset == "oss_msrtqps" else [])
            connection.execute(f"CREATE OR REPLACE VIEW native AS SELECT * FROM read_parquet({literal(snapshots / name / '**/*.parquet')},hive_partitioning=false)")
            connection.execute(f"CREATE OR REPLACE VIEW rejected AS SELECT * FROM read_parquet({literal(snapshots / (name + '_quarantine') / '**/*.parquet')},hive_partitioning=false)")
            key_sql = ",".join(ident(k) for k in keys)
            duplicates = connection.execute(f"SELECT count(*) FROM (SELECT {key_sql} FROM native GROUP BY {key_sql} HAVING count(*)>1)").fetchone()[0]
            if duplicates:
                raise AssertionError(f"Duplicate canonical keys in {name}")
            pointers = records(connection, "SELECT ptr.source_file file,ptr.source_sha256 sha256,count(*) pointers,min(ptr.source_row_offset) min_offset,max(ptr.source_row_offset) max_offset,count(DISTINCT ptr.source_row_offset) unique_offsets FROM (SELECT source_lineage FROM native UNION ALL SELECT source_lineage FROM rejected),unnest(source_lineage) t(ptr) GROUP BY 1,2")
            # Support both single-file development snapshots and multi-file 12h cohorts.
            # Distinct integer offsets covering 0..N_file-1 per file prove zero pointer loss or duplication.
            if not stats["sources"] or not pointers:
                raise ValueError("No source pointer lineage found for dataset verification")
            expected_sources = {(s["source_file"], s["source_sha256"]) for s in stats["sources"]}
            observed_sources = {(p["file"], p["sha256"]) for p in pointers}
            if expected_sources != observed_sources:
                raise AssertionError(f"Source file/SHA mismatch for {name}: {expected_sources} vs {observed_sources}")
            total_pointers = 0
            for ptr in pointers:
                assert ptr["pointers"] == ptr["unique_offsets"]
                assert ptr["min_offset"] == 0
                assert ptr["max_offset"] == ptr["unique_offsets"] - 1
                total_pointers += int(ptr["pointers"])
            expected = stats["input_rows"]
            assert total_pointers == expected, f"Total pointers {total_pointers} != input_rows {expected}"
            result = {"canonical_duplicate_keys": duplicates, "source_pointer_coverage": pointers,
                      "all_source_offsets_covered_once": True}
            if dataset != "oss_msrtqps":
                minute_name = name + "_minute"
                connection.execute(f"CREATE OR REPLACE VIEW minute_output AS SELECT * FROM read_parquet({literal(snapshots / minute_name / '**/*.parquet')},hive_partitioning=false)")
                entity_sql = ",".join(ident(c) for c in entities)
                duplicate_minutes = connection.execute(f"SELECT count(*) FROM (SELECT {entity_sql},minute_bucket FROM minute_output GROUP BY {entity_sql},minute_bucket HAVING count(*)>1)").fetchone()[0]
                assert duplicate_minutes == 0
                values = ["node_cpu_usage","node_memory_usage"] if dataset == "oss_node" else ["instance_cpu_usage","instance_memory_usage"]
                averages = ",".join(f"avg({ident(c)}) {ident(c)}" for c in values)
                connection.execute(f"CREATE OR REPLACE VIEW expected_minutes AS SELECT {entity_sql},floor(timestamp/60000)::BIGINT expected_bucket,{averages} FROM native GROUP BY {entity_sql},expected_bucket")
                on = " AND ".join(f"e.{ident(c)}=m.{ident(c)}" for c in entities) + " AND e.expected_bucket=m.minute_bucket"
                mismatch = " OR ".join(f"(e.{ident(c)} IS NULL)<>(m.{ident(c)} IS NULL) OR abs(e.{ident(c)}-m.{ident(c)})>1e-12" for c in values)
                sql = f"SELECT count(*) FROM expected_minutes e FULL OUTER JOIN minute_output m ON {on} WHERE e.expected_bucket IS NULL OR m.minute_bucket IS NULL OR {mismatch}"
                differences = connection.execute(sql).fetchone()[0]
                assert differences == 0
                result.update({"minute_duplicate_keys": duplicate_minutes, "independent_minute_average_mismatches": differences,
                               "average_absolute_tolerance": 1e-12, "average_check_sql": sql})
            checks[dataset] = result
        report["independent_snapshot_verification"] = {"engine": "DuckDB " + duckdb.__version__, "datasets": checks, "status": "passed"}
        if first_run:
            first = json.loads(first_run.read_text(encoding="utf-8"))
            assert first["status"] == "passed"
            def table_counts(r):
                return {t["table"]:t["rows"] for d in r["datasets"].values() for t in d["tables"]}
            assert table_counts(first) == table_counts(report)
            assert first["join_validation"] == report["join_validation"]
            report["rerun_comparison"] = {"iceberg_row_counts_unchanged": True, "join_diagnostics_unchanged": True,
                                          "compared_table_counts": table_counts(report), "no_row_append_observed": True}
        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(json.dumps({"independent_verification": "passed", "datasets": list(checks), "rerun": report.get("rerun_comparison")},indent=2))
    finally:
        try:
            if connection is not None:
                connection.close()
        finally:
            shutil.rmtree(spill, ignore_errors=True)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--report", default="reports/data_quality/t10_silver_acceptance.json")
    p.add_argument(
        "--snapshots",
        "--silver-dir",
        dest="snapshots",
        default="artifacts/t10/silver",
        help="Directory containing exported T10 Silver Parquet snapshots.",
    )
    p.add_argument("--first-run", default=None)
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    verify(
        Path(args.report),
        Path(args.snapshots),
        Path(args.first_run) if args.first_run else None,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
