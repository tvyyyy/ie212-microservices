"""Unit tests for RQ3 isolated subprocess benchmarks, equivalence verification, and RSS polling."""

from __future__ import annotations

import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ie212.benchmarks import detect_java_major_version, run_benchmark_suite, sample_process_tree_rss_mb
from ie212.config import load_project_configs

MINUTE_MS = 60_000
REPO_ROOT = Path(__file__).resolve().parents[1]


def _write_bench_inputs(root: Path) -> tuple[Path, Path, Path]:
    silver = root / "silver"
    gold = root / "gold"
    bronze = root / "bronze"
    silver.mkdir(parents=True, exist_ok=True)
    gold.mkdir(parents=True, exist_ok=True)
    bronze.mkdir(parents=True, exist_ok=True)

    calls = []
    qps = []
    res = []
    node = []
    for m in range(6):
        mts = m * MINUTE_MS
        node.append({"nodeid": "n1", "timestamp": mts, "node_cpu_usage": 0.40 + 0.02 * m})
        for s in ("svc_a", "svc_b"):
            res.append({"msname": s, "msinstanceid": f"{s}_1", "nodeid": "n1", "timestamp": mts, "instance_cpu_usage": 0.25 + 0.01 * m})
            qps.append({"msname": s, "msinstanceid": f"{s}_1", "timestamp": mts, "metric": "providerRPC_MCR", "value": 40.0 + m})
            qps.append({"msname": s, "msinstanceid": f"{s}_1", "timestamp": mts, "metric": "providerRPC_RT", "value": 10.0 + m})
        calls.append({"traceid": f"t_{m}", "rpcid": "0.1", "timestamp_ms": mts + 10, "rpctype": "rpc", "um": "svc_a", "dm": "svc_b", "raw_rt_ms": 9.5 + m})

    pq.write_table(pa.Table.from_pylist(calls), silver / "calls_canonical.parquet")
    pq.write_table(pa.Table.from_pylist(qps), bronze / "ms_rt_qps.parquet")
    pq.write_table(pa.Table.from_pylist(res), bronze / "ms_resource.parquet")
    pq.write_table(pa.Table.from_pylist(node), bronze / "node.parquet")
    return silver, gold, bronze


def test_current_process_rss_positive_on_host() -> None:
    rss = sample_process_tree_rss_mb(os.getpid())
    assert rss > 5.0


def test_benchmark_suite_equivalence_rss_and_spark_java_guard(tmp_path: Path) -> None:
    silver, gold, bronze = _write_bench_inputs(tmp_path)
    cfgs = load_project_configs(REPO_ROOT / "configs", dotenv_path=REPO_ROOT / ".env.none", environ={})

    java_major, _ = detect_java_major_version()
    out_dir = tmp_path / "bench_out"
    tab_dir = tmp_path / "tables"
    fig_dir = tmp_path / "figures"

    summary = run_benchmark_suite(
        silver_dir=silver,
        gold_dir=gold,
        bronze_dir=bronze,
        benchmarks_cfg=cfgs["benchmarks"],
        output_dir=out_dir,
        tables_dir=tab_dir,
        figures_dir=fig_dir,
        engines_override=["duckdb", "pandas", "spark"],
        fractions_override=[0.5, 1.0],
        cores_override=1,
        scaling_cores_override=[1, 2],
        warmup_runs_override=0,
        timed_runs_override=1,
        timeout_seconds_override=60,
        scope_note="unit_test_synthetic",
    )

    assert summary["equivalence_all_passed"] is True
    assert all(c["passed"] for c in summary["equivalence_checks"])

    ok_duck = [r for r in summary["size_scaling_results"] if r["engine"] == "duckdb" and r["status"] == "ok"]
    ok_pd = [r for r in summary["size_scaling_results"] if r["engine"] == "pandas" and r["status"] == "ok"]
    assert len(ok_duck) == 6
    assert len(ok_pd) == 6
    assert all(r["peak_rss_mb"] > 5.0 for r in (*ok_duck, *ok_pd))

    spark_cells = [r for r in summary["size_scaling_results"] if r["engine"] == "spark"]
    assert spark_cells
    if java_major is None or java_major < 17:
        assert all(r["status"] == "skipped_java_lt_17" for r in spark_cells)
    else:
        assert all(r["status"] == "ok" for r in spark_cells)

    for p in summary["artifacts"].values():
        assert Path(p).is_file(), f"Missing benchmark artifact {p}"
