"""Unit tests for RQ3 isolated subprocess benchmarks, equivalence verification, and RSS polling."""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from ie212.benchmarks import detect_java_major_version, run_benchmark_suite, sample_process_tree_rss_mb
from ie212.benchmarks.runner import _render_rq3_figures
from ie212.benchmarks.workloads import execute_workload, materialize_nested_subsets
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

    sum_df = pd.read_csv(summary["artifacts"]["summary_csv"], keep_default_na=False)
    assert "spill_mb" in sum_df.columns
    assert set(sum_df["spill_mb"]) == {"NA"}


def test_materialize_nested_subsets_preserves_metric_blocks_and_chronology(tmp_path: Path) -> None:
    # Deliberately order all RT rows before all MCR rows, and reverse Node timestamps
    qps_rows = []
    res_rows = []
    node_rows = []
    for metric in ("providerRPC_RT", "providerRPC_MCR"):
        for m in range(4):
            qps_rows.append(
                {
                    "msname": "svc_a",
                    "msinstanceid": "a_1",
                    "timestamp": m * MINUTE_MS,
                    "metric": metric,
                    "value": 10.0 + m if metric == "providerRPC_RT" else 20.0 + m,
                }
            )
    for m in reversed(range(4)):
        node_rows.append({"nodeid": "n1", "timestamp": m * MINUTE_MS, "node_cpu_usage": 0.5 + 0.05 * m})
        res_rows.append({"msname": "svc_a", "msinstanceid": "a_1", "nodeid": "n1", "timestamp": m * MINUTE_MS, "instance_cpu_usage": 0.2})

    qps_p = tmp_path / "ms_rt_qps.parquet"
    res_p = tmp_path / "ms_resource.parquet"
    node_p = tmp_path / "node.parquet"
    pq.write_table(pa.Table.from_pylist(qps_rows), qps_p)
    pq.write_table(pa.Table.from_pylist(res_rows), res_p)
    pq.write_table(pa.Table.from_pylist(node_rows), node_p)

    subsets = materialize_nested_subsets(
        {"ms_rt_qps": [qps_p.as_posix()], "ms_resource": [res_p.as_posix()], "node": [node_p.as_posix()]},
        subsets_dir=tmp_path / "subs",
        fractions=[0.5, 1.0],
    )
    sub_50 = subsets[0.5]
    qps_50 = pd.read_parquet(sub_50["ms_rt_qps"][0])
    assert set(qps_50["metric"]) == {"providerRPC_RT", "providerRPC_MCR"}
    assert sorted(qps_50["timestamp"].unique()) == [0, MINUTE_MS]
    # Both DuckDB and Pandas produce identical joined counts on the synchronized 50% window
    import duckdb

    con = duckdb.connect(":memory:")
    try:
        d_res = execute_workload(engine="duckdb", workload="join_metrics_resources_host", handle=con, inputs=sub_50)
        p_res = execute_workload(engine="pandas", workload="join_metrics_resources_host", handle=None, inputs=sub_50)
        assert d_res["row_count"] == p_res["row_count"] == 2
        assert d_res["checksum"] == p_res["checksum"]
    finally:
        con.close()


def test_rq3_per_workload_figure_rendering_handles_oom_without_bias(tmp_path: Path) -> None:
    size_results = [
        {"workload": "aggregate_metrics", "engine": "duckdb", "fraction": 0.5, "status": "ok", "t_exec_median_sec": 1.0, "peak_rss_mb": 100.0},
        {"workload": "aggregate_metrics", "engine": "pandas", "fraction": 0.5, "status": "ok", "t_exec_median_sec": 4.0, "peak_rss_mb": 2000.0},
        {"workload": "aggregate_metrics", "engine": "duckdb", "fraction": 1.0, "status": "ok", "t_exec_median_sec": 2.0, "peak_rss_mb": 150.0},
        {"workload": "aggregate_metrics", "engine": "pandas", "fraction": 1.0, "status": "oom", "peak_rss_mb": 5600.0},
        {"workload": "aggregate_edges", "engine": "duckdb", "fraction": 0.5, "status": "ok", "t_exec_median_sec": 0.4, "peak_rss_mb": 90.0},
        {"workload": "aggregate_edges", "engine": "pandas", "fraction": 0.5, "status": "ok", "t_exec_median_sec": 0.5, "peak_rss_mb": 180.0},
        {"workload": "aggregate_edges", "engine": "duckdb", "fraction": 1.0, "status": "ok", "t_exec_median_sec": 0.8, "peak_rss_mb": 110.0},
        {"workload": "aggregate_edges", "engine": "pandas", "fraction": 1.0, "status": "ok", "t_exec_median_sec": 1.0, "peak_rss_mb": 300.0},
    ]
    core_results = [
        {"workload": "aggregate_edges", "engine": "duckdb", "cores": 1, "status": "ok", "speedup_vs_min_cores": 1.0},
        {"workload": "aggregate_edges", "engine": "duckdb", "cores": 2, "status": "ok", "speedup_vs_min_cores": 1.8},
    ]
    p_lat, p_rss, p_cs = _render_rq3_figures(
        size_results=size_results,
        core_results=core_results,
        workloads=["aggregate_metrics", "aggregate_edges"],
        cs_workloads=["aggregate_edges"],
        fig_root=tmp_path,
        scope_note="unit_test_oom",
    )
    for p in (p_lat, p_rss, p_cs):
        assert Path(p).is_file() and Path(p).stat().st_size > 0


def test_benchmark_suite_cleans_stale_and_failing_subsets_tmp(
    tmp_path: Path, monkeypatch
) -> None:
    import pytest
    import ie212.benchmarks.runner as runner_mod

    silver, gold, bronze = _write_bench_inputs(tmp_path)
    cfgs = load_project_configs(REPO_ROOT / "configs", dotenv_path=REPO_ROOT / ".env.none", environ={})

    out_dir = tmp_path / "bench_clean"
    stale_dir = out_dir / "_subsets_tmp" / "frac_0500"
    stale_dir.mkdir(parents=True)
    stale_marker = stale_dir / "stale_leftover.parquet"
    stale_marker.write_bytes(b"corrupt_stale_bytes")

    custom_tmp = tmp_path / "custom_tmpdir"
    custom_tmp.mkdir()
    monkeypatch.setenv("TMPDIR", str(custom_tmp))

    summary = run_benchmark_suite(
        silver_dir=silver,
        gold_dir=gold,
        bronze_dir=bronze,
        benchmarks_cfg=cfgs["benchmarks"],
        output_dir=out_dir,
        tables_dir=tmp_path / "tables",
        figures_dir=tmp_path / "figures",
        engines_override=["duckdb"],
        workloads_override=["aggregate_metrics"],
        fractions_override=[0.5, 1.0],
        cores_override=1,
        scaling_cores_override=[1],
        warmup_runs_override=0,
        timed_runs_override=1,
        timeout_seconds_override=30,
        scope_note="unit_test_cleanup",
    )
    assert summary["status"] == "completed"
    assert not (out_dir / "_subsets_tmp").exists()
    assert list(custom_tmp.iterdir()) == []

    # Simulate failure mid-materialization after writing partial _subsets_tmp files
    def _failing_materialize(*_args, subsets_dir, **_kwargs):
        p = Path(subsets_dir) / "frac_0100"
        p.mkdir(parents=True, exist_ok=True)
        (p / "partial.parquet").write_bytes(b"partial")
        raise RuntimeError("simulated disk exhaustion during subset materialization")

    monkeypatch.setattr(runner_mod, "materialize_nested_subsets", _failing_materialize)
    with pytest.raises(RuntimeError, match="simulated disk exhaustion"):
        run_benchmark_suite(
            silver_dir=silver,
            gold_dir=gold,
            bronze_dir=bronze,
            benchmarks_cfg=cfgs["benchmarks"],
            output_dir=out_dir,
            tables_dir=tmp_path / "tables",
            figures_dir=tmp_path / "figures",
            engines_override=["duckdb"],
            workloads_override=["aggregate_metrics"],
            fractions_override=[0.1, 1.0],
            cores_override=1,
            scaling_cores_override=[1],
            warmup_runs_override=0,
            timed_runs_override=1,
            timeout_seconds_override=30,
            scope_note="unit_test_fail_cleanup",
        )
    assert not (out_dir / "_subsets_tmp").exists()
