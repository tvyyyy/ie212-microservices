"""Unit tests for RQ3 isolated subprocess benchmarks, equivalence verification, IPC, and spill/RSS polling."""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
import subprocess
import sys

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ie212.benchmarks import (
    RESULT_PREFIX,
    SUPPORTED_WORKLOADS,
    detect_java_major_version,
    run_benchmark_suite,
    sample_process_tree_rss_mb,
    sample_spill_dir_mb,
)
from ie212.benchmarks.runner import (
    _parse_worker_stdout_fallback,
    _render_rq3_figures,
    _run_isolated_worker_cell,
)
from ie212.benchmarks.worker import RESULT_PREFIX as WORKER_RESULT_PREFIX, run_worker
from ie212.benchmarks.workloads import (
    close_engine,
    execute_workload,
    init_engine,
    materialize_nested_subsets,
)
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
            res.append(
                {
                    "msname": s,
                    "msinstanceid": f"{s}_1",
                    "nodeid": "n1",
                    "timestamp": mts,
                    "instance_cpu_usage": 0.25 + 0.01 * m,
                }
            )
            qps.append(
                {
                    "msname": s,
                    "msinstanceid": f"{s}_1",
                    "timestamp": mts,
                    "metric": "providerRPC_MCR",
                    "value": 40.0 + m,
                }
            )
            qps.append(
                {
                    "msname": s,
                    "msinstanceid": f"{s}_1",
                    "timestamp": mts,
                    "metric": "providerRPC_RT",
                    "value": 10.0 + m,
                }
            )
        calls.append(
            {
                "traceid": f"t_{m}",
                "rpcid": "0.1",
                "timestamp_ms": mts + 10,
                "rpctype": "rpc",
                "um": "svc_a",
                "dm": "svc_b",
                "raw_rt_ms": 9.5 + m,
            }
        )

    pq.write_table(pa.Table.from_pylist(calls), silver / "calls_canonical.parquet")
    pq.write_table(pa.Table.from_pylist(qps), bronze / "ms_rt_qps.parquet")
    pq.write_table(pa.Table.from_pylist(res), bronze / "ms_resource.parquet")
    pq.write_table(pa.Table.from_pylist(node), bronze / "node.parquet")
    return silver, gold, bronze


def test_current_process_rss_positive_on_host() -> None:
    rss = sample_process_tree_rss_mb(os.getpid())
    assert rss > 5.0


def test_worker_module_help_emits_zero_runtime_warnings() -> None:
    assert RESULT_PREFIX == WORKER_RESULT_PREFIX == "IE212_BENCH_RESULT:"
    env = dict(os.environ)
    src_dir = str(REPO_ROOT / "src")
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{src_dir}{os.pathsep}{existing}" if existing else src_dir

    proc = subprocess.run(
        [sys.executable, "-W", "always", "-m", "ie212.benchmarks.worker", "--help"],
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0
    assert "--result-json" in proc.stdout
    assert "RuntimeWarning" not in proc.stderr
    assert proc.stderr.strip() == ""


def test_worker_result_json_and_interleaved_noisy_stdout_ipc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    silver, _gold, bronze = _write_bench_inputs(tmp_path)
    inputs_map = {
        "calls_canonical": [(silver / "calls_canonical.parquet").as_posix()],
        "ms_rt_qps": [(bronze / "ms_rt_qps.parquet").as_posix()],
        "ms_resource": [(bronze / "ms_resource.parquet").as_posix()],
        "node": [(bronze / "node.parquet").as_posix()],
    }
    inputs_json = tmp_path / "inputs.json"
    inputs_json.write_text(json.dumps(inputs_map), encoding="utf-8")

    # 1. Direct worker execution writes atomic UTF-8 --result-json
    res_file = tmp_path / "direct_result.json"
    rc = run_worker(
        [
            "--engine",
            "duckdb",
            "--workload",
            "aggregate_edges",
            "--inputs-json",
            str(inputs_json),
            "--cores",
            "1",
            "--memory-limit-gb",
            "1",
            "--warmup-runs",
            "0",
            "--timed-runs",
            "1",
            "--result-json",
            str(res_file),
        ]
    )
    assert rc == 0
    direct_payload = json.loads(res_file.read_text(encoding="utf-8"))
    assert direct_payload["status"] == "ok"
    assert direct_payload["row_count"] == 1

    # 2. Fallback stdout parser handles DuckDB progress-bar bytes interleaved right before RESULT_PREFIX
    noisy_payload = {
        "status": "ok",
        "engine": "duckdb",
        "workload": "aggregate_edges",
        "cores": 2,
        "memory_limit_gb": 4,
        "t_init_sec": 0.05,
        "run_durations_sec": [0.12],
        "t_exec_median_sec": 0.12,
        "t_exec_iqr_sec": 0.0,
        "t_total_median_sec": 0.17,
        "spill_mb": "NA",
        "row_count": 42,
        "checksum": 123.5,
        "secondary_checksum": 456.25,
    }
    noisy_stdout = "\r 99% ▕███████████████████████████████████████████████▍▏ " + RESULT_PREFIX + json.dumps(noisy_payload)
    parsed_fb = _parse_worker_stdout_fallback(noisy_stdout)
    assert parsed_fb is not None
    assert parsed_fb["status"] == "ok"
    assert parsed_fb["row_count"] == 42

    # 3. _run_isolated_worker_cell reads --result-json before cell_tmp_dir cleanup even with corrupted stdout,
    #    falls back to noisy stdout if --result-json is absent, and maps status == "failed" -> "oom_or_failed".
    import ie212.benchmarks.runner as runner_mod

    class _FakePopen:
        mode = "json_file_with_noisy_stdout"

        def __init__(self, cmd: list[str], **_kwargs: object) -> None:
            self.pid = os.getpid()
            self.returncode = 0
            r_idx = cmd.index("--result-json")
            self._res_path = Path(cmd[r_idx + 1])
            self._spill_dir = Path(os.environ.get("IE212_BENCH_SPILL_DIR", ""))

        def poll(self) -> int:
            return 0

        def kill(self) -> None:
            self.returncode = -9

        def communicate(self, timeout: int | None = None) -> tuple[str, str]:
            _ = timeout
            if _FakePopen.mode == "json_file_with_noisy_stdout":
                self._res_path.write_text(json.dumps(noisy_payload), encoding="utf-8")
                # Also write a 2 MiB DuckDB spill file inside the per-cell spill dir before communicating
                spill_f = self._res_path.parent / "spill" / "ie212_duckdb_1" / "duckdb_temp_storage_0.tmp"
                spill_f.parent.mkdir(parents=True, exist_ok=True)
                spill_f.write_bytes(b"x" * (2 * 1024 * 1024))
                return ("100% ▕████▏ corrupted_stdout_without_valid_json", "")
            if _FakePopen.mode == "missing_json_fallback_to_noisy_stdout":
                return (noisy_stdout, "")
            self.returncode = 1
            self._res_path.write_text(
                json.dumps({"status": "failed", "engine": "duckdb", "error": "Out of Memory Error: failed to pin block"}),
                encoding="utf-8",
            )
            return ("", "Out of Memory Error")

    monkeypatch.setattr(runner_mod.subprocess, "Popen", _FakePopen)

    _FakePopen.mode = "json_file_with_noisy_stdout"
    cell_ok = _run_isolated_worker_cell(
        engine="duckdb",
        workload="aggregate_edges",
        fraction=1.0,
        cores=2,
        memory_limit_gb=4,
        warmup_runs=0,
        timed_runs=1,
        timeout_seconds=30,
        inputs_json_path=inputs_json,
        mode="size_scaling",
    )
    assert cell_ok["status"] == "ok"
    assert cell_ok["row_count"] == 42
    assert cell_ok["spill_mb"] == 2.0

    _FakePopen.mode = "missing_json_fallback_to_noisy_stdout"
    cell_fb = _run_isolated_worker_cell(
        engine="duckdb",
        workload="aggregate_edges",
        fraction=1.0,
        cores=2,
        memory_limit_gb=4,
        warmup_runs=0,
        timed_runs=1,
        timeout_seconds=30,
        inputs_json_path=inputs_json,
        mode="size_scaling",
    )
    assert cell_fb["status"] == "ok"
    assert cell_fb["row_count"] == 42
    assert cell_fb["spill_mb"] == 0.0

    _FakePopen.mode = "worker_reported_failed"
    cell_fail = _run_isolated_worker_cell(
        engine="duckdb",
        workload="aggregate_edges",
        fraction=1.0,
        cores=2,
        memory_limit_gb=4,
        warmup_runs=0,
        timed_runs=1,
        timeout_seconds=30,
        inputs_json_path=inputs_json,
        mode="size_scaling",
    )
    assert cell_fail["status"] == "oom_or_failed"
    assert cell_fail["spill_mb"] == "NA"
    assert "Out of Memory Error" in cell_fail["reason"]


def test_sample_spill_dir_mb_duckdb_and_spark_block_filtering(tmp_path: Path) -> None:
    assert sample_spill_dir_mb(tmp_path / "nonexistent", "duckdb") == 0.0
    assert sample_spill_dir_mb(tmp_path / "nonexistent", "spark") == 0.0

    duck_root = tmp_path / "duck_spill" / "ie212_duckdb_sub"
    duck_root.mkdir(parents=True)
    (duck_root / "duckdb_temp_storage_0.tmp").write_bytes(b"a" * (1024 * 1024))
    (duck_root / "duckdb_temp_block_1.block").write_bytes(b"b" * (512 * 1024))
    assert math.isclose(sample_spill_dir_mb(tmp_path / "duck_spill", "duckdb"), 1.5, rel_tol=1e-9)
    assert sample_spill_dir_mb(tmp_path / "duck_spill", "pandas") == 0.0

    spark_root = tmp_path / "spark_spill" / "spark_local" / "blockmgr-99" / "1f"
    spark_root.mkdir(parents=True)
    (spark_root / "temp_local_1111").write_bytes(b"c" * (1024 * 1024))
    (spark_root / "temp_shuffle_2222").write_bytes(b"d" * (2 * 1024 * 1024))
    # Committed normal shuffle output files must NOT be counted as RAM-overflow disk spill
    (spark_root / "shuffle_0_0_0.data").write_bytes(b"e" * (4 * 1024 * 1024))
    (spark_root / "shuffle_0_0_0.index").write_bytes(b"f" * (256 * 1024))
    assert math.isclose(sample_spill_dir_mb(tmp_path / "spark_spill", "spark"), 3.0, rel_tol=1e-9)


def test_three_engine_equivalence_multi_metric_and_provenance_pruning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    qps_rows = []
    res_rows = []
    node_rows = []
    call_rows = []

    for m in range(5):
        mts = m * MINUTE_MS
        for offset in (0, 30_000):
            node_rows.append(
                {
                    "nodeid": " node_1 ",
                    "timestamp": mts + offset,
                    "node_cpu_usage": 0.35 + 0.03 * m + (0.01 if offset else 0.0),
                    "node_memory_usage": 0.60,
                    "source_file": f"Node_{m}.csv",
                    "source_sha256": "a" * 64,
                }
            )
            node_rows.append(
                {
                    "nodeid": "(?)",
                    "timestamp": mts + offset,
                    "node_cpu_usage": 0.99,
                    "node_memory_usage": 0.80,
                    "source_file": "sentinel_node.csv",
                    "source_sha256": "b" * 64,
                }
            )
            for idx, svc in enumerate(("svc_alpha", "svc_beta")):
                res_rows.append(
                    {
                        "msname": f" {svc} " if idx == 0 else svc,
                        "msinstanceid": f"{svc}_inst_{idx}",
                        "nodeid": "node_1",
                        "timestamp": mts + offset,
                        "instance_cpu_usage": 0.15 + 0.02 * m + 0.05 * idx,
                        "instance_memory_usage": 0.45,
                        "source_file": f"MSResource_{m}.csv",
                        "source_sha256": "c" * 64,
                    }
                )

        for idx, svc in enumerate(("svc_alpha", "svc_beta")):
            qps_rows.extend(
                [
                    {
                        "msname": f" {svc} ",
                        "msinstanceid": f"{svc}_c1",
                        "timestamp": mts,
                        "metric": "providerRPC_RT",
                        "value": 12.5 + m + idx,
                        "http_metric_suspect": False,
                        "source_file": "MSRTQps_0.csv",
                        "source_sha256": "d" * 64,
                    },
                    {
                        "msname": svc,
                        "msinstanceid": f" {svc}_c1 ",
                        "timestamp": mts,
                        "metric": "providerRPC_MCR",
                        "value": 50.0 + 5.0 * m + idx,
                        "http_metric_suspect": False,
                        "source_file": "MSRTQps_0.csv",
                        "source_sha256": "d" * 64,
                    },
                    # Extra non-RPC metrics that must be pruned by sargable pushdown
                    {
                        "msname": svc,
                        "msinstanceid": f"{svc}_c1",
                        "timestamp": mts,
                        "metric": "HTTP_RT",
                        "value": 999.0,
                        "http_metric_suspect": False,
                        "source_file": "MSRTQps_0.csv",
                        "source_sha256": "d" * 64,
                    },
                    {
                        "msname": svc,
                        "msinstanceid": f"{svc}_c1",
                        "timestamp": mts,
                        "metric": "DB_MCR",
                        "value": 888.0,
                        "http_metric_suspect": False,
                        "source_file": "MSRTQps_0.csv",
                        "source_sha256": "d" * 64,
                    },
                    # Suspect HTTP row flagged True -> must be excluded even if metric matched
                    {
                        "msname": svc,
                        "msinstanceid": f"{svc}_c2",
                        "timestamp": mts,
                        "metric": "providerRPC_RT",
                        "value": 777.0,
                        "http_metric_suspect": True,
                        "source_file": "MSRTQps_0.csv",
                        "source_sha256": "d" * 64,
                    },
                    {
                        "msname": svc,
                        "msinstanceid": f"{svc}_c2",
                        "timestamp": mts,
                        "metric": "providerRPC_MCR",
                        "value": 777.0,
                        "http_metric_suspect": True,
                        "source_file": "MSRTQps_0.csv",
                        "source_sha256": "d" * 64,
                    },
                ]
            )

        call_rows.extend(
            [
                {
                    "traceid": f"trace_{m}_1",
                    "rpcid": "0.1",
                    "timestamp_ms": mts + 100,
                    "rpctype": "rpc",
                    "um": " svc_alpha ",
                    "dm": "svc_beta",
                    "raw_rt_ms": 14.25 + m,
                    "interface": "/api/v1/order",
                    "source_file": "part_0.csv.gz",
                    "source_sha256": "e" * 64,
                },
                # Negative mq latency -> counted in cnt, clamped to 0.0 in rt_sum
                {
                    "traceid": f"trace_{m}_2",
                    "rpcid": "0.2",
                    "timestamp_ms": mts + 200,
                    "rpctype": "mq",
                    "um": "svc_beta",
                    "dm": "svc_alpha",
                    "raw_rt_ms": -3.5,
                    "interface": "topic_events",
                    "source_file": "part_0.csv.gz",
                    "source_sha256": "e" * 64,
                },
                # Sentinel endpoint -> excluded
                {
                    "traceid": f"trace_{m}_3",
                    "rpcid": "0.3",
                    "timestamp_ms": mts + 300,
                    "rpctype": "http",
                    "um": "(?)",
                    "dm": "svc_alpha",
                    "raw_rt_ms": 50.0,
                    "interface": "/entry",
                    "source_file": "part_0.csv.gz",
                    "source_sha256": "e" * 64,
                },
            ]
        )

    typed_dir = tmp_path / "typed"
    typed_dir.mkdir()
    pq.write_table(pa.Table.from_pylist(qps_rows), typed_dir / "ms_rt_qps.parquet")
    pq.write_table(pa.Table.from_pylist(res_rows), typed_dir / "ms_resource.parquet")
    pq.write_table(pa.Table.from_pylist(node_rows), typed_dir / "node.parquet")
    pq.write_table(pa.Table.from_pylist(call_rows), typed_dir / "calls_canonical.parquet")

    # Also build a VARCHAR-typed schema variant to exercise TRY_CAST fallback parity
    varchar_dir = tmp_path / "varchar_schema"
    varchar_dir.mkdir()
    pq.write_table(
        pa.Table.from_pylist([{k: str(v) for k, v in r.items()} for r in qps_rows]),
        varchar_dir / "ms_rt_qps.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist([{k: str(v) for k, v in r.items()} for r in res_rows]),
        varchar_dir / "ms_resource.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist([{k: str(v) for k, v in r.items()} for r in node_rows]),
        varchar_dir / "node.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist([{k: str(v) for k, v in r.items()} for r in call_rows]),
        varchar_dir / "calls_canonical.parquet",
    )

    spill_dir = tmp_path / "spill_verify"
    spill_dir.mkdir()
    monkeypatch.setenv("IE212_BENCH_SPILL_DIR", str(spill_dir))

    java_major, _ = detect_java_major_version()
    spark_handle = None
    if java_major is None or java_major < 17:
        with pytest.raises(RuntimeError, match="SKIP_JAVA_LT_17:"):
            init_engine("spark", cores=1, memory_limit_gb=1)
    else:
        spark_handle = init_engine("spark", cores=2, memory_limit_gb=2)

    duck_handle = init_engine("duckdb", cores=2, memory_limit_gb=2)
    try:
        # DuckDB temp directory is created inside IE212_BENCH_SPILL_DIR while engine is active
        assert any(p.name.startswith("ie212_duckdb_") for p in spill_dir.iterdir())

        typed_inputs = {
            "ms_rt_qps": [(typed_dir / "ms_rt_qps.parquet").as_posix()],
            "ms_resource": [(typed_dir / "ms_resource.parquet").as_posix()],
            "node": [(typed_dir / "node.parquet").as_posix()],
            "calls_canonical": [(typed_dir / "calls_canonical.parquet").as_posix()],
        }
        varchar_inputs = {
            "ms_rt_qps": [(varchar_dir / "ms_rt_qps.parquet").as_posix()],
            "ms_resource": [(varchar_dir / "ms_resource.parquet").as_posix()],
            "node": [(varchar_dir / "node.parquet").as_posix()],
            "calls_canonical": [(varchar_dir / "calls_canonical.parquet").as_posix()],
        }

        for wl in SUPPORTED_WORKLOADS:
            d_typed = execute_workload(engine="duckdb", workload=wl, handle=duck_handle, inputs=typed_inputs)
            p_typed = execute_workload(engine="pandas", workload=wl, handle=None, inputs=typed_inputs)
            d_str = execute_workload(engine="duckdb", workload=wl, handle=duck_handle, inputs=varchar_inputs)
            p_str = execute_workload(engine="pandas", workload=wl, handle=None, inputs=varchar_inputs)

            assert d_typed["row_count"] > 0
            assert d_typed["row_count"] == p_typed["row_count"] == d_str["row_count"] == p_str["row_count"]
            assert math.isclose(d_typed["checksum"], p_typed["checksum"], rel_tol=1e-9, abs_tol=1e-9)
            assert math.isclose(d_typed["checksum"], d_str["checksum"], rel_tol=1e-9, abs_tol=1e-9)
            assert math.isclose(d_typed["checksum"], p_str["checksum"], rel_tol=1e-9, abs_tol=1e-9)
            assert math.isclose(
                d_typed["secondary_checksum"], p_typed["secondary_checksum"], rel_tol=1e-9, abs_tol=1e-9
            )
            assert math.isclose(
                d_typed["secondary_checksum"], d_str["secondary_checksum"], rel_tol=1e-9, abs_tol=1e-9
            )

            if spark_handle is not None:
                s_typed = execute_workload(engine="spark", workload=wl, handle=spark_handle, inputs=typed_inputs)
                assert s_typed["row_count"] == d_typed["row_count"]
                assert math.isclose(s_typed["checksum"], d_typed["checksum"], rel_tol=1e-9, abs_tol=1e-9)
                assert math.isclose(
                    s_typed["secondary_checksum"], d_typed["secondary_checksum"], rel_tol=1e-9, abs_tol=1e-9
                )
    finally:
        close_engine("duckdb", duck_handle)
        if spark_handle is not None:
            close_engine("spark", spark_handle)

    assert list(spill_dir.iterdir()) == []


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
    assert all(isinstance(r["spill_mb"], (int, float)) and float(r["spill_mb"]) >= 0.0 for r in ok_duck)
    assert all(r["spill_mb"] == "NA" for r in ok_pd)

    spark_cells = [r for r in summary["size_scaling_results"] if r["engine"] == "spark"]
    assert spark_cells
    if java_major is None or java_major < 17:
        assert all(r["status"] == "skipped_java_lt_17" for r in spark_cells)
        assert all(r["spill_mb"] == "NA" for r in spark_cells)
    else:
        assert all(r["status"] == "ok" for r in spark_cells)
        assert all(isinstance(r["spill_mb"], (int, float)) and float(r["spill_mb"]) >= 0.0 for r in spark_cells)

    for p in summary["artifacts"].values():
        assert Path(p).is_file(), f"Missing benchmark artifact {p}"

    sum_df = pd.read_csv(summary["artifacts"]["summary_csv"], keep_default_na=False)
    assert "spill_mb" in sum_df.columns
    duck_ok_spills = sum_df.loc[(sum_df["engine"] == "duckdb") & (sum_df["status"] == "ok"), "spill_mb"]
    assert len(duck_ok_spills) >= 6
    assert all(float(v) >= 0.0 and len(str(v).split(".")[1]) == 2 for v in duck_ok_spills)

    pd_spills = sum_df.loc[sum_df["engine"] == "pandas", "spill_mb"]
    assert set(pd_spills) == {"NA"}
    if java_major is None or java_major < 17:
        spark_spills = sum_df.loc[sum_df["engine"] == "spark", "spill_mb"]
        assert set(spark_spills) == {"NA"}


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
        res_rows.append(
            {
                "msname": "svc_a",
                "msinstanceid": "a_1",
                "nodeid": "n1",
                "timestamp": m * MINUTE_MS,
                "instance_cpu_usage": 0.2,
            }
        )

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
        {
            "workload": "aggregate_metrics",
            "engine": "duckdb",
            "fraction": 0.5,
            "status": "ok",
            "t_exec_median_sec": 1.0,
            "peak_rss_mb": 100.0,
        },
        {
            "workload": "aggregate_metrics",
            "engine": "pandas",
            "fraction": 0.5,
            "status": "ok",
            "t_exec_median_sec": 4.0,
            "peak_rss_mb": 2000.0,
        },
        {
            "workload": "aggregate_metrics",
            "engine": "duckdb",
            "fraction": 1.0,
            "status": "ok",
            "t_exec_median_sec": 2.0,
            "peak_rss_mb": 150.0,
        },
        {
            "workload": "aggregate_metrics",
            "engine": "pandas",
            "fraction": 1.0,
            "status": "oom",
            "peak_rss_mb": 5600.0,
        },
        {
            "workload": "aggregate_edges",
            "engine": "duckdb",
            "fraction": 0.5,
            "status": "ok",
            "t_exec_median_sec": 0.4,
            "peak_rss_mb": 90.0,
        },
        {
            "workload": "aggregate_edges",
            "engine": "pandas",
            "fraction": 0.5,
            "status": "ok",
            "t_exec_median_sec": 0.5,
            "peak_rss_mb": 180.0,
        },
        {
            "workload": "aggregate_edges",
            "engine": "duckdb",
            "fraction": 1.0,
            "status": "ok",
            "t_exec_median_sec": 0.8,
            "peak_rss_mb": 110.0,
        },
        {
            "workload": "aggregate_edges",
            "engine": "pandas",
            "fraction": 1.0,
            "status": "ok",
            "t_exec_median_sec": 1.0,
            "peak_rss_mb": 300.0,
        },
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
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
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
    def _failing_materialize(*_args: object, subsets_dir: str | Path, **_kwargs: object) -> dict[float, dict[str, list[str]]]:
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


def test_adversarial_edge_cases_nullable_bool_negative_ts_nan_icpu_and_spark_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import duckdb
    import ie212.benchmarks.runner as runner_mod

    # 1. Nullable Pandas BooleanDtype (<NA>), invalid strings ("", "0.0", "(?)"), and numeric http_metric_suspect
    qps_bool_df = pd.DataFrame(
        {
            "msname": ["svc_x", "svc_x", "svc_y", "svc_y"],
            "msinstanceid": ["x1", "x1", "y1", "y1"],
            "timestamp": [0, 0, 0, 0],
            "metric": ["providerRPC_RT", "providerRPC_MCR", "providerRPC_RT", "providerRPC_MCR"],
            "value": [15.0, 20.0, 99.0, 30.0],
            "http_metric_suspect": pd.Series([pd.NA, False, True, False], dtype="boolean"),
        }
    )
    qps_bool_p = tmp_path / "qps_nullable_bool.parquet"
    qps_bool_df.to_parquet(qps_bool_p, index=False)

    qps_str_df = qps_bool_df.copy()
    qps_str_df["http_metric_suspect"] = ["(?)", "0.0", "true", ""]
    qps_str_p = tmp_path / "qps_dirty_str.parquet"
    qps_str_df.to_parquet(qps_str_p, index=False)

    qps_flt_df = qps_bool_df.copy()
    qps_flt_df["http_metric_suspect"] = [float("nan"), 0.0, 1.0, 0.0]
    qps_flt_p = tmp_path / "qps_float_susp.parquet"
    qps_flt_df.to_parquet(qps_flt_p, index=False)

    # 2. Negative timestamps (-30000), NaN/Inf/-0.5 instance_cpu_usage, and NULL nodeid vs node named "nan"
    node_p = tmp_path / "node_edge.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"nodeid": "n_real", "timestamp": -30_000, "node_cpu_usage": 0.95},
                {"nodeid": "n_real", "timestamp": 0, "node_cpu_usage": 0.20},
                {"nodeid": "nan", "timestamp": 0, "node_cpu_usage": 0.88},
            ]
        ),
        node_p,
    )
    res_p = tmp_path / "res_edge.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                # Negative timestamp must be dropped identically across all engines
                {"msname": "svc_x", "nodeid": "n_real", "timestamp": -30_000, "instance_cpu_usage": 0.90},
                # Non-finite (NaN / Inf) and negative (-0.5) instance_cpu_usage nullified without dropping row
                {"msname": "svc_x", "nodeid": "n_real", "timestamp": 0, "instance_cpu_usage": float("nan")},
                {"msname": "svc_x", "nodeid": "n_real", "timestamp": 30_000, "instance_cpu_usage": float("inf")},
                # NULL nodeid must NOT falsely match nodeid == "nan"; valid 0.30 CPU contributes to inst_cpu
                {"msname": "svc_x", "nodeid": None, "timestamp": 0, "instance_cpu_usage": 0.30},
                {"msname": "svc_x", "nodeid": None, "timestamp": 30_000, "instance_cpu_usage": -0.50},
            ]
        ),
        res_p,
    )

    # Empty surviving node table case (verifies _empty_node_min emits 0 FutureWarning)
    node_empty_p = tmp_path / "node_all_filtered.parquet"
    pq.write_table(
        pa.Table.from_pylist([{"nodeid": "(?)", "timestamp": -30_000, "node_cpu_usage": -1.0}]),
        node_empty_p,
    )

    con = duckdb.connect(":memory:")
    try:
        for qp in (qps_bool_p, qps_str_p, qps_flt_p):
            in_m = {"ms_rt_qps": [qp.as_posix()]}
            dm = execute_workload(engine="duckdb", workload="aggregate_metrics", handle=con, inputs=in_m)
            pm = execute_workload(engine="pandas", workload="aggregate_metrics", handle=None, inputs=in_m)
            assert dm["row_count"] == pm["row_count"] == 1
            assert math.isclose(dm["checksum"], 15.0, rel_tol=1e-9)
            assert math.isclose(pm["checksum"], 15.0, rel_tol=1e-9)

        for np_path, expected_host in ((node_p, 0.20), (node_empty_p, 0.0)):
            in_j = {
                "ms_rt_qps": [qps_bool_p.as_posix()],
                "ms_resource": [res_p.as_posix()],
                "node": [np_path.as_posix()],
            }
            dj = execute_workload(engine="duckdb", workload="join_metrics_resources_host", handle=con, inputs=in_j)
            pj = execute_workload(engine="pandas", workload="join_metrics_resources_host", handle=None, inputs=in_j)
            assert dj["row_count"] == pj["row_count"] == 1
            # mean_rt_ms (15.0) + inst_cpu (0.30; NaN/Inf/-0.5 nullified) = 15.30
            assert math.isclose(dj["checksum"], 15.30, rel_tol=1e-9)
            assert math.isclose(pj["checksum"], 15.30, rel_tol=1e-9)
            assert math.isclose(dj["secondary_checksum"], expected_host, rel_tol=1e-9)
            assert math.isclose(pj["secondary_checksum"], expected_host, rel_tol=1e-9)
    finally:
        con.close()

    # 3. Subprocess birth environment overrides SPARK_LOCAL_DIRS to spill_root / "spark_local"
    captured_env: dict[str, str] = {}
    inputs_json = tmp_path / "env_check_inputs.json"
    inputs_json.write_text(json.dumps({"ms_rt_qps": [qps_bool_p.as_posix()]}), encoding="utf-8")
    monkeypatch.setenv("SPARK_LOCAL_DIRS", "/spark-tmp-container-default")

    class _EnvInspectPopen:
        def __init__(self, cmd: list[str], *, env: dict[str, str], **_kwargs: object) -> None:
            self.pid = os.getpid()
            self.returncode = 0
            captured_env.update(env)
            res_p_arg = Path(cmd[cmd.index("--result-json") + 1])
            res_p_arg.write_text(
                json.dumps({"status": "skipped_java_lt_17", "engine": "spark", "spill_mb": "NA"}),
                encoding="utf-8",
            )

        def poll(self) -> int:
            return 0

        def kill(self) -> None:
            pass

        def communicate(self, timeout: int | None = None) -> tuple[str, str]:
            _ = timeout
            return ("", "")

    monkeypatch.setattr(runner_mod.subprocess, "Popen", _EnvInspectPopen)
    res_cell = _run_isolated_worker_cell(
        engine="spark",
        workload="aggregate_metrics",
        fraction=1.0,
        cores=2,
        memory_limit_gb=6,
        warmup_runs=0,
        timed_runs=1,
        timeout_seconds=30,
        inputs_json_path=inputs_json,
        mode="size_scaling",
    )
    assert res_cell["status"] == "skipped_java_lt_17"
    assert captured_env["SPARK_LOCAL_DIRS"] == str(Path(captured_env["IE212_BENCH_SPILL_DIR"]) / "spark_local")


def test_pandas_arrow_metric_pushdown_dictionary_empty_shards_and_non_string_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import duckdb

    # Shard 0: plain pa.string() with 0 matching RPC rows (exercises empty filtered shard -> 0 FutureWarning)
    shard0 = tmp_path / "qps_shard0_empty.parquet"
    pq.write_table(
        pa.table(
            {
                "msname": pa.array(["svc_a", "svc_a"], pa.string()),
                "msinstanceid": pa.array(["a1", "a1"], pa.string()),
                "timestamp": pa.array([0, 0], pa.int64()),
                "metric": pa.array(["HTTP_RT", "DB_MCR"], pa.string()),
                "value": pa.array([500.0, 600.0], pa.float64()),
                "http_metric_suspect": pa.array([False, False], pa.bool_()),
            }
        ),
        shard0,
    )

    # Shard 1: pa.dictionary(pa.int32(), pa.string()) including untrimmed string metric (must NOT match)
    shard1 = tmp_path / "qps_shard1_dict.parquet"
    dict_cats = pa.array(["providerRPC_RT", "providerRPC_MCR", "HTTP_MCR", " providerRPC_RT "], pa.string())
    dict_idx = pa.array([0, 1, 2, 3], pa.int32())
    pq.write_table(
        pa.table(
            {
                "msname": pa.array(["svc_a", "svc_a", "svc_a", "svc_b"], pa.string()),
                "msinstanceid": pa.array(["a1", "a1", "a1", "b1"], pa.string()),
                "timestamp": pa.array([0, 0, 0, 0], pa.int64()),
                "metric": pa.DictionaryArray.from_arrays(dict_idx, dict_cats),
                "value": pa.array([12.0, 25.0, 999.0, 888.0], pa.float64()),
                "http_metric_suspect": pa.array([False, False, False, False], pa.bool_()),
            }
        ),
        shard1,
    )

    # Shard 2: pa.large_string() metric column
    shard2 = tmp_path / "qps_shard2_large_str.parquet"
    pq.write_table(
        pa.table(
            {
                "msname": pa.array(["svc_c", "svc_c"], pa.string()),
                "msinstanceid": pa.array(["c1", "c1"], pa.string()),
                "timestamp": pa.array([MINUTE_MS, MINUTE_MS], pa.int64()),
                "metric": pa.array(["providerRPC_RT", "providerRPC_MCR"], pa.large_string()),
                "value": pa.array([20.0, 10.0], pa.float64()),
                "http_metric_suspect": pa.array([False, False], pa.bool_()),
            }
        ),
        shard2,
    )

    # Non-string metric Variant A: pa.binary() (BLOB in DuckDB; must skip Arrow filter and decode/trim identically)
    qps_bin = tmp_path / "qps_binary_metric.parquet"
    pq.write_table(
        pa.table(
            {
                "msname": pa.array(["svc_a", "svc_a", "svc_a"], pa.string()),
                "msinstanceid": pa.array(["a1", "a1", "a1"], pa.string()),
                "timestamp": pa.array([0, 0, 0], pa.int64()),
                "metric": pa.array([b"providerRPC_RT", b" providerRPC_MCR ", b"HTTP_RT"], pa.binary()),
                "value": pa.array([18.5, 40.0, 777.0], pa.float64()),
            }
        ),
        qps_bin,
    )

    # Non-string metric Variant B: pa.int64() (must skip Arrow filter and return 0 rows cleanly)
    qps_int = tmp_path / "qps_int_metric.parquet"
    pq.write_table(
        pa.table(
            {
                "msname": pa.array(["svc_a", "svc_a"], pa.string()),
                "msinstanceid": pa.array(["a1", "a1"], pa.string()),
                "timestamp": pa.array([0, 0], pa.int64()),
                "metric": pa.array([1, 2], pa.int64()),
                "value": pa.array([10.0, 20.0], pa.float64()),
            }
        ),
        qps_int,
    )

    res_p = tmp_path / "res_pushdown.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"msname": "svc_a", "nodeid": "n1", "timestamp": 0, "instance_cpu_usage": 0.25},
                {"msname": "svc_c", "nodeid": "n1", "timestamp": MINUTE_MS, "instance_cpu_usage": 0.50},
            ]
        ),
        res_p,
    )
    node_p = tmp_path / "node_pushdown.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"nodeid": "n1", "timestamp": 0, "node_cpu_usage": 0.40},
                {"nodeid": "n1", "timestamp": MINUTE_MS, "node_cpu_usage": 0.60},
            ]
        ),
        node_p,
    )

    orig_read_parquet = pd.read_parquet
    recorded_calls: list[tuple[str, object]] = []

    def _spy_read_parquet(path: object, *args: object, **kwargs: object) -> pd.DataFrame:
        recorded_calls.append((Path(str(path)).name, kwargs.get("filters")))
        return orig_read_parquet(path, *args, **kwargs)

    monkeypatch.setattr(pd, "read_parquet", _spy_read_parquet)

    con = duckdb.connect(":memory:")
    try:
        # 1. Multi-file scan with empty shard + dictionary(string) + large_string
        multi_inputs = {
            "ms_rt_qps": [shard0.as_posix(), shard1.as_posix(), shard2.as_posix()],
            "ms_resource": [res_p.as_posix()],
            "node": [node_p.as_posix()],
        }
        recorded_calls.clear()
        for wl in ("aggregate_metrics", "join_metrics_resources_host"):
            d_res = execute_workload(engine="duckdb", workload=wl, handle=con, inputs=multi_inputs)
            p_res = execute_workload(engine="pandas", workload=wl, handle=None, inputs=multi_inputs)
            assert d_res["row_count"] == p_res["row_count"] == 2
            assert math.isclose(d_res["checksum"], p_res["checksum"], rel_tol=1e-9, abs_tol=1e-9)
            assert math.isclose(d_res["secondary_checksum"], p_res["secondary_checksum"], rel_tol=1e-9, abs_tol=1e-9)

        qps_filter_calls = [flt for name, flt in recorded_calls if name.startswith("qps_shard")]
        assert len(qps_filter_calls) == 6
        assert all(flt == [("metric", "in", ["providerRPC_RT", "providerRPC_MCR"])] for flt in qps_filter_calls)
        other_filter_calls = [flt for name, flt in recorded_calls if not name.startswith("qps_shard")]
        assert all(flt is None for flt in other_filter_calls)

        # 2. Multi-file scan where ALL shards filter down to 0 rows
        all_empty_inputs = {"ms_rt_qps": [shard0.as_posix(), shard0.as_posix()]}
        d_empty = execute_workload(engine="duckdb", workload="aggregate_metrics", handle=con, inputs=all_empty_inputs)
        p_empty = execute_workload(engine="pandas", workload="aggregate_metrics", handle=None, inputs=all_empty_inputs)
        assert d_empty["row_count"] == p_empty["row_count"] == 0
        assert d_empty["checksum"] == p_empty["checksum"] == 0.0

        # 3. Non-string metric fallback (pa.binary and pa.int64) skips Arrow filters and matches DuckDB checksums
        for non_str_p, expected_rows, expected_chk in ((qps_bin, 1, 18.5), (qps_int, 0, 0.0)):
            recorded_calls.clear()
            ns_inputs = {
                "ms_rt_qps": [non_str_p.as_posix()],
                "ms_resource": [res_p.as_posix()],
                "node": [node_p.as_posix()],
            }
            d_ns = execute_workload(engine="duckdb", workload="aggregate_metrics", handle=con, inputs=ns_inputs)
            p_ns = execute_workload(engine="pandas", workload="aggregate_metrics", handle=None, inputs=ns_inputs)
            assert d_ns["row_count"] == p_ns["row_count"] == expected_rows
            assert math.isclose(d_ns["checksum"], expected_chk, rel_tol=1e-9, abs_tol=1e-9)
            assert math.isclose(p_ns["checksum"], expected_chk, rel_tol=1e-9, abs_tol=1e-9)
            assert recorded_calls == [(non_str_p.name, None)]
    finally:
        con.close()


def test_core_scaling_speedup_none_when_min_cores_fails_and_exact_when_ok(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import copy
    import ie212.benchmarks.runner as runner_mod

    silver, gold, bronze = _write_bench_inputs(tmp_path)
    cfgs = load_project_configs(REPO_ROOT / "configs", dotenv_path=REPO_ROOT / ".env.none", environ={})
    bench_cfg = copy.deepcopy(cfgs["benchmarks"])
    bench_cfg["core_scaling"]["respect_physical_host_core_limit"] = False

    def _fake_worker_cell(
        *,
        engine: str,
        workload: str,
        fraction: float,
        cores: int,
        memory_limit_gb: int,
        warmup_runs: int,
        timed_runs: int,
        timeout_seconds: int,
        inputs_json_path: Path,
        mode: str,
    ) -> dict[str, object]:
        _ = (warmup_runs, timed_runs, timeout_seconds, inputs_json_path)
        base = {
            "mode": mode,
            "engine": engine,
            "workload": workload,
            "fraction": float(fraction),
            "cores": int(cores),
            "memory_limit_gb": int(memory_limit_gb),
            "peak_rss_mb": 250.0,
            "spill_mb": 0.0,
        }
        if mode == "core_scaling" and engine == "duckdb" and cores == 1:
            return {**base, "status": "timeout", "spill_mb": "NA", "reason": "Exceeded 7200s"}
        if mode == "core_scaling" and engine == "spark" and cores == 4:
            return {**base, "status": "oom", "spill_mb": "NA", "reason": "Exceeded memory"}
        t_exec = {1: 40.0, 2: 20.0, 4: 10.0, 8: 8.0}.get(int(cores), 10.0)
        return {
            **base,
            "status": "ok",
            "t_init_sec": 0.1,
            "run_durations_sec": [t_exec],
            "t_exec_median_sec": t_exec,
            "t_exec_iqr_sec": 0.0,
            "t_total_median_sec": 0.1 + t_exec,
            "row_count": 10,
            "checksum": 100.0,
            "secondary_checksum": 50.0,
        }

    monkeypatch.setattr(runner_mod, "_run_isolated_worker_cell", _fake_worker_cell)

    summary = run_benchmark_suite(
        silver_dir=silver,
        gold_dir=gold,
        bronze_dir=bronze,
        benchmarks_cfg=bench_cfg,
        output_dir=tmp_path / "cs_out",
        tables_dir=tmp_path / "cs_tables",
        figures_dir=tmp_path / "cs_figures",
        engines_override=["duckdb", "spark"],
        workloads_override=["aggregate_edges"],
        fractions_override=[1.0],
        scaling_cores_override=[1, 2, 4, 8],
        warmup_runs_override=0,
        timed_runs_override=1,
        scope_note="unit_test_core_scaling_speedup",
    )

    duck_cs = {int(r["cores"]): r for r in summary["core_scaling_results"] if r["engine"] == "duckdb"}
    assert duck_cs[1]["status"] == "timeout"
    assert duck_cs[1]["speedup_vs_min_cores"] is None
    for c in (2, 4, 8):
        assert duck_cs[c]["status"] == "ok"
        assert duck_cs[c]["speedup_vs_min_cores"] is None

    spark_cs = {int(r["cores"]): r for r in summary["core_scaling_results"] if r["engine"] == "spark"}
    assert spark_cs[1]["speedup_vs_min_cores"] == 1.0
    assert spark_cs[2]["speedup_vs_min_cores"] == 2.0
    assert spark_cs[4]["status"] == "oom"
    assert spark_cs[4]["speedup_vs_min_cores"] is None
    assert spark_cs[8]["speedup_vs_min_cores"] == 5.0

    sum_df = pd.read_csv(summary["artifacts"]["summary_csv"], keep_default_na=False)
    cs_df = sum_df.loc[sum_df["mode"] == "core_scaling"]
    duck_speedups = list(cs_df.loc[cs_df["engine"] == "duckdb"].sort_values("cores")["speedup"])
    assert duck_speedups == ["", "", "", ""]
    spark_speedups = list(cs_df.loc[cs_df["engine"] == "spark"].sort_values("cores")["speedup"])
    assert spark_speedups == ["1.000", "2.000", "", "5.000"]


def test_benchmarks_yaml_timeout_seconds_is_7200() -> None:
    cfgs = load_project_configs(REPO_ROOT / "configs", dotenv_path=REPO_ROOT / ".env.none", environ={})
    assert cfgs["benchmarks"]["execution_policy"]["timeout_seconds"] == 7200
