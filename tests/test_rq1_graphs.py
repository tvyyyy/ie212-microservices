"""Hand-calculated synthetic fixtures for RQ1 graph analysis & NetworKit centrality (T21, T22, T23)."""

import csv
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from ie212.gold.trace_stats import TRACE_STATS_SCHEMA
from ie212.graphs.analysis import (
    compute_degree_distribution,
    compute_load_concentration,
    compute_rq1_sensitivity_suite,
    fit_discrete_size_distributions,
)
from ie212.graphs.centrality import CentralityConfig, compute_service_centrality
from ie212.graphs.reporting import export_luo_2021_comparison_tables


def test_degree_distribution_and_load_concentration():
    edges = [
        {"caller_service": "gw", "callee_service": "a", "rpctype": "http", "observed_call_count": 90},
        {"caller_service": "gw", "callee_service": "b", "rpctype": "rpc", "observed_call_count": 8},
        {"caller_service": "a", "callee_service": "c", "rpctype": "rpc", "observed_call_count": 2},
        # Self-loop should be excluded by default in degree distribution
        {"caller_service": "a", "callee_service": "a", "rpctype": "userDefined", "observed_call_count": 50},
    ]
    deg_rows = compute_degree_distribution(edges, exclude_self_loops=True)
    by_svc = {r["service_id"]: r for r in deg_rows}
    assert by_svc["gw"]["out_degree"] == 2
    assert by_svc["a"]["in_degree"] == 1
    assert by_svc["a"]["out_degree"] == 1

    conc = compute_load_concentration(
        {"s1": 95.0, "s2": 2.0, "s3": 1.0, "s4": 1.0, "s5": 1.0},
        top_fractions=(0.20,),
    )
    assert conc["service_count"] == 5
    assert conc["top_shares"]["top_20pct"] == 0.95
    assert conc["gini"] > 0.7


def test_networkit_centrality_reproducible_and_excludes_self_loops():
    edges = [
        {"caller_service": "gw", "callee_service": "a", "rpctype": "http", "observed_call_count": 10},
        {"caller_service": "a", "callee_service": "b", "rpctype": "rpc", "observed_call_count": 5},
        {"caller_service": "b", "callee_service": "c", "rpctype": "rpc", "observed_call_count": 5},
        {"caller_service": "c", "callee_service": "a", "rpctype": "rpc", "observed_call_count": 5},
        # Self-loop must not artificially inflate degree or K-core
        {"caller_service": "gw", "callee_service": "gw", "rpctype": "userDefined", "observed_call_count": 100},
    ]
    cfg = CentralityConfig(snapshot_name="full_window", betweenness_n_samples=4, seed=1217)
    rows1, meta1 = compute_service_centrality(edges, cfg)
    rows2, _ = compute_service_centrality(edges, cfg)

    assert rows1 == rows2  # deterministic seed
    assert meta1["node_count"] == 4
    by_svc = {r["service_id"]: r for r in rows1}
    # Triangle a-b-c has K-core 2; leaf gw attached to a has K-core 1
    assert by_svc["a"]["kcore"] == 2
    assert by_svc["b"]["kcore"] == 2
    assert by_svc["c"]["kcore"] == 2
    assert by_svc["gw"]["kcore"] == 1
    assert by_svc["gw"]["out_degree"] == 1


def test_discrete_size_distribution_fitting_runs_and_ranks_models():
    rng = np.random.default_rng(1217)
    # Synthetic heavy-tailed integer trace sizes >= 1
    sizes = np.clip(np.round(rng.lognormal(mean=1.5, sigma=0.8, size=300)), 1, None).astype(int)
    fit_res = fit_discrete_size_distributions(sizes.tolist(), truncate_quantile=0.99)
    assert fit_res["sample_count"] > 200
    model_names = {m["model"] for m in fit_res["models"]}
    assert model_names == {"burr12", "lognormal", "exponential", "discrete_powerlaw"}
    assert fit_res["best_by_aic"] in model_names


def test_rq1_sensitivity_gold_trace_stats_schema_and_hive_partition_convergence(
    tmp_path: Path,
) -> None:
    part1_dir = tmp_path / "trace_stats" / "source_file_stem=partition_id_-1"
    part2_dir = tmp_path / "trace_stats" / "source_file_stem=partition_id_2"
    part1_dir.mkdir(parents=True)
    part2_dir.mkdir(parents=True)

    part1_rows = [
        {
            "traceid": "t1",
            "call_count": 4,
            "unique_service_count": 3,
            "max_depth": 2,
            "self_loop_count": 0,
            "has_self_loop": False,
            "sentinel_call_count": 0,
            "min_timestamp_ms": 0,
            "max_timestamp_ms": 100,
            "root_count": 1,
            "has_multiple_roots": False,
            "has_proxy_root": False,
            "is_structurally_complete": True,
            "is_clean_trace": True,
            "quality_reasons": [],
        },
        {
            "traceid": "t2",
            "call_count": 5,
            "unique_service_count": 4,
            "max_depth": 3,
            "self_loop_count": 0,
            "has_self_loop": False,
            "sentinel_call_count": 1,
            "min_timestamp_ms": 200,
            "max_timestamp_ms": 300,
            "root_count": 1,
            "has_multiple_roots": False,
            "has_proxy_root": False,
            "is_structurally_complete": True,
            "is_clean_trace": False,
            "quality_reasons": ["sentinel_endpoint"],
        },
    ]
    part2_rows = [
        {
            "traceid": "t3",
            "call_count": 2,
            "unique_service_count": 2,
            "max_depth": 1,
            "self_loop_count": 0,
            "has_self_loop": False,
            "sentinel_call_count": 0,
            "min_timestamp_ms": 400,
            "max_timestamp_ms": 500,
            "root_count": 0,
            "has_multiple_roots": False,
            "has_proxy_root": True,
            "is_structurally_complete": False,
            "is_clean_trace": False,
            "quality_reasons": ["missing_root"],
        },
        {
            "traceid": "t4",
            "call_count": 6,
            "unique_service_count": 5,
            "max_depth": 4,
            "self_loop_count": 0,
            "has_self_loop": False,
            "sentinel_call_count": 0,
            "min_timestamp_ms": 600,
            "max_timestamp_ms": 700,
            "root_count": 1,
            "has_multiple_roots": False,
            "has_proxy_root": False,
            "is_structurally_complete": True,
            "is_clean_trace": True,
            "quality_reasons": [],
        },
    ]

    p1_file = part1_dir / "part-00000.parquet"
    p2_file = part2_dir / "part-00000.parquet"
    pq.write_table(pa.Table.from_pylist(part1_rows, schema=TRACE_STATS_SCHEMA), p1_file)
    pq.write_table(pa.Table.from_pylist(part2_rows, schema=TRACE_STATS_SCHEMA), p2_file)

    edges = [
        {"caller_service": "gw", "callee_service": "orders", "rpctype": "rpc", "observed_call_count": 10},
        {"caller_service": "orders", "callee_service": "mysql", "rpctype": "db", "observed_call_count": 10, "is_stateful_callee": True},
    ]
    sens = compute_rq1_sensitivity_suite(
        service_edges=edges,
        trace_stats_paths=[p1_file, p2_file],
        exclude_self_loops=True,
    )

    cohorts = {c["cohort"]: c["trace_count"] for c in sens["trace_completeness_variants"]}
    assert cohorts == {
        "all_traces": 4,
        "structurally_complete": 3,
        "clean_traces": 2,
    }
    pc = sens["partition_convergence"]
    assert pc["available"] is True
    assert pc["total_partitions"] == 2
    assert len(pc["steps"]) == 4

    tables_dir = tmp_path / "tables"
    exported = export_luo_2021_comparison_tables(
        tables_dir=tables_dir,
        sensitivity=sens,
        scope_note="unit_test_gold_schema",
    )
    sens_csv = Path(exported["sensitivity_csv"])
    sens_tex = Path(exported["sensitivity_tex"])
    assert sens_csv.is_file() and sens_tex.is_file()

    with sens_csv.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    dims = {r["dimension"] for r in rows}
    variants = {r["variant"] for r in rows}
    assert {"topology", "trace_completeness", "partition_convergence"}.issubset(dims)
    assert {"all_traces", "structurally_complete", "clean_traces"}.issubset(variants)
    assert {"partitions_25pct", "partitions_50pct", "partitions_75pct", "partitions_100pct"}.issubset(variants)
    assert "Partition conv." in sens_tex.read_text(encoding="utf-8")
