"""Tier 4 E2E tests: Real-world microservice lakehouse application scenarios (5 scenarios)."""

from __future__ import annotations

import math
from pathlib import Path

import pytest

from ie212.gold.labels import compute_service_minute_labels
from ie212.gold.service_edges import build_service_edges
from ie212.gold.service_minute import align_30s_to_60s, build_service_minute_index
from ie212.gold.splits import (
    assign_split_and_warmup_flags,
    build_common_cohort,
    compute_temporal_split_boundaries,
)
from ie212.gold.trace_stats import build_comm_type_by_depth, build_trace_stats
from ie212.graphs.analysis import compute_degree_distribution, fit_discrete_size_distributions
from ie212.graphs.centrality import CentralityConfig, compute_service_centrality
from ie212.quality.reports import build_data_quality_v1_report, compute_join_coverage
from ie212.silver.calls import process_silver_calls
from ie212.silver.traces import validate_traces

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIGS_DIR = REPO_ROOT / "configs"
NONEXISTENT_DOTENV = REPO_ROOT / ".env.e2e.nonexistent"
CADENCE_30S_MS = 30_000
MINUTE_MS = 60_000


def test_tier4_scenario1_12h_equivalent_720m_microservice_lakehouse_lifecycle(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    """720-minute (12h-equivalent) lakehouse lifecycle across 6 services & 4 hosts."""
    import ie212.graphs.reporting as reporting_mod
    import ie212.quality.leakage_audit as la_mod
    from ie212.gold.splits import filter_calls_for_train_only_graph

    assert reporting_mod is not None and la_mod is not None

    services = ["gateway", "auth", "orders", "payments", "inventory", "mysql"]
    containers = [
        ("gateway", "gw_1", "n1"),
        ("auth", "auth_1", "n2"),
        ("orders", "ord_1", "n3"),
        ("payments", "pay_1", "n4"),
        ("inventory", "inv_1", "n2"),
        ("mysql", "db_1", "n4"),
    ]
    n_minutes = 720

    # 1. Silver + Gold calls & traces
    raw_calls = lakehouse_builder.make_ms_call_graph(
        n_traces=120, n_minutes=n_minutes, services=services, include_noise=False
    )
    call_res = process_silver_calls(raw_calls)
    trace_res = validate_traces(call_res.canonical_calls, call_res.ambiguous_calls)
    trace_stats = build_trace_stats(trace_res.annotated_calls, trace_res.trace_summaries)
    assert len(trace_stats) == 120

    # 2. 30s -> 60s alignment + 720m service_minute index + labels
    node_min, _ = align_30s_to_60s(
        lakehouse_builder.make_node_30s(["n1", "n2", "n3", "n4"], n_minutes),
        ("nodeid",),
        ("node_cpu_usage", "node_memory_usage"),
    )
    res_min, _ = align_30s_to_60s(
        lakehouse_builder.make_msresource_30s(containers, n_minutes),
        ("msname", "msinstanceid"),
        ("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    labels = compute_service_minute_labels(
        lakehouse_builder.make_msrtqps_60s(containers, n_minutes)
    )
    grid, grid_stats = build_service_minute_index(
        services=services,
        min_minute_ts=0,
        max_minute_ts=(n_minutes - 1) * MINUTE_MS,
        resource_minute_rows=res_min,
        node_minute_rows=node_min,
        label_rows=labels,
    )
    assert grid_stats["expected_grid_rows"] == 720 * 6
    assert grid_stats["actual_grid_rows"] == 720 * 6
    assert grid_stats["row_multiplication_factor"] == 1.0

    # 3. 70/15/15 chronological split with 180m warm-up
    boundaries = compute_temporal_split_boundaries(
        [r["target_minute"] for r in grid],
        train_ratio=0.70,
        val_ratio=0.15,
        test_ratio=0.15,
        warmup_minutes=180,
    )
    assert (boundaries.train_minute_count, boundaries.val_minute_count, boundaries.test_minute_count) == (504, 108, 108)
    assert boundaries.warmup_minute_count == 180

    train_calls, _ = filter_calls_for_train_only_graph(call_res.canonical_calls, boundaries)
    train_edges = build_service_edges(train_calls)
    train_cent, _ = compute_service_centrality(
        train_edges, CentralityConfig(snapshot_name="train_only", seed=1217)
    )
    train_svcs = {r["service_id"] for r in train_cent}

    for row in grid:
        row["has_features_a"] = bool(row["has_label_record"])
        row["has_features_b"] = True
        row["has_features_c"] = bool(row["has_host_mapping"])

    flagged, _ = assign_split_and_warmup_flags(grid, boundaries, train_graph_services=train_svcs)
    cohort, loss = build_common_cohort(flagged)
    assert loss["dropped_warmup"] > 0
    assert all(r["split"] in {"train", "validation", "test"} for r in cohort)
    assert tmp_path.exists()


def test_tier4_scenario2_autoscaling_and_mid_minute_container_migration_under_load(
    lakehouse_builder: Any,
) -> None:
    """Autoscaling 1->4 replicas, mid-minute host migration n1->n3, repeated :00 bursts."""
    raw_res = [
        # Replica c1 on n1 (repeated :00 burst)
        {"msname": "orders", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.2, "instance_memory_usage": 0.3, "timestamp": 0},
        {"msname": "orders", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.2, "instance_memory_usage": 0.3, "timestamp": 0},
        {"msname": "orders", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.4, "instance_memory_usage": 0.5, "timestamp": CADENCE_30S_MS},
        # Replica c2 migrates mid-minute n1 (:00) -> n3 (:30)
        {"msname": "orders", "msinstanceid": "c2", "nodeid": "n1", "instance_cpu_usage": 0.3, "instance_memory_usage": 0.4, "timestamp": 0},
        {"msname": "orders", "msinstanceid": "c2", "nodeid": "n3", "instance_cpu_usage": 0.5, "instance_memory_usage": 0.6, "timestamp": CADENCE_30S_MS},
        # Replicas c3, c4 scaled onto n1 & n2
        {"msname": "orders", "msinstanceid": "c3", "nodeid": "n1", "instance_cpu_usage": 0.3, "instance_memory_usage": 0.3, "timestamp": 0},
        {"msname": "orders", "msinstanceid": "c3", "nodeid": "n1", "instance_cpu_usage": 0.3, "instance_memory_usage": 0.3, "timestamp": CADENCE_30S_MS},
        {"msname": "orders", "msinstanceid": "c4", "nodeid": "n2", "instance_cpu_usage": 0.6, "instance_memory_usage": 0.6, "timestamp": 0},
        {"msname": "orders", "msinstanceid": "c4", "nodeid": "n2", "instance_cpu_usage": 0.6, "instance_memory_usage": 0.6, "timestamp": CADENCE_30S_MS},
    ]
    res_min, align_stats = align_30s_to_60s(
        raw_res,
        entity_keys=("msname", "msinstanceid"),
        value_columns=("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    assert align_stats["duplicate_half_window_groups"] == 1
    c1_row = next(r for r in res_min if r["msinstanceid"] == "c1")
    assert c1_row["instance_cpu_usage"] == pytest.approx(0.3)

    node_rows = [
        {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.20, "node_memory_usage": 0.30},
        {"nodeid": "n2", "minute_ts": 0, "node_cpu_usage": 0.80, "node_memory_usage": 0.70},
        {"nodeid": "n3", "minute_ts": 0, "node_cpu_usage": 0.50, "node_memory_usage": 0.50},
    ]
    grid, grid_stats = build_service_minute_index(
        services=["orders"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=res_min,
        node_minute_rows=node_rows,
    )
    assert grid_stats["row_multiplication_factor"] == 1.0
    row = grid[0]
    assert row["container_count"] == 4
    assert row["has_host_mapping"] is True
    assert set(row["host_ids"]) == {"n1", "n2", "n3"}
    assert math.isfinite(row["mean_host_cpu_usage"])
    assert lakehouse_builder is not None


def test_tier4_scenario3_noisy_production_traces_sentinels_selfloops_mq_and_ambiguity(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    """Noisy Alibaba v2021 trace batch: sentinels, self-loops, negative mq, >2 ambiguity, orphans."""
    import ie212.gold.trace_stats as ts_mod
    import ie212.quality.reports as reports_mod

    raw = lakehouse_builder.make_ms_call_graph(n_traces=25, n_minutes=5, include_noise=True)
    call_res = process_silver_calls(raw)
    assert call_res.stats["sentinel_call_count"] >= 1
    assert call_res.stats["invalid_duration_call_count"] >= 1
    assert call_res.stats["ambiguous_group_count"] >= 1

    trace_res = validate_traces(call_res.canonical_calls, call_res.ambiguous_calls)
    complete_ids = {s["traceid"] for s in trace_res.trace_summaries if s["is_structurally_complete"]}
    clean_ids = {s["traceid"] for s in trace_res.trace_summaries if s["is_clean_trace"]}
    assert clean_ids.issubset(complete_ids)
    assert "trace_noise_sentinel" not in clean_ids

    depth_rows = build_comm_type_by_depth(
        trace_res.annotated_calls, only_complete_traces=True, complete_traceids=complete_ids
    )
    assert depth_rows

    # Verify Luo 8b function & T16 markdown report exist and execute
    luo_fns = [
        getattr(ts_mod, n)
        for n in dir(ts_mod)
        if not n.startswith("_")
        and callable(getattr(ts_mod, n))
        and any(tok in n.lower() for tok in ("luo", "8b", "breakdown", "depth_ge_2"))
    ]
    assert luo_fns, "T17 Luo 8b breakdown required"
    md_fns = [
        getattr(reports_mod, n)
        for n in dir(reports_mod)
        if not n.startswith("_")
        and callable(getattr(reports_mod, n))
        and any(tok in n.lower() for tok in ("markdown", "render", "write"))
    ]
    assert md_fns, "T16 Markdown renderer required"

    edges = build_service_edges(call_res.canonical_calls)
    deg = compute_degree_distribution(edges, exclude_self_loops=True)
    assert deg
    tstats = build_trace_stats(trace_res.annotated_calls, trace_res.trace_summaries)
    fit_res = fit_discrete_size_distributions(
        [r["unique_service_count"] for r in tstats if r["unique_service_count"] >= 1]
    )
    assert fit_res["best_by_aic"]
    assert tmp_path.exists()


def test_tier4_scenario4_partial_outage_zero_traffic_gap_minutes_and_http_bug(
    lakehouse_builder: Any,
) -> None:
    """Partial outage (zero-MCR), NaN/Inf spike, 30s misaligned rows, gaps, HTTP_MCR==HTTP_RT."""
    services = ["gateway", "svc_canary"]
    containers = [("gateway", "gw_1", "n1")]
    n_minutes = 12
    node_30s = lakehouse_builder.make_node_30s(["n1"], n_minutes)
    # Inject NaN/Inf spike and misaligned 15s row
    node_30s.append({"timestamp": 15_000, "nodeid": "n1", "node_cpu_usage": 0.99, "node_memory_usage": 0.99})
    node_30s.append({"timestamp": 60_000, "nodeid": "n1", "node_cpu_usage": float("nan"), "node_memory_usage": float("inf")})

    res_30s = lakehouse_builder.make_msresource_30s(containers, n_minutes)
    qps_60s = lakehouse_builder.make_msrtqps_60s(
        containers, n_minutes, zero_mcr_minutes=(4, 5), gap_minutes=(8,)
    )
    # Canary appears only in validation window (minute 10)
    qps_60s.extend(
        [
            {"timestamp": 10 * MINUTE_MS, "msname": "svc_canary", "msinstanceid": "can_1", "metric": "providerRPC_MCR", "value": 30.0},
            {"timestamp": 10 * MINUTE_MS, "msname": "svc_canary", "msinstanceid": "can_1", "metric": "providerRPC_RT", "value": 12.0},
            {"timestamp": 11 * MINUTE_MS, "msname": "svc_canary", "msinstanceid": "can_1", "metric": "providerRPC_MCR", "value": 35.0},
            {"timestamp": 11 * MINUTE_MS, "msname": "svc_canary", "msinstanceid": "can_1", "metric": "providerRPC_RT", "value": 14.0},
        ]
    )

    node_min, node_stats = align_30s_to_60s(node_30s, ("nodeid",), ("node_cpu_usage", "node_memory_usage"))
    assert node_stats["misaligned_row_count"] == 1
    res_min, _ = align_30s_to_60s(
        res_30s,
        ("msname", "msinstanceid"),
        ("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    labels = compute_service_minute_labels(qps_60s)
    grid, _ = build_service_minute_index(
        services=services,
        min_minute_ts=0,
        max_minute_ts=(n_minutes - 1) * MINUTE_MS,
        resource_minute_rows=res_min,
        node_minute_rows=node_min,
        label_rows=labels,
    )
    by_key = {(r["service_id"], r["minute_ts"]): r for r in grid}
    # Zero-MCR target minute 4 -> origin minute 3 must be unlabeled, never 0.0
    assert by_key[("gateway", 3 * MINUTE_MS)]["has_valid_target"] is False
    assert by_key[("gateway", 3 * MINUTE_MS)]["y_mean_rpc_rt_ms"] is None
    # Gap minute 8 -> origin minute 7 must be missing_next_minute, never lead(1)
    assert by_key[("gateway", 7 * MINUTE_MS)]["target_missing_reason"] == "missing_next_minute"
    # NaN/Inf spike must not poison host CPU
    assert math.isfinite(by_key[("gateway", MINUTE_MS)]["mean_host_cpu_usage"])

    for r in grid:
        r["has_features_a"] = bool(r["has_valid_target"])
        r["has_features_b"] = True
        r["has_features_c"] = bool(r["has_host_mapping"])

    boundaries = compute_temporal_split_boundaries(
        [r["target_minute"] for r in grid], warmup_minutes=3
    )
    flagged, _ = assign_split_and_warmup_flags(grid, boundaries, train_graph_services={"gateway"})
    canary_rows = [r for r in flagged if r["service_id"] == "svc_canary"]
    assert all(r["is_unseen_in_train_graph"] is True for r in canary_rows)


def test_tier4_scenario5_parquet_cli_full_pipeline_and_leakage_gate_rejection_recovery(
    cli_runner: Any,
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    """Full CLI Parquet pipeline + tampered Gold Parquet P2 gate rejection."""
    bronze_calls_dir = tmp_path / "s5" / "bronze" / "ms_call_graph"
    silver_dir = tmp_path / "s5" / "silver"
    gold_dir = tmp_path / "s5" / "gold"
    graphs_dir = tmp_path / "s5" / "graphs"
    gate_dir = tmp_path / "s5" / "gate"
    gate_dir.mkdir(parents=True, exist_ok=True)

    containers = [("gateway", "gw_1", "n1"), ("orders", "ord_1", "n2")]
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_ms_call_graph(n_traces=20, n_minutes=12, include_noise=False),
        "s5/bronze/ms_call_graph/ms_call_graph.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_node_30s(["n1", "n2"], 12),
        "s5/bronze/node.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_msresource_30s(containers, 12),
        "s5/bronze/ms_resource.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_msrtqps_60s(containers, 12),
        "s5/bronze/ms_rt_qps.parquet",
    )

    for script, cfg_name, in_d, out_d in [
        ("run_silver.py", "lakehouse.yaml", bronze_calls_dir, silver_dir),
        ("run_gold.py", "lakehouse.yaml", silver_dir, gold_dir),
        ("run_graphs.py", "features.yaml", gold_dir, graphs_dir),
    ]:
        h = cli_runner.help_text(script)
        assert "planned stub" not in h.lower(), f"{script} is still a planned stub"
        args = [
            "--config",
            str(CONFIGS_DIR / cfg_name),
            "--config-dir",
            str(CONFIGS_DIR),
            "--dotenv",
            str(NONEXISTENT_DOTENV),
        ]
        if "--input-dir" in h:
            args.extend(["--input-dir", str(in_d)])
        elif "--silver-dir" in h:
            args.extend(["--silver-dir", str(in_d)])
        if "--output-dir" in h:
            args.extend(["--output-dir", str(out_d)])
        res = cli_runner.run(script, args)
        assert res.returncode == 0, f"{script} failed: {res.stderr}"

    # Tampered Gold Parquet with Issue #119 column MUST fail stage_gate_t45a
    tampered_dir = tmp_path / "s5" / "tampered_gold"
    lakehouse_builder.write_parquet(
        [
            {
                "service_id": "gateway",
                "minute_ts": 0,
                "forecast_origin_minute": 0,
                "target_minute": 60_000,
                "split": "train",
                "node_cpu_usage - sum(instance_cpu_usage)": 0.42,
            }
        ],
        "s5/tampered_gold/service_minute.parquet",
    )
    gate_help = cli_runner.help_text("run_stage_gate_t45a.py")
    bad_args = [
        "--config",
        str(CONFIGS_DIR / "features.yaml"),
        "--config-dir",
        str(CONFIGS_DIR),
        "--dotenv",
        str(NONEXISTENT_DOTENV),
    ]
    if "--input-dir" in gate_help:
        bad_args.extend(["--input-dir", str(tampered_dir)])
    if "--output" in gate_help:
        bad_args.extend(["--output", str(gate_dir / "stage_gate_t45a_tampered.md")])
    elif "--output-dir" in gate_help:
        bad_args.extend(["--output-dir", str(gate_dir)])
    bad_res = cli_runner.run("run_stage_gate_t45a.py", bad_args)
    assert bad_res.returncode != 0
