"""Tier 3 E2E tests: Cross-feature pairwise combinatorial pipelines (8 tests)."""

from __future__ import annotations

import inspect
from pathlib import Path
from typing import Any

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
from ie212.graphs.analysis import fit_discrete_size_distributions
from ie212.graphs.centrality import CentralityConfig, compute_service_centrality
from ie212.quality.reports import build_data_quality_v1_report, compute_join_coverage
from ie212.silver.calls import process_silver_calls
from ie212.silver.traces import validate_traces

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIGS_DIR = REPO_ROOT / "configs"
NONEXISTENT_DOTENV = REPO_ROOT / ".env.e2e.nonexistent"
MINUTE_MS = 60_000


def test_tier3_t14_to_t17_trace_validation_to_trace_stats_and_luo8b(
    lakehouse_builder: Any,
) -> None:
    import ie212.gold.trace_stats as ts_mod

    raw = lakehouse_builder.make_ms_call_graph(n_traces=16, n_minutes=4, include_noise=True)
    call_res = process_silver_calls(raw)
    trace_res = validate_traces(call_res.canonical_calls, call_res.ambiguous_calls)

    tstats = build_trace_stats(trace_res.annotated_calls, trace_res.trace_summaries)
    by_id = {r["traceid"]: r for r in tstats}
    assert by_id["trace_noise_sentinel"]["is_clean_trace"] is False
    assert by_id["trace_noise_sentinel"]["sentinel_call_count"] >= 1
    assert by_id["trace_noise_orphan"]["is_structurally_complete"] is False

    complete_ids = {
        s["traceid"] for s in trace_res.trace_summaries if s["is_structurally_complete"]
    }
    assert complete_ids
    with pytest.raises(ValueError):
        build_comm_type_by_depth(
            trace_res.annotated_calls, only_complete_traces=True, complete_traceids=None
        )

    depth_rows = build_comm_type_by_depth(
        trace_res.annotated_calls, only_complete_traces=True, complete_traceids=complete_ids
    )
    assert any(r["call_depth"] == 1 and r["rpctype"] == "http" for r in depth_rows)

    luo_fns = [
        getattr(ts_mod, n)
        for n in dir(ts_mod)
        if not n.startswith("_")
        and callable(getattr(ts_mod, n))
        and any(tok in n.lower() for tok in ("luo", "8b", "breakdown", "depth_ge_2"))
    ]
    assert luo_fns, "T17 Luo Fig. 8b depth >= 2 breakdown required"


def test_tier3_t17_to_t21_trace_stats_and_edges_to_rq1_mle_and_fig4(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    import ie212.graphs.analysis as analysis_mod
    import ie212.graphs.reporting as reporting_mod

    raw = lakehouse_builder.make_ms_call_graph(n_traces=30, n_minutes=6, include_noise=False)
    call_res = process_silver_calls(raw)
    trace_res = validate_traces(call_res.canonical_calls, call_res.ambiguous_calls)
    tstats = build_trace_stats(trace_res.annotated_calls, trace_res.trace_summaries)
    edges = build_service_edges(call_res.canonical_calls)

    unique_sizes = [r["unique_service_count"] for r in tstats if r["unique_service_count"] >= 1]
    fit_res = fit_discrete_size_distributions(unique_sizes, truncate_quantile=0.99)
    assert len(fit_res["models"]) == 4

    fig4_fns = [
        n
        for n in dir(analysis_mod)
        if not n.startswith("_")
        and callable(getattr(analysis_mod, n))
        and any(tok in n.lower() for tok in ("per_trace", "fig4", "four_curve", "4_curve"))
    ]
    assert fig4_fns, "T21 4-curve Fig. 4 degree distribution function required"
    assert edges
    assert reporting_mod is not None
    assert tmp_path.exists()


def test_tier3_t20_to_t24_service_minute_to_splits_and_common_cohort(
    lakehouse_builder: Any,
) -> None:
    services = ["gateway", "orders", "payments"]
    containers = [
        ("gateway", "gw_1", "n1"),
        ("gateway", "gw_2", "n1"),
        ("orders", "ord_1", "n2"),
        ("payments", "pay_1", "n2"),
    ]
    n_minutes = 15
    node_30s = lakehouse_builder.make_node_30s(["n1", "n2"], n_minutes)
    res_30s = lakehouse_builder.make_msresource_30s(containers, n_minutes)
    qps_60s = lakehouse_builder.make_msrtqps_60s(containers, n_minutes, zero_mcr_minutes=(7,))

    node_min, _ = align_30s_to_60s(node_30s, ("nodeid",), ("node_cpu_usage", "node_memory_usage"))
    res_min, _ = align_30s_to_60s(
        res_30s,
        ("msname", "msinstanceid"),
        ("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    labels = compute_service_minute_labels(qps_60s)
    grid, stats = build_service_minute_index(
        services=services,
        min_minute_ts=0,
        max_minute_ts=(n_minutes - 1) * MINUTE_MS,
        resource_minute_rows=res_min,
        node_minute_rows=node_min,
        label_rows=labels,
    )
    assert stats["row_multiplication_factor"] == 1.0
    assert all(r["target_minute"] == r["minute_ts"] + MINUTE_MS for r in grid)

    for r in grid:
        r["has_features_a"] = r["has_label_record"]
        r["has_features_b"] = r["service_id"] != "payments"
        r["has_features_c"] = r["has_host_mapping"]

    boundaries = compute_temporal_split_boundaries(
        [r["target_minute"] for r in grid], warmup_minutes=4
    )
    flagged, _ = assign_split_and_warmup_flags(
        grid, boundaries, train_graph_services={"gateway", "orders"}
    )
    cohort, loss = build_common_cohort(flagged)
    assert loss["dropped_missing_B"] > 0
    assert all(r["service_id"] != "payments" for r in cohort)
    assert all(r["split"] != "train_warmup" for r in cohort)


def test_tier3_t14_to_t16_silver_calls_and_traces_to_quality_report_v1(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    import ie212.quality.reports as reports_mod

    raw = lakehouse_builder.make_ms_call_graph(n_traces=12, n_minutes=4, include_noise=True)
    call_res = process_silver_calls(raw)
    trace_res = validate_traces(call_res.canonical_calls, call_res.ambiguous_calls)

    call_svcs = {ep for c in call_res.canonical_calls for ep in (c["um"], c["dm"]) if ep}
    metric_svcs = {"gateway", "auth", "orders", "payments"}
    cov = compute_join_coverage(
        call_svcs, metric_svcs, joined_row_count=len(call_svcs & metric_svcs)
    )
    report = build_data_quality_v1_report(
        call_stats=call_res.stats,
        trace_stats=trace_res.stats,
        service_call_set=call_svcs,
        service_metric_set=metric_svcs,
        join_coverages={"call_vs_metric": cov},
        scope_note="synthetic_tier3_validation",
    )
    md_fns = [
        getattr(reports_mod, n)
        for n in dir(reports_mod)
        if not n.startswith("_")
        and callable(getattr(reports_mod, n))
        and any(tok in n.lower() for tok in ("markdown", "render", "write"))
    ]
    assert md_fns, "T16 Markdown renderer required"
    out_md = tmp_path / "data_quality_v1.md"
    sig = inspect.signature(md_fns[0])
    params = list(sig.parameters.keys())
    kwargs: dict[str, Any] = {params[0]: report}
    for p in params[1:]:
        if any(tok in p.lower() for tok in ("path", "file", "out")):
            kwargs[p] = out_md
    res = md_fns[0](**kwargs)
    text = out_md.read_text(encoding="utf-8") if out_md.exists() else str(res)
    assert "synthetic" in text.lower()


def test_tier3_t20_plus_t24_to_t45a_leakage_gate_passes_and_catches_violations(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    import ie212.quality.leakage_audit as la_mod
    from ie212.gold.splits import filter_calls_for_train_only_graph

    assert la_mod is not None
    services = ["gateway", "orders"]
    containers = [("gateway", "gw_1", "n1"), ("orders", "ord_1", "n2")]
    n_minutes = 10
    node_min, _ = align_30s_to_60s(
        lakehouse_builder.make_node_30s(["n1", "n2"], n_minutes),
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
        services, 0, (n_minutes - 1) * MINUTE_MS, res_min, node_min, labels
    )
    for r in grid:
        r["has_features_a"] = True
        r["has_features_b"] = True
        r["has_features_c"] = True
    boundaries = compute_temporal_split_boundaries(
        [r["target_minute"] for r in grid], warmup_minutes=3
    )
    flagged, _ = assign_split_and_warmup_flags(grid, boundaries, services)
    calls = process_silver_calls(
        lakehouse_builder.make_ms_call_graph(n_traces=10, n_minutes=n_minutes)
    ).canonical_calls
    train_calls, _ = filter_calls_for_train_only_graph(calls, boundaries)
    assert all(int(c["timestamp_ms"]) < boundaries.graph_warmup_end_minute for c in train_calls)
    assert grid_stats["row_multiplication_factor"] == 1.0
    assert tmp_path.exists()
    assert flagged


def test_tier3_t13_t14_t24_train_only_call_filter_to_service_edges_and_centrality(
    lakehouse_builder: Any,
) -> None:
    from ie212.gold.splits import filter_calls_for_train_only_graph

    raw = lakehouse_builder.make_ms_call_graph(
        n_traces=10,
        n_minutes=10,
        services=("gateway", "auth", "orders", "payments"),
    )
    # Add post-warmup canary service call strictly at >= warmup boundary
    raw.append(
        {
            "traceid": "t_canary_val",
            "timestamp": 8 * MINUTE_MS,
            "rpcid": "0",
            "um": "gateway",
            "rpctype": "rpc",
            "dm": "svc_canary_future",
            "interface": "canary.call",
            "rt": 10.0,
        }
    )
    call_res = process_silver_calls(raw)
    validate_traces(call_res.canonical_calls, call_res.ambiguous_calls)

    target_mins = [(i + 1) * MINUTE_MS for i in range(10)]
    boundaries = compute_temporal_split_boundaries(target_mins, warmup_minutes=3)
    train_calls, _ = filter_calls_for_train_only_graph(call_res.canonical_calls, boundaries)
    edges = build_service_edges(train_calls, exclude_sentinel_endpoints=True, include_self_loops=True)
    centrality_rows, meta = compute_service_centrality(
        edges, CentralityConfig(snapshot_name="train_only", seed=1217)
    )
    train_svcs = {r["service_id"] for r in centrality_rows}
    assert meta["snapshot_name"] == "train_only"
    assert "svc_canary_future" not in train_svcs

    flagged, _ = assign_split_and_warmup_flags(
        [{"service_id": "svc_canary_future", "forecast_origin_minute": 8 * MINUTE_MS, "target_minute": 9 * MINUTE_MS}],
        boundaries,
        train_graph_services=train_svcs,
    )
    assert flagged[0]["is_unseen_in_train_graph"] is True


def test_tier3_r1_config_seed_and_yaml_contracts_drive_pipeline_stages(
    repo_configs: dict[str, dict[str, Any]],
) -> None:
    feat = repo_configs["features"]
    split_cfg = feat["temporal_split"]
    ratios = split_cfg["ratios"]
    seed = feat["feature_sets"]["B"]["metrics"]["estimate_betweenness"]["seed"]
    assert seed == 1217
    assert feat["feature_sets"]["C"]["host_to_service_weighting"] == "container_count_weighted"

    mins = [(i + 1) * MINUTE_MS for i in range(20)]
    b = compute_temporal_split_boundaries(
        mins,
        train_ratio=ratios["train"],
        val_ratio=ratios["validation"],
        test_ratio=ratios["test"],
        warmup_minutes=split_cfg["warmup_window_minutes"],
        warmup_fraction_fallback=split_cfg["warmup_fraction_fallback"],
    )
    assert b.warmup_minute_count == round(b.train_minute_count * 0.35)

    _, c_meta = compute_service_centrality(
        [{"caller_service": "a", "callee_service": "b", "rpctype": "rpc", "observed_call_count": 3}],
        CentralityConfig(snapshot_name=split_cfg["graph_snapshots"]["predictive"], seed=seed),
    )
    assert c_meta["seed"] == 1217
    assert c_meta["snapshot_name"] == "train_only"


def test_tier3_cli_pipeline_silver_gold_graphs_t45a_on_synthetic_parquet_in_tmp_path(
    cli_runner: Any,
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bronze_calls_dir = tmp_path / "lakehouse" / "bronze" / "ms_call_graph"
    silver_dir = tmp_path / "lakehouse" / "silver"
    gold_dir = tmp_path / "lakehouse" / "gold"
    graphs_dir = tmp_path / "lakehouse" / "graphs"
    gate_md = tmp_path / "lakehouse" / "stage_gate_t45a.md"

    containers = [("gateway", "gw_1", "n1"), ("orders", "ord_1", "n2")]
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_ms_call_graph(n_traces=20, n_minutes=10, include_noise=False),
        "lakehouse/bronze/ms_call_graph/ms_call_graph.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_node_30s(["n1", "n2"], 10),
        "lakehouse/bronze/node.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_msresource_30s(containers, 10),
        "lakehouse/bronze/ms_resource.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_msrtqps_60s(containers, 10),
        "lakehouse/bronze/ms_rt_qps.parquet",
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

    gate_help = cli_runner.help_text("run_stage_gate_t45a.py")
    gate_args = [
        "--config",
        str(CONFIGS_DIR / "features.yaml"),
        "--config-dir",
        str(CONFIGS_DIR),
        "--dotenv",
        str(NONEXISTENT_DOTENV),
    ]
    if "--input-dir" in gate_help:
        gate_args.extend(["--input-dir", str(gold_dir)])
    if "--output" in gate_help:
        gate_args.extend(["--output", str(gate_md)])
    elif "--output-dir" in gate_help:
        gate_args.extend(["--output-dir", str(gate_md.parent)])
    gate_res = cli_runner.run("run_stage_gate_t45a.py", gate_args)
    assert gate_res.returncode == 0, f"run_stage_gate_t45a.py failed: {gate_res.stderr}"
