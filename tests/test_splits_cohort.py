"""Hand-calculated synthetic fixtures for temporal split, warm-up graph, and common cohort (T24)."""

import pytest

from ie212.gold.labels import compute_service_minute_labels
from ie212.gold.service_edges import build_service_edges
from ie212.gold.service_minute import align_30s_to_60s, build_service_minute_index
from ie212.gold.splits import (
    assign_split_and_warmup_flags,
    build_common_cohort,
    compute_temporal_split_boundaries,
    filter_calls_for_train_only_graph,
)
from ie212.graphs.centrality import CentralityConfig, compute_service_centrality
from ie212.silver.calls import process_silver_calls


def test_chronological_split_warmup_and_unseen_flags():
    minutes = [i * 60000 for i in range(1, 21)]  # 20 target minutes -> 14 train, 3 val, 3 test
    bounds = compute_temporal_split_boundaries(
        minutes,
        train_ratio=0.70,
        val_ratio=0.15,
        test_ratio=0.15,
        warmup_minutes=5,
    )
    assert bounds.train_minute_count == 14
    assert bounds.val_minute_count == 3
    assert bounds.test_minute_count == 3
    assert bounds.warmup_minute_count == 5
    assert bounds.graph_warmup_end_minute == 5 * 60000
    assert bounds.train_end_minute == 14 * 60000
    assert bounds.val_end_minute == 17 * 60000

    rows = []
    for m in minutes:
        rows.append(
            {
                "service_id": "svc_known",
                "target_minute": m,
                "has_valid_target": True,
                "has_features_a": True,
                "has_features_b": True,
                "has_features_c": m != 18 * 60000,  # missing C at minute 18
            }
        )
        rows.append(
            {
                "service_id": "svc_new",
                "target_minute": m,
                "has_valid_target": True,
                "has_features_a": True,
                "has_features_b": True,
                "has_features_c": True,
            }
        )

    flagged, split_counts = assign_split_and_warmup_flags(
        rows, bounds, train_graph_services={"svc_known"}
    )
    assert split_counts["train_warmup"] == 10
    assert split_counts["train"] == 18
    assert split_counts["validation"] == 6
    assert split_counts["test"] == 6
    assert split_counts["unseen_rows"] == 20

    cohort, loss = build_common_cohort(flagged)
    assert loss["dropped_warmup"] == 10
    assert loss["dropped_missing_C"] == 1
    assert len(cohort) == 29
    assert all(r["split"] != "train_warmup" for r in cohort)


def test_filter_calls_for_train_only_graph_strict_boundary_and_invalid_timestamps():
    minutes = [i * 60_000 for i in range(1, 21)]
    bounds = compute_temporal_split_boundaries(minutes, warmup_minutes=5)
    cutoff = bounds.graph_warmup_end_minute  # 300_000

    calls = [
        {"traceid": "t1", "rpcid": "0", "timestamp_ms": cutoff - 60_000, "um": "svc_a", "dm": "svc_b", "rpctype": "rpc"},
        {"traceid": "t2", "rpcid": "0", "timestamp": cutoff - 1, "um": "svc_b", "dm": "svc_c", "rpctype": "rpc"},
        {"traceid": "t3", "rpcid": "0", "timestamp_ms": cutoff, "um": "svc_a", "dm": "svc_boundary", "rpctype": "rpc"},
        {"traceid": "t4", "rpcid": "0", "timestamp_ms": cutoff + 60_000, "um": "svc_a", "dm": "svc_future", "rpctype": "rpc"},
        {"traceid": "t5", "rpcid": "0", "timestamp_ms": None, "um": "svc_x", "dm": "svc_y", "rpctype": "rpc"},
        {"traceid": "t6", "rpcid": "0", "timestamp_ms": True, "um": "svc_x", "dm": "svc_y", "rpctype": "rpc"},
        {"traceid": "t7", "rpcid": "0", "timestamp_ms": False, "um": "svc_x", "dm": "svc_y", "rpctype": "rpc"},
        {"traceid": "t8", "rpcid": "0", "timestamp_ms": float("nan"), "um": "svc_x", "dm": "svc_y", "rpctype": "rpc"},
        {"traceid": "t9", "rpcid": "0", "timestamp_ms": float("inf"), "um": "svc_x", "dm": "svc_y", "rpctype": "rpc"},
        {"traceid": "t10", "rpcid": "0", "timestamp_ms": "not_a_number", "um": "svc_x", "dm": "svc_y", "rpctype": "rpc"},
    ]

    retained, stats = filter_calls_for_train_only_graph(calls, bounds)
    assert stats["snapshot_name"] == "train_only"
    assert stats["cutoff_minute_exclusive"] == cutoff
    assert stats["input_call_count"] == 10
    assert stats["retained_call_count"] == 2
    assert [c["traceid"] for c in retained] == ["t1", "t2"]
    assert stats["excluded_at_boundary_count"] == 1
    assert stats["excluded_at_or_after_cutoff_count"] == 2
    assert stats["excluded_invalid_timestamp_count"] == 6
    assert stats["excluded_total_count"] == 8
    assert stats["retained_service_count"] == 3  # svc_a, svc_b, svc_c


def test_build_common_cohort_rejects_missing_or_false_feature_flags():
    rows = [
        # Valid row
        {"service_id": "s1", "target_minute": 240_000, "split": "train", "is_train_warmup": False, "has_valid_target": True, "has_features_a": True, "has_features_b": True, "has_features_c": True},
        # Invalid target
        {"service_id": "s2", "target_minute": 240_000, "split": "train", "is_train_warmup": False, "has_valid_target": False, "has_features_a": True, "has_features_b": True, "has_features_c": True},
        # Warmup excluded even if all flags are True
        {"service_id": "s1", "target_minute": 60_000, "split": "train_warmup", "is_train_warmup": True, "has_valid_target": True, "has_features_a": True, "has_features_b": True, "has_features_c": True},
        # Missing has_features_a -> must default to False (dropped)
        {"service_id": "s3", "target_minute": 240_000, "split": "train", "is_train_warmup": False, "has_valid_target": True, "has_features_b": True, "has_features_c": True},
        # Missing has_features_b -> must default to False (dropped)
        {"service_id": "s4", "target_minute": 300_000, "split": "validation", "is_train_warmup": False, "has_valid_target": True, "has_features_a": True, "has_features_c": True},
        # has_features_c is None / "false" -> dropped
        {"service_id": "s5", "target_minute": 360_000, "split": "test", "is_train_warmup": False, "has_valid_target": True, "has_features_a": True, "has_features_b": True, "has_features_c": None},
        {"service_id": "s6", "target_minute": 360_000, "split": "test", "is_train_warmup": False, "has_valid_target": True, "has_features_a": True, "has_features_b": True, "has_features_c": "false"},
    ]

    cohort, loss = build_common_cohort(rows)
    assert len(cohort) == 1
    assert cohort[0]["service_id"] == "s1"
    assert loss["total_rows"] == 7
    assert loss["after_valid_target"] == 6
    assert loss["dropped_invalid_target"] == 1
    assert loss["after_exclude_warmup"] == 5
    assert loss["dropped_warmup"] == 1
    assert loss["after_feature_set_A"] == 4
    assert loss["dropped_missing_A"] == 1
    assert loss["after_feature_set_B"] == 3
    assert loss["dropped_missing_B"] == 1
    assert loss["after_feature_set_C_common_cohort"] == 1
    assert loss["dropped_missing_C"] == 2
    assert loss["common_cohort_service_count"] == 1
    assert loss["total_service_count"] == 6
    assert loss["dropped_invalid_target_services"] == 1
    assert loss["dropped_missing_C_services"] == 2
    assert loss["common_cohort_split_counts"] == {"train": 1, "validation": 0, "test": 0}


def test_assign_split_and_boundaries_validation():
    minutes = [i * 60_000 for i in range(1, 11)]
    bounds = compute_temporal_split_boundaries(minutes, warmup_minutes=3)

    # forecast_origin_minute == target_minute
    with pytest.raises(ValueError, match="forecast_origin_minute"):
        assign_split_and_warmup_flags(
            [{"service_id": "s1", "forecast_origin_minute": 120_000, "target_minute": 120_000}],
            bounds,
        )
    # forecast_origin_minute > target_minute
    with pytest.raises(ValueError, match="forecast_origin_minute"):
        assign_split_and_warmup_flags(
            [{"service_id": "s1", "forecast_origin_minute": 180_000, "target_minute": 120_000}],
            bounds,
        )
    # minute_ts >= target_minute when forecast_origin_minute omitted
    with pytest.raises(ValueError, match="minute_ts"):
        assign_split_and_warmup_flags(
            [{"service_id": "s1", "minute_ts": 120_000, "target_minute": 120_000}],
            bounds,
        )
    # mismatched forecast_origin_minute vs minute_ts
    with pytest.raises(ValueError, match="!="):
        assign_split_and_warmup_flags(
            [{"service_id": "s1", "forecast_origin_minute": 0, "minute_ts": 60_000, "target_minute": 120_000}],
            bounds,
        )
    # bool target_minute rejected
    with pytest.raises(ValueError, match="target_minute"):
        assign_split_and_warmup_flags(
            [{"service_id": "s1", "target_minute": True}],
            bounds,
        )

    # Boundary parameter validations
    with pytest.raises(ValueError, match="strictly positive"):
        compute_temporal_split_boundaries(minutes, train_ratio=0.0, val_ratio=0.5, test_ratio=0.5)
    with pytest.raises(ValueError, match="warmup_minutes"):
        compute_temporal_split_boundaries(minutes, warmup_minutes=0)
    with pytest.raises(ValueError, match="warmup_fraction_fallback"):
        compute_temporal_split_boundaries(minutes, warmup_fraction_fallback=1.0)
    with pytest.raises(ValueError, match="target_minute"):
        compute_temporal_split_boundaries([True, 60_000, 120_000, 180_000, 240_000])


def test_t20_to_t24_end_to_end_integration():
    # 10 origin minutes: 0..540_000 -> target minutes: 60_000..600_000 (warmup_minutes=3 -> cutoff=180_000)
    all_label_minutes = [i * 60_000 for i in range(11)]  # 0..600_000 so origin 540_000 has target 600_000
    metric_rows = []
    for m in all_label_minutes:
        # svc_a: valid in every minute 0..600_000
        metric_rows.extend([
            {"msname": "svc_a", "msinstanceid": "ca1", "timestamp": m, "metric": "providerRPC_RT", "value": 12.0},
            {"msname": "svc_a", "msinstanceid": "ca1", "timestamp": m, "metric": "providerRPC_MCR", "value": 10.0},
        ])
        # svc_b: zero_denominator at minute 300_000 -> origin 240k invalid target, origin 300k missing_A
        mcr_b = 0.0 if m == 300_000 else 8.0
        metric_rows.extend([
            {"msname": "svc_b", "msinstanceid": "cb1", "timestamp": m, "metric": "providerRPC_RT", "value": 15.0},
            {"msname": "svc_b", "msinstanceid": "cb1", "timestamp": m, "metric": "providerRPC_MCR", "value": mcr_b},
        ])
        # svc_late: only appears from minute 360_000 onward (post-warmup unseen service)
        if m >= 360_000:
            metric_rows.extend([
                {"msname": "svc_late", "msinstanceid": "cl1", "timestamp": m, "metric": "providerRPC_RT", "value": 9.0},
                {"msname": "svc_late", "msinstanceid": "cl1", "timestamp": m, "metric": "providerRPC_MCR", "value": 6.0},
            ])

    label_rows = compute_service_minute_labels(metric_rows)

    origin_minutes = [i * 60_000 for i in range(10)]  # 0..540_000
    res_30s = []
    node_30s = []
    for m in origin_minutes:
        for half in (0, 30_000):
            ts = m + half
            res_30s.append({"timestamp": ts, "msname": "svc_a", "msinstanceid": "ca1", "nodeid": "n1", "instance_cpu_usage": 0.3, "instance_memory_usage": 0.4})
            res_30s.append({"timestamp": ts, "msname": "svc_b", "msinstanceid": "cb1", "nodeid": "n2", "instance_cpu_usage": 0.5, "instance_memory_usage": 0.6})
            if m >= 360_000:
                res_30s.append({"timestamp": ts, "msname": "svc_late", "msinstanceid": "cl1", "nodeid": "n1", "instance_cpu_usage": 0.2, "instance_memory_usage": 0.3})
            node_30s.append({"timestamp": ts, "nodeid": "n1", "node_cpu_usage": 0.4, "node_memory_usage": 0.5})
            # Drop host n2 at minute 420_000 (target 480_000) -> svc_b missing_C
            if m != 420_000:
                node_30s.append({"timestamp": ts, "nodeid": "n2", "node_cpu_usage": 0.6, "node_memory_usage": 0.7})

    aligned_res, _ = align_30s_to_60s(
        res_30s,
        entity_keys=("msname", "msinstanceid"),
        value_columns=("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    aligned_nodes, _ = align_30s_to_60s(
        node_30s,
        entity_keys=("nodeid",),
        value_columns=("node_cpu_usage", "node_memory_usage"),
    )

    grid_rows, grid_stats = build_service_minute_index(
        services=["svc_a", "svc_b", "svc_late"],
        min_minute_ts=0,
        max_minute_ts=540_000,
        resource_minute_rows=aligned_res,
        node_minute_rows=aligned_nodes,
        label_rows=label_rows,
    )
    assert grid_stats["actual_grid_rows"] == 30
    assert grid_stats["row_multiplication_factor"] == 1.0

    bounds = compute_temporal_split_boundaries(
        [r["target_minute"] for r in grid_rows],
        train_ratio=0.70,
        val_ratio=0.15,
        test_ratio=0.15,
        warmup_minutes=3,
    )
    assert bounds.graph_warmup_end_minute == 180_000
    assert bounds.train_end_minute == 420_000
    assert bounds.val_end_minute == 540_000

    # Silver calls: 2 strictly before cutoff (180_000), 1 exactly at cutoff, 1 post-warmup
    raw_calls = [
        {"traceid": "t1", "rpcid": "0", "timestamp": 60_000, "um": "svc_a", "dm": "svc_b", "rpctype": "rpc", "interface": "op1", "rt": 10},
        {"traceid": "t2", "rpcid": "0", "timestamp": 120_000, "um": "svc_a", "dm": "svc_b", "rpctype": "rpc", "interface": "op1", "rt": 12},
        {"traceid": "t3", "rpcid": "0", "timestamp": 180_000, "um": "svc_a", "dm": "svc_late", "rpctype": "rpc", "interface": "op2", "rt": 8},
        {"traceid": "t4", "rpcid": "0", "timestamp": 360_000, "um": "svc_b", "dm": "svc_late", "rpctype": "rpc", "interface": "op3", "rt": 7},
    ]
    silver = process_silver_calls(raw_calls)
    train_calls, call_stats = filter_calls_for_train_only_graph(silver.canonical_calls, bounds)
    assert call_stats["retained_call_count"] == 2
    assert call_stats["excluded_at_boundary_count"] == 1
    assert call_stats["excluded_at_or_after_cutoff_count"] == 2

    train_edges = build_service_edges(train_calls)
    centrality_rows, cent_meta = compute_service_centrality(
        train_edges, CentralityConfig(snapshot_name="train_only")
    )
    assert cent_meta["snapshot_name"] == "train_only"
    train_graph_services = {r["service_id"] for r in centrality_rows}
    assert train_graph_services == {"svc_a", "svc_b"}

    flagged, split_counts = assign_split_and_warmup_flags(
        grid_rows, bounds, train_graph_services=train_graph_services
    )
    assert all(r["forecast_origin_minute"] < r["target_minute"] for r in flagged)
    assert split_counts["unseen_rows"] == 10  # all 10 rows of svc_late

    cohort, loss = build_common_cohort(flagged)
    assert loss["total_rows"] == 30
    assert loss["dropped_invalid_target"] == 7  # 1 svc_b + 6 svc_late
    assert loss["after_valid_target"] == 23
    assert loss["dropped_warmup"] == 6  # 3 svc_a + 3 svc_b
    assert loss["after_exclude_warmup"] == 17
    assert loss["dropped_missing_A"] == 1  # svc_b origin 300k
    assert loss["after_feature_set_A"] == 16
    assert loss["dropped_missing_B"] == 0
    assert loss["after_feature_set_B"] == 16
    assert loss["dropped_missing_C"] == 1  # svc_b origin 420k (missing host n2)
    assert loss["after_feature_set_C_common_cohort"] == 15
    assert loss["common_cohort_service_count"] == 3
    assert loss["common_cohort_split_counts"] == {"train": 7, "validation": 5, "test": 3}

    late_in_cohort = [r for r in cohort if r["service_id"] == "svc_late"]
    assert len(late_in_cohort) == 4
    assert all(r["is_unseen_in_train_graph"] is True for r in late_in_cohort)
    assert all(
        r["is_unseen_in_train_graph"] is False
        for r in cohort
        if r["service_id"] in {"svc_a", "svc_b"}
    )


def test_build_common_cohort_rejects_nan_inf_negative_flags_and_unsplit_rows():
    base_valid = {
        "service_id": "s_ok",
        "target_minute": 240_000,
        "split": "train",
        "is_train_warmup": False,
        "has_valid_target": True,
        "has_features_a": True,
        "has_features_b": True,
        "has_features_c": True,
    }
    rows = [
        base_valid,
        # Non-finite / invalid numeric / string flags must be rejected by _is_explicit_true
        {**base_valid, "service_id": "s_nan", "has_features_a": float("nan")},
        {**base_valid, "service_id": "s_inf", "has_features_b": float("inf")},
        {**base_valid, "service_id": "s_ninf", "has_features_c": float("-inf")},
        {**base_valid, "service_id": "s_neg", "has_features_a": -1},
        {**base_valid, "service_id": "s_two", "has_features_b": 2},
        {**base_valid, "service_id": "s_no", "has_valid_target": "no"},
        # Unsplit / unknown split rows must fail closed so split counts match len(cohort)
        {**base_valid, "service_id": "s_split_none", "split": None},
        {**base_valid, "service_id": "s_split_unknown", "split": "unknown"},
        # Numeric 1 / 1.0 / "yes" accepted
        {
            "service_id": "s_alt_true",
            "target_minute": 300_000,
            "split": "validation",
            "is_train_warmup": 0,
            "has_valid_target": 1,
            "has_features_a": 1.0,
            "has_features_b": "yes",
            "has_features_c": " 1 ",
        },
    ]

    cohort, loss = build_common_cohort(rows)
    assert [r["service_id"] for r in cohort] == ["s_ok", "s_alt_true"]
    assert sum(loss["common_cohort_split_counts"].values()) == len(cohort)
    assert loss["common_cohort_split_counts"] == {"train": 1, "validation": 1, "test": 0}
    assert loss["dropped_invalid_target"] == 1
    assert loss["dropped_warmup"] == 2  # split=None and split="unknown" fail closed


def test_filter_calls_timestamp_ms_none_fallback_to_timestamp():
    minutes = [i * 60_000 for i in range(1, 11)]
    bounds = compute_temporal_split_boundaries(minutes, warmup_minutes=3)  # cutoff = 180_000

    calls = [
        {"traceid": "t_none_valid", "timestamp_ms": None, "timestamp": 0, "um": "svc_a", "dm": "svc_b"},
        {"traceid": "t_none_boundary", "timestamp_ms": None, "timestamp": bounds.graph_warmup_end_minute, "um": "svc_a", "dm": "svc_c"},
        {"traceid": "t_absent_valid", "timestamp": 60_000, "um": "svc_b", "dm": "svc_c"},
        {"traceid": "t_nan_does_not_fallback", "timestamp_ms": float("nan"), "timestamp": 0, "um": "svc_x", "dm": "svc_y"},
        {"traceid": "t_both_none", "timestamp_ms": None, "timestamp": None, "um": "svc_x", "dm": "svc_y"},
    ]

    retained, stats = filter_calls_for_train_only_graph(calls, bounds)
    assert [c["traceid"] for c in retained] == ["t_none_valid", "t_absent_valid"]
    assert stats["retained_call_count"] == 2
    assert stats["excluded_at_boundary_count"] == 1
    assert stats["excluded_invalid_timestamp_count"] == 2


def test_compute_temporal_split_boundaries_rejects_non_numeric_ratios_with_value_error():
    minutes = [i * 60_000 for i in range(1, 11)]
    for bad_ratio in (None, "0.7", True, False, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="train_ratio"):
            compute_temporal_split_boundaries(minutes, train_ratio=bad_ratio)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="val_ratio"):
            compute_temporal_split_boundaries(minutes, val_ratio=bad_ratio)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="test_ratio"):
            compute_temporal_split_boundaries(minutes, test_ratio=bad_ratio)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="warmup_fraction_fallback"):
            compute_temporal_split_boundaries(minutes, warmup_fraction_fallback=bad_ratio)  # type: ignore[arg-type]
