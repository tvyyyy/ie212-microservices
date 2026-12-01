"""Hand-calculated synthetic fixtures for 30s->60s alignment and service-minute index (T20)."""

import math
import pytest

from ie212.gold.labels import compute_service_minute_labels
from ie212.gold.service_minute import align_30s_to_60s, build_service_minute_index


def test_30s_to_60s_alignment_never_mixes_next_minute_half_window():
    # Minute 0 owns 0 and 30000; Minute 1 owns 60000 and 90000.
    node_rows = [
        {"timestamp": 0, "nodeid": "n1", "node_cpu_usage": 0.2, "node_memory_usage": 0.4},
        {"timestamp": 30000, "nodeid": "n1", "node_cpu_usage": 0.4, "node_memory_usage": 0.6},
        {"timestamp": 60000, "nodeid": "n1", "node_cpu_usage": 0.8, "node_memory_usage": 0.5},
        # Intentionally omit 90000 -> minute 60000 should be partial (count=1)
    ]
    aligned_nodes, n_stats = align_30s_to_60s(
        node_rows,
        entity_keys=("nodeid",),
        value_columns=("node_cpu_usage", "node_memory_usage"),
    )
    assert n_stats["is_unique_key"] is True
    assert n_stats["partial_minute_count"] == 1
    by_min = {r["minute_ts"]: r for r in aligned_nodes}
    assert abs(by_min[0]["node_cpu_usage"] - 0.3) < 1e-9
    assert by_min[0]["is_partial_minute"] is False
    assert abs(by_min[60000]["node_cpu_usage"] - 0.8) < 1e-9
    assert by_min[60000]["is_partial_minute"] is True


def test_service_minute_complete_grid_and_no_row_multiplication():
    res_rows = [
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.2, "instance_memory_usage": 0.3},
        {"timestamp": 30000, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.4, "instance_memory_usage": 0.5},
        # Second container on a different host in minute 0
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c2", "nodeid": "n2", "instance_cpu_usage": 0.6, "instance_memory_usage": 0.7},
        {"timestamp": 30000, "msname": "svc_a", "msinstanceid": "c2", "nodeid": "n2", "instance_cpu_usage": 0.6, "instance_memory_usage": 0.7},
    ]
    aligned_res, _ = align_30s_to_60s(
        res_rows,
        entity_keys=("msname", "msinstanceid"),
        value_columns=("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    node_minute = [
        {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.5, "node_memory_usage": 0.5},
        {"nodeid": "n2", "minute_ts": 0, "node_cpu_usage": 0.7, "node_memory_usage": 0.6},
    ]

    grid, stats = build_service_minute_index(
        services=["svc_a", "svc_b"],
        min_minute_ts=0,
        max_minute_ts=120000,
        resource_minute_rows=aligned_res,
        node_minute_rows=node_minute,
    )
    # 2 services * 3 minutes (0, 60000, 120000) = 6 rows, zero fan-out despite 2 containers & 2 hosts
    assert stats["expected_grid_rows"] == 6
    assert stats["actual_grid_rows"] == 6
    assert stats["is_unique_service_minute"] is True
    assert stats["row_multiplication_factor"] == 1.0

    row_a0 = next(r for r in grid if r["service_id"] == "svc_a" and r["minute_ts"] == 0)
    assert row_a0["container_count"] == 2
    assert row_a0["host_count"] == 2
    assert abs(row_a0["mean_host_cpu_usage"] - 0.6) < 1e-9


def test_container_count_weighted_host_aggregation_and_independent_denominators():
    res_rows = [
        {"msname": "svc_a", "msinstanceid": "c1", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.1, "instance_memory_usage": 0.2},
        {"msname": "svc_a", "msinstanceid": "c2", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.2, "instance_memory_usage": 0.3},
        {"msname": "svc_a", "msinstanceid": "c3", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.3, "instance_memory_usage": 0.4},
        # Container on n2 has NaN instance_cpu_usage, but still contributes weight 1.0 to host n2
        {"msname": "svc_a", "msinstanceid": "c4", "minute_ts": 0, "nodeid": "n2", "instance_cpu_usage": float("nan"), "instance_memory_usage": 0.5},
    ]
    node_rows = [
        {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.2, "node_memory_usage": 0.4},
        {"nodeid": "n2", "minute_ts": 0, "node_cpu_usage": 0.8, "node_memory_usage": 0.8},
    ]
    grid, stats = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=res_rows,
        node_minute_rows=node_rows,
    )
    row = grid[0]
    assert stats["host_to_service_weighting"] == "container_count_weighted"
    assert abs(row["mean_host_cpu_usage"] - 0.35) < 1e-9  # (3*0.2 + 1*0.8)/4
    assert abs(row["mean_host_memory_usage"] - 0.50) < 1e-9  # (3*0.4 + 1*0.8)/4

    # Explicit unweighted comparison
    unweighted_grid, _ = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=res_rows,
        node_minute_rows=node_rows,
        host_to_service_weighting="unweighted",
    )
    assert abs(unweighted_grid[0]["mean_host_cpu_usage"] - 0.50) < 1e-9

    # Independent finite denominators: n2 CPU is NaN while n2 memory is 0.8
    partial_nan_nodes = [
        {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.2, "node_memory_usage": 0.4},
        {"nodeid": "n2", "minute_ts": 0, "node_cpu_usage": float("nan"), "node_memory_usage": 0.8},
    ]
    partial_grid, _ = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=res_rows,
        node_minute_rows=partial_nan_nodes,
    )
    assert abs(partial_grid[0]["mean_host_cpu_usage"] - 0.2) < 1e-9
    assert abs(partial_grid[0]["mean_host_memory_usage"] - 0.50) < 1e-9

    # All host metrics missing -> None & has_host_mapping=False & has_features_c=False
    no_host_grid, _ = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=res_rows,
        node_minute_rows=[],
    )
    assert no_host_grid[0]["mean_host_cpu_usage"] is None
    assert no_host_grid[0]["mean_host_memory_usage"] is None
    assert no_host_grid[0]["has_host_mapping"] is False
    assert no_host_grid[0]["has_features_c"] is False


def test_label_metadata_preservation_and_t24_cohort_flags():
    metric_rows = [
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 0, "metric": "providerRPC_RT", "value": 10.0},
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 0, "metric": "providerRPC_MCR", "value": 5.0},
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 60_000, "metric": "providerRPC_RT", "value": 20.0},
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 60_000, "metric": "providerRPC_MCR", "value": 5.0},
        # Minute 120_000 has zero MCR -> zero_denominator
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 120_000, "metric": "providerRPC_RT", "value": 30.0},
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 120_000, "metric": "providerRPC_MCR", "value": 0.0},
    ]
    labels = compute_service_minute_labels(metric_rows)
    res_rows = [
        {"msname": "svc_a", "msinstanceid": "c1", "minute_ts": m, "nodeid": "n1", "instance_cpu_usage": 0.4, "instance_memory_usage": 0.5}
        for m in (0, 60_000, 120_000)
    ]
    node_rows = [
        {"nodeid": "n1", "minute_ts": m, "node_cpu_usage": 0.6, "node_memory_usage": 0.7}
        for m in (0, 60_000, 120_000)
    ]
    grid, _ = build_service_minute_index(
        services=["svc_a", "svc_b"],
        min_minute_ts=0,
        max_minute_ts=120_000,
        resource_minute_rows=res_rows,
        node_minute_rows=node_rows,
        label_rows=labels,
    )
    by_key = {(r["service_id"], r["minute_ts"]): r for r in grid}

    a0 = by_key[("svc_a", 0)]
    assert a0["forecast_origin_minute"] == 0
    assert a0["target_minute"] == 60_000
    assert a0["total_provider_rpc_mcr"] == 5.0
    assert a0["label_status"] == "valid"
    assert a0["target_missing_reason"] is None
    assert a0["has_valid_target"] is True
    assert a0["has_features_a"] is True
    assert a0["has_features_b"] is True
    assert a0["has_features_c"] is True

    a60 = by_key[("svc_a", 60_000)]
    assert a60["target_minute"] == 120_000
    assert a60["has_valid_target"] is False
    assert a60["target_missing_reason"] == "target_zero_denominator"
    assert a60["has_features_a"] is True

    a120 = by_key[("svc_a", 120_000)]
    assert a120["target_minute"] == 180_000
    assert a120["label_status"] == "zero_denominator"
    assert a120["target_missing_reason"] == "missing_next_minute"
    assert a120["has_valid_target"] is False
    assert a120["has_features_a"] is False
    assert a120["has_features_b"] is False
    assert a120["has_features_c"] is False

    b0 = by_key[("svc_b", 0)]
    assert b0["target_minute"] == 60_000
    assert b0["label_status"] == "missing_label_record"
    assert b0["target_missing_reason"] == "missing_label_record"
    assert b0["has_valid_target"] is False
    assert b0["has_features_a"] is False
    assert b0["has_features_b"] is False
    assert b0["has_features_c"] is False


def test_mid_minute_multi_host_container_migration():
    res_30s = [
        # c1 migrates from n1 at :00 to n2 at :30
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.2, "instance_memory_usage": 0.4},
        {"timestamp": 30_000, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n2", "instance_cpu_usage": 0.4, "instance_memory_usage": 0.6},
        # c2 stays on n1 for both half-windows
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c2", "nodeid": "n1", "instance_cpu_usage": 0.6, "instance_memory_usage": 0.6},
        {"timestamp": 30_000, "msname": "svc_a", "msinstanceid": "c2", "nodeid": "n1", "instance_cpu_usage": 0.6, "instance_memory_usage": 0.6},
    ]
    aligned_res, a_stats = align_30s_to_60s(
        res_30s,
        entity_keys=("msname", "msinstanceid"),
        value_columns=("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    by_cid = {r["msinstanceid"]: r for r in aligned_res}
    assert by_cid["c1"]["nodeid"] is None
    assert by_cid["c1"]["nodeid_ambiguous_in_minute"] is True
    assert by_cid["c1"]["nodeid_values"] == ["n1", "n2"]
    assert by_cid["c1"]["nodeid_weights"] == {"n1": 0.5, "n2": 0.5}
    assert by_cid["c2"]["nodeid"] == "n1"
    assert by_cid["c2"]["nodeid_ambiguous_in_minute"] is False
    assert a_stats["conflicting_half_window_groups"] == 0

    node_rows = [
        {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.2, "node_memory_usage": 0.4},
        {"nodeid": "n2", "minute_ts": 0, "node_cpu_usage": 0.8, "node_memory_usage": 0.6},
    ]
    grid, g_stats = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=aligned_res,
        node_minute_rows=node_rows,
    )
    row = grid[0]
    assert row["container_count"] == 2
    assert row["host_count"] == 2
    assert row["host_ids"] == ["n1", "n2"]
    assert g_stats["migrated_container_minutes"] == 1
    assert abs(row["mean_host_cpu_usage"] - 0.35) < 1e-9  # (1.5*0.2 + 0.5*0.8)/2.0
    assert abs(row["mean_host_memory_usage"] - 0.45) < 1e-9  # (1.5*0.4 + 0.5*0.6)/2.0

    # Defensive fallback if legacy caller passes comma-joined "n1,n2"
    legacy_res = [
        {"msname": "svc_a", "msinstanceid": "c1", "minute_ts": 0, "nodeid": "n1,n2", "instance_cpu_usage": 0.3, "instance_memory_usage": 0.5}
    ]
    legacy_grid, _ = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=legacy_res,
        node_minute_rows=node_rows,
    )
    assert legacy_grid[0]["host_ids"] == ["n1", "n2"]
    assert abs(legacy_grid[0]["mean_host_cpu_usage"] - 0.5) < 1e-9


def test_non_finite_and_bool_guards_in_alignment_and_index():
    dirty_30s = [
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": float("nan"), "instance_memory_usage": float("inf")},
        {"timestamp": 30_000, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.4, "instance_memory_usage": float("-inf")},
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c2", "nodeid": "n1", "instance_cpu_usage": True, "instance_memory_usage": "bad_str"},
        {"timestamp": 30_000, "msname": "svc_a", "msinstanceid": "c2", "nodeid": "n1", "instance_cpu_usage": False, "instance_memory_usage": None},
    ]
    aligned, a_stats = align_30s_to_60s(
        dirty_30s,
        entity_keys=("msname", "msinstanceid"),
        value_columns=("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    assert a_stats["non_finite_value_count"] == 6
    by_cid = {r["msinstanceid"]: r for r in aligned}
    assert abs(by_cid["c1"]["instance_cpu_usage"] - 0.4) < 1e-9
    assert by_cid["c1"]["instance_memory_usage"] is None
    assert by_cid["c2"]["instance_cpu_usage"] is None
    assert by_cid["c2"]["instance_memory_usage"] is None

    # Also test build_service_minute_index directly with NaN/Inf/bool/string values
    grid, _ = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=[
            {"msname": "svc_a", "msinstanceid": "c1", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": float("inf"), "instance_memory_usage": 0.5},
            {"msname": "svc_a", "msinstanceid": "c2", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.2, "instance_memory_usage": True},
        ],
        node_minute_rows=[
            {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": "bad", "node_memory_usage": float("nan")},
        ],
        label_rows=[
            {
                "service_id": "svc_a",
                "forecast_origin_minute": 0,
                "target_minute": 60_000,
                "mean_rt_ms": float("nan"),
                "total_provider_rpc_mcr": 5.0,
                "label_status": "valid",
                "y_mean_rpc_rt_ms": float("inf"),
                "has_valid_target": True,
                "target_missing_reason": None,
            }
        ],
    )
    row = grid[0]
    assert math.isfinite(row["mean_instance_cpu_usage"])
    assert abs(row["mean_instance_cpu_usage"] - 0.2) < 1e-9
    assert abs(row["mean_instance_memory_usage"] - 0.5) < 1e-9
    assert row["mean_host_cpu_usage"] is None
    assert row["mean_host_memory_usage"] is None
    assert row["mean_rt_ms"] is None
    assert row["y_mean_rpc_rt_ms"] is None
    assert row["has_valid_target"] is False
    assert row["has_features_a"] is False

    with pytest.raises(ValueError):
        align_30s_to_60s(
            [{"timestamp": True, "nodeid": "n1", "node_cpu_usage": 0.1}],
            entity_keys=("nodeid",),
            value_columns=("node_cpu_usage",),
        )


def test_half_window_deduplication_before_30s_to_60s_averaging():
    # Repeated :00 row x3 should collapse to 1 vote at :00 before averaging with :30
    rows = [
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.2},
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.2},
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.2},
        {"timestamp": 30_000, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n2", "instance_cpu_usage": 0.8},
        # Conflicting duplicates at :00 (0.2 and 0.4 -> 0.3) + :30 (0.8) -> 0.55
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c2", "nodeid": "n1", "instance_cpu_usage": 0.2},
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c2", "nodeid": "n1", "instance_cpu_usage": 0.4},
        {"timestamp": 30_000, "msname": "svc_a", "msinstanceid": "c2", "nodeid": "n1", "instance_cpu_usage": 0.8},
        # Duplicate :00 with NaN + 0.2 and :30 0.8 -> 0.5
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c3", "nodeid": "n1", "instance_cpu_usage": float("nan")},
        {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c3", "nodeid": "n1", "instance_cpu_usage": 0.2},
        {"timestamp": 30_000, "msname": "svc_a", "msinstanceid": "c3", "nodeid": "n1", "instance_cpu_usage": 0.8},
    ]
    aligned, stats = align_30s_to_60s(
        rows,
        entity_keys=("msname", "msinstanceid"),
        value_columns=("instance_cpu_usage",),
        passthrough_keys=("nodeid",),
    )
    by_cid = {r["msinstanceid"]: r for r in aligned}
    assert abs(by_cid["c1"]["instance_cpu_usage"] - 0.5) < 1e-9
    assert by_cid["c1"]["nodeid_weights"] == {"n1": 0.5, "n2": 0.5}
    assert abs(by_cid["c2"]["instance_cpu_usage"] - 0.55) < 1e-9
    assert abs(by_cid["c3"]["instance_cpu_usage"] - 0.5) < 1e-9
    assert stats["duplicate_half_window_groups"] == 3
    assert stats["duplicate_half_window_rows_dropped"] == 4
    assert stats["conflicting_half_window_groups"] == 1
    assert stats["non_finite_value_count"] == 1


def test_alignment_and_step_validation():
    with pytest.raises(ValueError, match="min_minute_ts % minute_step_ms"):
        build_service_minute_index(["svc_a"], min_minute_ts=30_000, max_minute_ts=90_000, minute_step_ms=60_000)
    with pytest.raises(ValueError, match="minute_step_ms"):
        build_service_minute_index(["svc_a"], min_minute_ts=0, max_minute_ts=60_000, minute_step_ms=0)
    with pytest.raises(ValueError, match="minute_step_ms"):
        build_service_minute_index(["svc_a"], min_minute_ts=0, max_minute_ts=60_000, minute_step_ms=-60_000)
    with pytest.raises(ValueError, match="max_minute_ts"):
        build_service_minute_index(["svc_a"], min_minute_ts=60_000, max_minute_ts=0)
    with pytest.raises(ValueError, match="integer"):
        build_service_minute_index(["svc_a"], min_minute_ts=True, max_minute_ts=60_000)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="host_to_service_weighting"):
        build_service_minute_index(["svc_a"], min_minute_ts=0, max_minute_ts=0, host_to_service_weighting="invalid")
    with pytest.raises(ValueError, match="target_minute"):
        build_service_minute_index(
            ["svc_a"],
            min_minute_ts=0,
            max_minute_ts=0,
            label_rows=[{"service_id": "svc_a", "forecast_origin_minute": 60_000, "target_minute": 60_000}],
        )

    with pytest.raises(ValueError, match="entity_keys"):
        align_30s_to_60s([], entity_keys=(), value_columns=("x",))
    with pytest.raises(ValueError, match="cadence_ms"):
        align_30s_to_60s([], entity_keys=("nodeid",), value_columns=("x",), cadence_ms=0)
    with pytest.raises(ValueError, match="minute_ms"):
        align_30s_to_60s([], entity_keys=("nodeid",), value_columns=("x",), minute_ms=0)
    with pytest.raises(ValueError, match="divisible"):
        align_30s_to_60s([], entity_keys=("nodeid",), value_columns=("x",), cadence_ms=30_000, minute_ms=45_000)


def test_has_valid_target_explicit_bool_parsing():
    falsy_values = ["false", "0", "no", "", "False", float("nan"), float("inf"), -1, 2, 0, None]
    for idx, raw_flag in enumerate(falsy_values):
        grid, _ = build_service_minute_index(
            services=["svc_a"],
            min_minute_ts=0,
            max_minute_ts=0,
            label_rows=[
                {
                    "service_id": "svc_a",
                    "forecast_origin_minute": 0,
                    "target_minute": 60_000,
                    "mean_rt_ms": 10.0,
                    "total_provider_rpc_mcr": 5.0,
                    "label_status": "valid",
                    "y_mean_rpc_rt_ms": 12.0,
                    "has_valid_target": raw_flag,
                    "target_missing_reason": None,
                }
            ],
        )
        assert grid[0]["has_valid_target"] is False, f"Expected False at idx={idx} for {raw_flag!r}"

    for truthy in (True, 1, 1.0, "true", " 1 ", "YES"):
        grid, _ = build_service_minute_index(
            services=["svc_a"],
            min_minute_ts=0,
            max_minute_ts=0,
            label_rows=[
                {
                    "service_id": "svc_a",
                    "forecast_origin_minute": 0,
                    "target_minute": 60_000,
                    "mean_rt_ms": 10.0,
                    "total_provider_rpc_mcr": 5.0,
                    "label_status": "valid",
                    "y_mean_rpc_rt_ms": 12.0,
                    "has_valid_target": truthy,
                    "target_missing_reason": None,
                }
            ],
        )
        assert grid[0]["has_valid_target"] is True, f"Expected True for {truthy!r}"


def test_overflow_safe_finite_means_avoid_inf():
    # Two finite 1e308 values must average to finite 1e308 without overflowing to inf
    aligned, _ = align_30s_to_60s(
        [
            {"timestamp": 0, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 1e308, "instance_memory_usage": 1e308},
            {"timestamp": 30_000, "msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 1e308, "instance_memory_usage": 1e308},
        ],
        entity_keys=("msname", "msinstanceid"),
        value_columns=("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    assert math.isfinite(aligned[0]["instance_cpu_usage"])
    assert aligned[0]["instance_cpu_usage"] == pytest.approx(1e308)

    grid, _ = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=[
            {
                "msname": "svc_a",
                "msinstanceid": "c1",
                "minute_ts": 0,
                "nodeid_weights": {"n1": 1e308, "n2": 1e308},
                "instance_cpu_usage": 1e308,
                "instance_memory_usage": 1e308,
            },
            {
                "msname": "svc_a",
                "msinstanceid": "c2",
                "minute_ts": 0,
                "nodeid": "n2",
                "instance_cpu_usage": 1e308,
                "instance_memory_usage": 1e308,
            },
        ],
        node_minute_rows=[
            {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 1e308, "node_memory_usage": 1e308},
            {"nodeid": "n2", "minute_ts": 0, "node_cpu_usage": 1e308, "node_memory_usage": 1e308},
        ],
    )
    row = grid[0]
    for field in (
        "mean_instance_cpu_usage",
        "mean_instance_memory_usage",
        "mean_host_cpu_usage",
        "mean_host_memory_usage",
    ):
        assert row[field] is not None
        assert math.isfinite(row[field])
        assert row[field] == pytest.approx(1e308)
