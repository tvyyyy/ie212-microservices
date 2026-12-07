"""Opaque-box E2E tests for Feature T20: Gold service-minute index & 30s->60s alignment."""

from __future__ import annotations

import math

import pytest

from ie212.gold.labels import compute_service_minute_labels
from ie212.gold.service_minute import align_30s_to_60s, build_service_minute_index


# ---------------------------------------------------------------------------
# Tier 1: Happy-Path Tests (6 test functions)
# ---------------------------------------------------------------------------


def test_t20_t1_align_30s_to_60s_complete_and_partial_minutes() -> None:
    rows = [
        {"timestamp": 0, "nodeid": "n1", "node_cpu_usage": 0.20, "node_memory_usage": 0.40},
        {"timestamp": 30_000, "nodeid": "n1", "node_cpu_usage": 0.40, "node_memory_usage": 0.60},
        {"timestamp": 60_000, "nodeid": "n1", "node_cpu_usage": 0.50, "node_memory_usage": 0.50},
        {"timestamp": 90_000, "nodeid": "n1", "node_cpu_usage": 0.70, "node_memory_usage": 0.70},
        {"timestamp": 120_000, "nodeid": "n1", "node_cpu_usage": 0.90, "node_memory_usage": 0.80},
    ]
    aligned, stats = align_30s_to_60s(
        rows,
        entity_keys=("nodeid",),
        value_columns=("node_cpu_usage", "node_memory_usage"),
    )
    assert stats["is_unique_key"] is True
    assert stats["output_minute_row_count"] == 3
    assert stats["partial_minute_count"] == 1

    by_min = {r["minute_ts"]: r for r in aligned}
    assert by_min[0]["node_cpu_usage"] == pytest.approx(0.30)
    assert by_min[0]["is_partial_minute"] is False
    assert by_min[0]["half_window_sample_count"] == 2

    assert by_min[60_000]["node_cpu_usage"] == pytest.approx(0.60)
    assert by_min[60_000]["is_partial_minute"] is False

    assert by_min[120_000]["node_cpu_usage"] == pytest.approx(0.90)
    assert by_min[120_000]["is_partial_minute"] is True
    assert by_min[120_000]["half_window_sample_count"] == 1


def test_t20_t1_container_count_weighted_host_aggregation() -> None:
    # 3 containers on n1 (cpu 0.20) + 1 container on n2 (cpu 0.80) -> weighted mean 0.35
    res_rows = [
        {"msname": "svc_a", "msinstanceid": "c1", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.1, "instance_memory_usage": 0.2},
        {"msname": "svc_a", "msinstanceid": "c2", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.1, "instance_memory_usage": 0.2},
        {"msname": "svc_a", "msinstanceid": "c3", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.1, "instance_memory_usage": 0.2},
        {"msname": "svc_a", "msinstanceid": "c4", "minute_ts": 0, "nodeid": "n2", "instance_cpu_usage": 0.3, "instance_memory_usage": 0.4},
    ]
    node_rows = [
        {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.20, "node_memory_usage": 0.40},
        {"nodeid": "n2", "minute_ts": 0, "node_cpu_usage": 0.80, "node_memory_usage": 0.80},
    ]
    grid, _stats = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=res_rows,
        node_minute_rows=node_rows,
    )
    assert len(grid) == 1
    row = grid[0]
    assert row["container_count"] == 4
    assert row["host_count"] == 2
    assert row["host_ids"] == ["n1", "n2"]
    assert row["mean_host_cpu_usage"] == pytest.approx(0.35)
    assert row["mean_host_memory_usage"] == pytest.approx(0.50)


def test_t20_t1_complete_grid_zero_fanout_and_label_preservation() -> None:
    metric_rows = []
    for m in range(6):
        ts = m * 60_000
        # svc_1: valid traffic except minute 2 zero denominator
        metric_rows.append({"timestamp": ts, "msname": "svc_1", "msinstanceid": "c1", "metric": "providerRPC_MCR", "value": 0.0 if m == 2 else 100.0})
        metric_rows.append({"timestamp": ts, "msname": "svc_1", "msinstanceid": "c1", "metric": "providerRPC_RT", "value": 15.0 + m})
        # svc_2: valid everywhere except missing minute 4
        if m != 4:
            metric_rows.append({"timestamp": ts, "msname": "svc_2", "msinstanceid": "c2", "metric": "providerRPC_MCR", "value": 50.0})
            metric_rows.append({"timestamp": ts, "msname": "svc_2", "msinstanceid": "c2", "metric": "providerRPC_RT", "value": 25.0})

    labels = compute_service_minute_labels(metric_rows)
    grid, stats = build_service_minute_index(
        services=["svc_1", "svc_2", "svc_3"],
        min_minute_ts=0,
        max_minute_ts=4 * 60_000,
        label_rows=labels,
    )
    assert stats["expected_grid_rows"] == 15
    assert stats["actual_grid_rows"] == 15
    assert stats["row_multiplication_factor"] == 1.0
    assert stats["is_unique_service_minute"] is True

    by_key = {(r["service_id"], r["minute_ts"]): r for r in grid}
    # Propagated label contract fields (T20 <-> T24)
    r_zero = by_key[("svc_1", 60_000)]
    assert r_zero["target_minute"] == 120_000
    assert r_zero["total_provider_rpc_mcr"] == 100.0
    assert r_zero["label_status"] == "valid"
    assert r_zero["has_valid_target"] is False
    assert r_zero["target_missing_reason"] == "target_zero_denominator"

    r_gap = by_key[("svc_2", 180_000)]
    assert r_gap["target_minute"] == 240_000
    assert r_gap["has_valid_target"] is False
    assert r_gap["target_missing_reason"] == "missing_next_minute"


def test_t20_t1_multi_container_per_service_and_unmapped_service_nulls() -> None:
    res_rows = [
        {"msname": "svc_a", "msinstanceid": "c1", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.2, "instance_memory_usage": 0.4},
        {"msname": "svc_a", "msinstanceid": "c2", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.6, "instance_memory_usage": 0.8},
    ]
    node_rows = [{"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.5, "node_memory_usage": 0.5}]
    grid, _ = build_service_minute_index(
        services=["svc_a", "svc_idle"],
        min_minute_ts=0,
        max_minute_ts=60_000,
        resource_minute_rows=res_rows,
        node_minute_rows=node_rows,
    )
    by_key = {(r["service_id"], r["minute_ts"]): r for r in grid}
    assert by_key[("svc_a", 0)]["mean_instance_cpu_usage"] == pytest.approx(0.4)
    assert by_key[("svc_a", 0)]["mean_instance_memory_usage"] == pytest.approx(0.6)

    idle = by_key[("svc_idle", 60_000)]
    assert idle["container_count"] == 0
    assert idle["host_count"] == 0
    assert idle["has_resource_mapping"] is False
    assert idle["has_host_mapping"] is False
    assert idle["mean_instance_cpu_usage"] is None
    assert idle["mean_host_cpu_usage"] is None


def test_t20_t1_passthrough_single_host_preserved() -> None:
    msres_raw = [
        {"msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.2, "instance_memory_usage": 0.3, "timestamp": 0},
        {"msname": "svc_a", "msinstanceid": "c1", "nodeid": "n1", "instance_cpu_usage": 0.4, "instance_memory_usage": 0.5, "timestamp": 30_000},
    ]
    res_min, _ = align_30s_to_60s(
        msres_raw,
        entity_keys=("msname", "msinstanceid"),
        value_columns=("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    assert res_min[0]["nodeid"] == "n1"
    assert res_min[0]["nodeid_ambiguous_in_minute"] is False

    grid, stats = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=res_min,
        node_minute_rows=[{"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.45, "node_memory_usage": 0.55}],
    )
    assert stats["matched_host_minutes"] == 1
    assert grid[0]["mean_host_cpu_usage"] == pytest.approx(0.45)


def test_t20_t1_duplicate_node_and_container_minute_keys_ignored_cleanly() -> None:
    res_rows = [
        {"msname": "svc_a", "msinstanceid": "c1", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.2, "instance_memory_usage": 0.3},
        {"msname": "svc_a", "msinstanceid": "c1", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": 0.9, "instance_memory_usage": 0.9},
    ]
    node_rows = [
        {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.4, "node_memory_usage": 0.5},
        {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.9, "node_memory_usage": 0.9},
    ]
    grid, stats = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=res_rows,
        node_minute_rows=node_rows,
    )
    assert stats["duplicate_node_keys_ignored"] == 1
    assert stats["duplicate_container_keys_ignored"] == 1
    assert stats["row_multiplication_factor"] == 1.0
    assert stats["is_unique_service_minute"] is True
    assert len(grid) == 1


# ---------------------------------------------------------------------------
# Tier 2: Boundary, Negative & Corner-Case Tests (6 test functions)
# ---------------------------------------------------------------------------


def test_t20_t2_nan_and_inf_values_guarded_by_isfinite() -> None:
    raw_30s = [
        {"timestamp": 0, "nodeid": "n1", "node_cpu_usage": float("nan"), "node_memory_usage": 0.4},
        {"timestamp": 30_000, "nodeid": "n1", "node_cpu_usage": 0.6, "node_memory_usage": float("inf")},
        {"timestamp": 0, "nodeid": "n_all_bad", "node_cpu_usage": float("-inf"), "node_memory_usage": float("nan")},
    ]
    aligned, _ = align_30s_to_60s(raw_30s, ("nodeid",), ("node_cpu_usage", "node_memory_usage"))
    by_n = {r["nodeid"]: r for r in aligned}
    assert by_n["n1"]["node_cpu_usage"] == pytest.approx(0.6)
    assert by_n["n1"]["node_memory_usage"] == pytest.approx(0.4)
    assert by_n["n_all_bad"]["node_cpu_usage"] is None
    assert by_n["n_all_bad"]["node_memory_usage"] is None

    # Also guard direct build_service_minute_index inputs against NaN/Inf poisoning
    res_rows = [
        {"msname": "svc_a", "msinstanceid": "c1", "minute_ts": 0, "nodeid": "n1", "instance_cpu_usage": float("nan"), "instance_memory_usage": 0.2},
        {"msname": "svc_a", "msinstanceid": "c2", "minute_ts": 0, "nodeid": "n2", "instance_cpu_usage": 0.4, "instance_memory_usage": float("inf")},
    ]
    node_rows = [
        {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": float("nan"), "node_memory_usage": 0.3},
        {"nodeid": "n2", "minute_ts": 0, "node_cpu_usage": 0.5, "node_memory_usage": float("-inf")},
    ]
    grid, _ = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=res_rows,
        node_minute_rows=node_rows,
    )
    row = grid[0]
    for col in (
        "mean_instance_cpu_usage",
        "mean_instance_memory_usage",
        "mean_host_cpu_usage",
        "mean_host_memory_usage",
    ):
        assert row[col] is not None and math.isfinite(row[col]), f"{col} poisoned by non-finite input: {row[col]}"


def test_t20_t2_repeated_00_half_window_deduplicated_before_averaging() -> None:
    rows = [
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 0, "nodeid": "n1", "instance_cpu_usage": 0.20, "instance_memory_usage": 0.20},
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 0, "nodeid": "n1", "instance_cpu_usage": 0.20, "instance_memory_usage": 0.20},
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 30_000, "nodeid": "n1", "instance_cpu_usage": 0.80, "instance_memory_usage": 0.80},
    ]
    aligned, stats = align_30s_to_60s(
        rows,
        entity_keys=("msname", "msinstanceid"),
        value_columns=("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    assert len(aligned) == 1
    assert stats["duplicate_half_window_groups"] >= 1
    assert aligned[0]["half_window_sample_count"] == 2
    assert aligned[0]["instance_cpu_usage"] == pytest.approx(0.50)
    assert aligned[0]["instance_memory_usage"] == pytest.approx(0.50)


def test_t20_t2_mid_minute_host_migration_no_lookup_miss() -> None:
    raw = [
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 0, "nodeid": "n1", "instance_cpu_usage": 0.3, "instance_memory_usage": 0.3},
        {"msname": "svc_a", "msinstanceid": "c1", "timestamp": 30_000, "nodeid": "n2", "instance_cpu_usage": 0.5, "instance_memory_usage": 0.5},
    ]
    res_min, _ = align_30s_to_60s(
        raw,
        entity_keys=("msname", "msinstanceid"),
        value_columns=("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    assert res_min[0]["nodeid_ambiguous_in_minute"] is True

    node_rows = [
        {"nodeid": "n1", "minute_ts": 0, "node_cpu_usage": 0.40, "node_memory_usage": 0.20},
        {"nodeid": "n2", "minute_ts": 0, "node_cpu_usage": 0.80, "node_memory_usage": 0.60},
    ]
    grid, _ = build_service_minute_index(
        services=["svc_a"],
        min_minute_ts=0,
        max_minute_ts=0,
        resource_minute_rows=res_min,
        node_minute_rows=node_rows,
    )
    row = grid[0]
    assert row["has_host_mapping"] is True
    assert row["host_count"] == 2
    assert row["host_ids"] == ["n1", "n2"]
    assert row["mean_host_cpu_usage"] == pytest.approx(0.60)


def test_t20_t2_misaligned_min_minute_ts_raises_value_error() -> None:
    with pytest.raises(ValueError):
        build_service_minute_index(
            services=["svc_a"],
            min_minute_ts=30_000,
            max_minute_ts=150_000,
            minute_step_ms=60_000,
        )

    with pytest.raises(ValueError):
        build_service_minute_index(
            services=["svc_a"],
            min_minute_ts=120_000,
            max_minute_ts=60_000,
            minute_step_ms=60_000,
        )


def test_t20_t2_misaligned_30s_cadence_rows_excluded_and_counted() -> None:
    rows = [
        {"timestamp": 0, "nodeid": "n1", "node_cpu_usage": 0.2, "node_memory_usage": 0.2},
        {"timestamp": 15_000, "nodeid": "n1", "node_cpu_usage": 0.99, "node_memory_usage": 0.99},
        {"timestamp": 30_000, "nodeid": "n1", "node_cpu_usage": 0.4, "node_memory_usage": 0.4},
        {"timestamp": 45_000, "nodeid": "n1", "node_cpu_usage": 0.99, "node_memory_usage": 0.99},
    ]
    aligned, stats = align_30s_to_60s(rows, ("nodeid",), ("node_cpu_usage", "node_memory_usage"))
    assert stats["misaligned_row_count"] == 2
    assert aligned[0]["node_cpu_usage"] == pytest.approx(0.3)


def test_t20_t2_empty_services_or_all_missing_mappings_preserves_invariants() -> None:
    empty_grid, empty_stats = build_service_minute_index([], min_minute_ts=0, max_minute_ts=60_000)
    assert empty_grid == []
    assert empty_stats["row_multiplication_factor"] == 1.0
    assert empty_stats["is_unique_service_minute"] is True

    grid, stats = build_service_minute_index(["svc_x"], min_minute_ts=0, max_minute_ts=60_000)
    assert len(grid) == 2
    assert stats["row_multiplication_factor"] == 1.0
    assert grid[0]["has_valid_target"] is False
    assert grid[0]["target_minute"] == 60_000
    assert grid[1]["target_minute"] == 120_000
