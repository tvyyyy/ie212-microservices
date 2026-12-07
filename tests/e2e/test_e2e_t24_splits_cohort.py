"""Opaque-box E2E tests for Feature T24: Chronological splits, train_only graph & common cohort."""

from __future__ import annotations

from pathlib import Path

import pytest

from ie212.gold.splits import (
    assign_split_and_warmup_flags,
    build_common_cohort,
    compute_temporal_split_boundaries,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCS_DIR = REPO_ROOT / "docs"
MINUTE_MS = 60_000


# ---------------------------------------------------------------------------
# Tier 1: Happy-Path Tests (5 test functions)
# ---------------------------------------------------------------------------


def test_t24_t1_chronological_70_15_15_split_and_warmup_720m() -> None:
    target_minutes = [(i + 1) * MINUTE_MS for i in range(720)]
    b = compute_temporal_split_boundaries(
        target_minutes,
        train_ratio=0.70,
        val_ratio=0.15,
        test_ratio=0.15,
        warmup_minutes=180,
        warmup_fraction_fallback=0.35,
    )
    assert b.total_unique_minutes == 720
    assert b.train_minute_count == 504
    assert b.val_minute_count == 108
    assert b.test_minute_count == 108
    assert b.warmup_minute_count == 180
    assert b.graph_warmup_end_minute == 180 * MINUTE_MS
    assert b.train_end_minute == 504 * MINUTE_MS
    assert b.val_end_minute == 612 * MINUTE_MS
    assert b.graph_warmup_end_minute < b.train_end_minute < b.val_end_minute < b.max_target_minute


def test_t24_t1_warmup_fraction_fallback_on_short_window() -> None:
    target_minutes = [(i + 1) * MINUTE_MS for i in range(40)]
    b = compute_temporal_split_boundaries(
        target_minutes,
        warmup_minutes=180,
        warmup_fraction_fallback=0.35,
    )
    assert b.train_minute_count == 28
    assert b.warmup_minute_count == round(28 * 0.35)
    assert 1 <= b.warmup_minute_count < b.train_minute_count


def test_t24_t1_filter_calls_for_train_only_graph_retains_pre_warmup_calls() -> None:
    from ie212.gold.splits import filter_calls_for_train_only_graph

    target_minutes = [(i + 1) * MINUTE_MS for i in range(20)]
    b = compute_temporal_split_boundaries(target_minutes, warmup_minutes=5)
    calls = [
        {"traceid": "t1", "timestamp_ms": 0, "um": "gw", "dm": "auth", "rpctype": "http"},
        {"traceid": "t2", "timestamp_ms": b.graph_warmup_end_minute - 1, "um": "auth", "dm": "db", "rpctype": "db"},
        {"traceid": "t3", "timestamp_ms": b.graph_warmup_end_minute, "um": "auth", "dm": "future", "rpctype": "rpc"},
        {"traceid": "t4", "timestamp_ms": b.val_end_minute, "um": "gw", "dm": "canary", "rpctype": "rpc"},
    ]
    filtered, filter_stats = filter_calls_for_train_only_graph(calls, b)
    kept_ids = {c["traceid"] for c in filtered}
    assert kept_ids == {"t1", "t2"}
    assert filter_stats["retained_call_count"] == 2
    assert all(int(c["timestamp_ms"]) < b.graph_warmup_end_minute for c in filtered)


def test_t24_t1_unseen_service_flagging_without_future_peeking() -> None:
    target_minutes = [(i + 1) * MINUTE_MS for i in range(10)]
    b = compute_temporal_split_boundaries(target_minutes, warmup_minutes=2)
    rows = [
        {"service_id": "svc_a", "forecast_origin_minute": m - MINUTE_MS, "target_minute": m}
        for m in target_minutes
    ] + [
        {"service_id": "svc_b", "forecast_origin_minute": m - MINUTE_MS, "target_minute": m}
        for m in target_minutes
    ]
    flagged, counts = assign_split_and_warmup_flags(rows, b, train_graph_services={"svc_a"})
    assert counts["unseen_rows"] == 10
    for r in flagged:
        if r["service_id"] == "svc_a":
            assert r["is_unseen_in_train_graph"] is False
        else:
            assert r["is_unseen_in_train_graph"] is True


def test_t24_t1_common_cohort_exact_intersection_and_stepwise_loss_log() -> None:
    rows = [
        # Dropped: invalid target
        {"service_id": "s1", "target_minute": 60_000, "split": "train", "has_valid_target": False, "has_features_a": True, "has_features_b": True, "has_features_c": True},
        # Dropped: train_warmup
        {"service_id": "s1", "target_minute": 120_000, "split": "train_warmup", "has_valid_target": True, "has_features_a": True, "has_features_b": True, "has_features_c": True},
        # Dropped: missing A
        {"service_id": "s1", "target_minute": 180_000, "split": "train", "has_valid_target": True, "has_features_a": False, "has_features_b": True, "has_features_c": True},
        # Dropped: missing B
        {"service_id": "s2", "target_minute": 180_000, "split": "train", "has_valid_target": True, "has_features_a": True, "has_features_b": False, "has_features_c": True},
        # Dropped: missing C
        {"service_id": "s2", "target_minute": 240_000, "split": "validation", "has_valid_target": True, "has_features_a": True, "has_features_b": True, "has_features_c": False},
        # Kept: passes all
        {"service_id": "s1", "target_minute": 240_000, "split": "validation", "has_valid_target": True, "has_features_a": True, "has_features_b": True, "has_features_c": True},
        {"service_id": "s3", "target_minute": 300_000, "split": "test", "has_valid_target": True, "has_features_a": True, "has_features_b": True, "has_features_c": True},
    ]
    cohort, loss = build_common_cohort(rows)
    assert [(r["service_id"], r["target_minute"]) for r in cohort] == [
        ("s1", 240_000),
        ("s3", 300_000),
    ]
    assert loss["total_rows"] == 7
    assert loss["dropped_invalid_target"] == 1
    assert loss["after_valid_target"] == 6
    assert loss["dropped_warmup"] == 1
    assert loss["after_exclude_warmup"] == 5
    assert loss["dropped_missing_A"] == 1
    assert loss["after_feature_set_A"] == 4
    assert loss["dropped_missing_B"] == 1
    assert loss["after_feature_set_B"] == 3
    assert loss["dropped_missing_C"] == 1
    assert loss["after_feature_set_C_common_cohort"] == 2
    assert loss["common_cohort_service_count"] == 2


# ---------------------------------------------------------------------------
# Tier 2: Boundary, Negative & Corner-Case Tests (6 test functions)
# ---------------------------------------------------------------------------


def test_t24_t2_train_only_graph_excludes_exact_boundary_timestamp() -> None:
    from ie212.gold.splits import filter_calls_for_train_only_graph

    target_minutes = [(i + 1) * MINUTE_MS for i in range(10)]
    b = compute_temporal_split_boundaries(target_minutes, warmup_minutes=3)
    calls = [
        {"traceid": "before", "timestamp_ms": b.graph_warmup_end_minute - 1},
        {"traceid": "exact_boundary", "timestamp_ms": b.graph_warmup_end_minute},
        {"traceid": "after", "timestamp_ms": b.graph_warmup_end_minute + 1},
    ]
    filtered, filter_stats = filter_calls_for_train_only_graph(calls, b)
    assert [c["traceid"] for c in filtered] == ["before"]
    assert filter_stats["excluded_at_boundary_count"] == 1


def test_t24_t2_missing_has_features_flag_drops_row_no_true_default() -> None:
    rows = [
        # Missing all three flags -> MUST be dropped (no silent True default)
        {"service_id": "s_missing_all", "target_minute": 180_000, "split": "train", "has_valid_target": True},
        # Missing B, C is None
        {"service_id": "s_missing_b", "target_minute": 180_000, "split": "train", "has_valid_target": True, "has_features_a": True, "has_features_c": None},
        # Missing C
        {"service_id": "s_missing_c", "target_minute": 180_000, "split": "train", "has_valid_target": True, "has_features_a": True, "has_features_b": True},
        # Valid explicit True across A, B, C
        {"service_id": "s_ok", "target_minute": 180_000, "split": "train", "has_valid_target": True, "has_features_a": True, "has_features_b": True, "has_features_c": True},
    ]
    cohort, loss = build_common_cohort(rows)
    assert [r["service_id"] for r in cohort] == ["s_ok"]
    assert loss["dropped_missing_A"] == 1
    assert loss["dropped_missing_B"] == 1
    assert loss["dropped_missing_C"] == 1


@pytest.mark.parametrize(("origin_ts", "target_ts"), [(120_000, 120_000), (180_000, 120_000)])
def test_t24_t2_forecast_origin_ge_target_minute_raises_value_error(
    origin_ts: int,
    target_ts: int,
) -> None:
    target_minutes = [(i + 1) * MINUTE_MS for i in range(10)]
    b = compute_temporal_split_boundaries(target_minutes, warmup_minutes=2)
    bad_rows = [
        {
            "service_id": "svc_a",
            "forecast_origin_minute": origin_ts,
            "target_minute": target_ts,
        }
    ]
    with pytest.raises(ValueError):
        assign_split_and_warmup_flags(bad_rows, b)


def test_t24_t2_invalid_split_ratios_or_too_few_minutes_raises_value_error() -> None:
    mins = [(i + 1) * MINUTE_MS for i in range(10)]
    with pytest.raises(ValueError, match="sum to 1.0"):
        compute_temporal_split_boundaries(mins, train_ratio=0.60, val_ratio=0.15, test_ratio=0.15)

    with pytest.raises(ValueError, match="at least 5"):
        compute_temporal_split_boundaries([60_000, 120_000, 180_000, 240_000])


def test_t24_t2_exact_split_boundary_assignment_at_train_and_val_ends() -> None:
    target_minutes = [(i + 1) * MINUTE_MS for i in range(20)]
    b = compute_temporal_split_boundaries(target_minutes, warmup_minutes=4)
    boundary_rows = [
        {"service_id": "s", "forecast_origin_minute": b.graph_warmup_end_minute - MINUTE_MS, "target_minute": b.graph_warmup_end_minute},
        {"service_id": "s", "forecast_origin_minute": b.graph_warmup_end_minute, "target_minute": b.graph_warmup_end_minute + MINUTE_MS},
        {"service_id": "s", "forecast_origin_minute": b.train_end_minute - MINUTE_MS, "target_minute": b.train_end_minute},
        {"service_id": "s", "forecast_origin_minute": b.train_end_minute, "target_minute": b.train_end_minute + MINUTE_MS},
        {"service_id": "s", "forecast_origin_minute": b.val_end_minute - MINUTE_MS, "target_minute": b.val_end_minute},
        {"service_id": "s", "forecast_origin_minute": b.val_end_minute, "target_minute": b.val_end_minute + MINUTE_MS},
    ]
    flagged, _ = assign_split_and_warmup_flags(boundary_rows, b)
    assert [r["split"] for r in flagged] == [
        "train_warmup",
        "train",
        "train",
        "validation",
        "validation",
        "test",
    ]


def test_t24_t2_empty_rows_cohort_and_docs_split_cohort_contract() -> None:
    cohort, loss = build_common_cohort([])
    assert cohort == []
    assert loss["total_rows"] == 0
    assert loss["common_cohort_service_count"] == 0

    doc_text = (DOCS_DIR / "split_cohort.md").read_text(encoding="utf-8")
    assert "descriptive_full_window" in doc_text
    assert "train_only" in doc_text
    assert "timestamp_ms <" in doc_text
    assert "forecast_origin_minute < target_minute" in doc_text
