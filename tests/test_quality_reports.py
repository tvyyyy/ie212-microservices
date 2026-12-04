"""Unit tests for data quality v1 report payload and Markdown renderer (T16)."""

from __future__ import annotations

from pathlib import Path
import re

import pytest

from ie212.quality.reports import (
    build_data_quality_v1_report,
    build_synthetic_baseline_data_quality_v1_report,
    compute_join_coverage,
    render_data_quality_v1_markdown,
    write_data_quality_v1_report,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_compute_join_coverage_normal_and_zero_division_guards() -> None:
    cov = compute_join_coverage(
        left_keys=["svc_a", "svc_b", "svc_c"],
        right_keys=["svc_b", "svc_c", "svc_d", "svc_e"],
        joined_row_count=6,
        left_row_count=3,
    )
    assert cov["left_unique_keys"] == 3
    assert cov["right_unique_keys"] == 4
    assert cov["matched_unique_keys"] == 2
    assert cov["left_key_coverage"] == pytest.approx(2 / 3)
    assert cov["right_key_coverage"] == pytest.approx(0.5)
    assert cov["row_multiplication_factor"] == pytest.approx(2.0)

    empty = compute_join_coverage([], [], joined_row_count=0, left_row_count=0)
    assert empty["left_key_coverage"] == 0.0
    assert empty["right_key_coverage"] == 0.0
    assert empty["row_multiplication_factor"] == 0.0


def test_build_and_render_data_quality_v1_deterministic_with_provenance() -> None:
    report = build_data_quality_v1_report(
        call_stats={
            "raw_row_count": 0,
            "group_count_traceid_rpcid": 0,
            "canonical_call_count": 0,
            "ambiguous_row_count": 0,
            "ambiguous_group_count": 0,
        },
        trace_stats={
            "total_trace_count": 0,
            "structurally_complete_trace_count": 0,
            "incomplete_or_ambiguous_trace_count": 0,
            "clean_trace_count": 0,
        },
        service_call_set=(),
        service_metric_set=(),
        scope_note="synthetic_empty_guard",
        provenance={"data_source_type": "synthetic", "seed": 1217},
    )
    assert report["report_version"] == "v1"
    assert report["services"]["overlap_over_metric_services"] == 0.0
    assert report["services"]["overlap_over_call_services"] == 0.0

    md_a = render_data_quality_v1_markdown(report)
    md_b = render_data_quality_v1_markdown(report)
    assert md_a == md_b
    assert "PROVENANCE BANNER" in md_a
    assert "SYNTHETIC / SAMPLE VALIDATION ONLY" in md_a
    assert "PENDING" in md_a
    assert "0.00%" in md_a


def test_render_rejects_local_windows_drive_paths() -> None:
    report = build_synthetic_baseline_data_quality_v1_report()
    with pytest.raises(ValueError, match="Windows drive-letter paths"):
        render_data_quality_v1_markdown(
            report,
            provenance_details={"local_host_dir": r"D:\DoAn\IE212\secret_local"},
        )


def test_checked_in_data_quality_v1_md_matches_reproducible_baseline(tmp_path: Path) -> None:
    baseline = build_synthetic_baseline_data_quality_v1_report()
    expected_md = render_data_quality_v1_markdown(baseline, is_synthetic=True)

    written = write_data_quality_v1_report(
        baseline,
        tmp_path / "data_quality_v1.md",
        is_synthetic=True,
    )
    assert written.read_text(encoding="utf-8") == expected_md

    repo_md_path = REPO_ROOT / "reports" / "data_quality" / "data_quality_v1.md"
    assert repo_md_path.is_file()
    repo_md = repo_md_path.read_text(encoding="utf-8")
    assert not re.search(r"[A-Za-z]:\\", repo_md)
    if "PROVENANCE BANNER — SYNTHETIC / SAMPLE VALIDATION ONLY" in repo_md:
        assert repo_md == expected_md
        assert "PENDING" in repo_md
    else:
        assert "PROVENANCE BANNER — REAL DATASET RUN" in repo_md
        assert "COMPLETED" in repo_md
        assert "PENDING" not in repo_md
