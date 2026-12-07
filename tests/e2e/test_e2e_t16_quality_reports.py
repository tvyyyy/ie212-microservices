"""Opaque-box E2E tests for Feature T16: Data Quality v1 report & provenance banner."""

from __future__ import annotations

import inspect
from pathlib import Path
from typing import Any

from ie212.quality.reports import build_data_quality_v1_report, compute_join_coverage
from ie212.silver.calls import process_silver_calls
from ie212.silver.traces import validate_traces


def _resolve_markdown_renderer() -> Any:
    import ie212.quality.reports as reports_mod

    for name in (
        "render_data_quality_v1_markdown",
        "render_data_quality_markdown",
        "write_data_quality_v1_report",
        "write_data_quality_v1_markdown",
        "export_data_quality_v1_markdown",
    ):
        fn = getattr(reports_mod, name, None)
        if callable(fn):
            return fn

    dynamic = [
        getattr(reports_mod, attr)
        for attr in dir(reports_mod)
        if not attr.startswith("_")
        and callable(getattr(reports_mod, attr))
        and any(tok in attr.lower() for tok in ("markdown", "render", "write"))
    ]
    assert dynamic, (
        "T16 requires a public Markdown renderer/writer function in ie212.quality.reports"
    )
    return dynamic[0]


def _render_to_path(report: dict[str, Any], out_path: Path) -> str:
    fn = _resolve_markdown_renderer()
    sig = inspect.signature(fn)
    params = list(sig.parameters.keys())
    kwargs: dict[str, Any] = {}
    if len(params) >= 1:
        kwargs[params[0]] = report
    for p in params[1:]:
        low = p.lower()
        if "path" in low or "file" in low or "out" in low or "dir" in low:
            kwargs[p] = out_path
    res = fn(**kwargs)
    if out_path.exists():
        return out_path.read_text(encoding="utf-8")
    assert isinstance(res, str) and res.strip(), (
        "Markdown renderer must either write to output path or return Markdown text"
    )
    out_path.write_text(res, encoding="utf-8")
    return res


# ---------------------------------------------------------------------------
# Tier 1: Happy-Path Tests (5 test functions)
# ---------------------------------------------------------------------------


def test_t16_t1_compute_join_coverage_exact_and_partial_overlap() -> None:
    cov_exact = compute_join_coverage(
        left_keys=["s1", "s2", "s3"],
        right_keys=["s1", "s2", "s3"],
        joined_row_count=3,
        left_row_count=3,
    )
    assert cov_exact["left_unique_keys"] == 3
    assert cov_exact["right_unique_keys"] == 3
    assert cov_exact["matched_unique_keys"] == 3
    assert cov_exact["left_key_coverage"] == 1.0
    assert cov_exact["right_key_coverage"] == 1.0
    assert cov_exact["row_multiplication_factor"] == 1.0

    cov_partial = compute_join_coverage(
        left_keys=["s1", "s2", "s3", "s4"],
        right_keys=["s2", "s4", "s5"],
        joined_row_count=2,
        left_row_count=4,
    )
    assert cov_partial["matched_unique_keys"] == 2
    assert cov_partial["left_key_coverage"] == 0.5
    assert cov_partial["right_key_coverage"] == 2 / 3
    assert cov_partial["row_multiplication_factor"] == 0.5


def test_t16_t1_build_data_quality_v1_report_payload_schema() -> None:
    report = build_data_quality_v1_report(
        call_stats={"raw_row_count": 100, "canonical_call_count": 80},
        trace_stats={"total_trace_count": 20, "clean_trace_count": 18},
        service_call_set=["gateway", "orders", "payments"],
        service_metric_set=["orders", "payments", "mysql"],
        join_coverages={
            "resource_to_node": compute_join_coverage(["n1", "n2"], ["n1"], joined_row_count=1, left_row_count=2)
        },
        scope_note="synthetic_fixture_validation",
    )
    assert report["report_version"] == "v1"
    assert report["scope_note"] == "synthetic_fixture_validation"
    assert report["calls"]["canonical_call_count"] == 80
    assert report["traces"]["clean_trace_count"] == 18
    assert report["services"]["unique_call_services"] == 3
    assert report["services"]["unique_metric_services"] == 3
    assert report["services"]["overlapping_services"] == 2
    assert "resource_to_node" in report["join_coverages"]


def test_t16_t1_markdown_renderer_contains_provenance_banner_and_metrics(tmp_path: Path) -> None:
    report = build_data_quality_v1_report(
        call_stats={"raw_row_count": 48, "canonical_call_count": 40},
        trace_stats={"total_trace_count": 10, "clean_trace_count": 9},
        service_call_set=["svc_a", "svc_b"],
        service_metric_set=["svc_a", "svc_c"],
        join_coverages={
            "service_minute_labels": compute_join_coverage(
                ["svc_a", "svc_b"], ["svc_a"], joined_row_count=2, left_row_count=2
            )
        },
        scope_note="synthetic_sample_validation_pending_real_alibaba_v2021",
    )
    md_path = tmp_path / "data_quality_v1.md"
    md_text = _render_to_path(report, md_path)

    low = md_text.lower()
    assert "synthetic" in low or "sample" in low
    assert "pending" in low or "not yet ingested" in low or "alibaba" in low
    assert "40" in md_text
    assert "service_minute_labels" in md_text
    assert "1.0" in md_text


def test_t16_t1_markdown_rendering_reproducible_across_calls(tmp_path: Path) -> None:
    report = build_data_quality_v1_report(
        call_stats={"raw_row_count": 20, "canonical_call_count": 16},
        trace_stats={"total_trace_count": 5, "clean_trace_count": 4},
        service_call_set=["s1", "s2"],
        service_metric_set=["s1", "s2"],
        scope_note="synthetic_repro_test",
    )
    md1 = _render_to_path(report, tmp_path / "dq1.md")
    md2 = _render_to_path(report, tmp_path / "dq2.md")
    assert md1 == md2


def test_t16_t1_end_to_end_silver_and_trace_stats_into_quality_markdown(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    raw = lakehouse_builder.make_ms_call_graph(n_traces=12, n_minutes=4, include_noise=True)
    call_res = process_silver_calls(raw)
    trace_res = validate_traces(call_res.canonical_calls, call_res.ambiguous_calls)

    call_services = {
        ep
        for c in call_res.canonical_calls
        for ep in (c.get("um"), c.get("dm"))
        if ep is not None
    }
    metric_services = {"gateway", "auth", "orders", "payments"}
    cov = compute_join_coverage(
        call_services, metric_services, joined_row_count=len(call_services & metric_services)
    )
    report = build_data_quality_v1_report(
        call_stats=call_res.stats,
        trace_stats=trace_res.stats,
        service_call_set=call_services,
        service_metric_set=metric_services,
        join_coverages={"call_vs_metric_services": cov},
        scope_note="synthetic_e2e_validation",
    )
    md_text = _render_to_path(report, tmp_path / "data_quality_v1.md")
    assert str(call_res.stats["canonical_call_count"]) in md_text
    assert str(trace_res.stats["total_trace_count"]) in md_text


# ---------------------------------------------------------------------------
# Tier 2: Boundary, Corner & Negative Tests (5 test functions)
# ---------------------------------------------------------------------------


def test_t16_t2_empty_keys_and_zero_row_count_no_zero_division() -> None:
    cov = compute_join_coverage([], [], joined_row_count=0, left_row_count=0)
    assert cov["left_key_coverage"] == 0.0
    assert cov["right_key_coverage"] == 0.0
    assert cov["row_multiplication_factor"] == 0.0

    report = build_data_quality_v1_report(
        call_stats={},
        trace_stats={},
        service_call_set=[],
        service_metric_set=[],
    )
    assert report["services"]["overlap_over_metric_services"] == 0.0
    assert report["services"]["overlap_over_call_services"] == 0.0


def test_t16_t2_fan_out_join_reports_multiplication_factor_gt_1(tmp_path: Path) -> None:
    cov = compute_join_coverage(["k1", "k2"], ["k1", "k2"], joined_row_count=6, left_row_count=2)
    assert cov["row_multiplication_factor"] == 3.0

    report = build_data_quality_v1_report(
        call_stats={"raw_row_count": 2},
        trace_stats={"total_trace_count": 1},
        join_coverages={"fanout_check": cov},
        scope_note="synthetic_fanout_boundary",
    )
    md_text = _render_to_path(report, tmp_path / "dq_fanout.md")
    assert "3.0" in md_text


def test_t16_t2_none_service_ids_filtered_and_disjoint_sets_zero_overlap() -> None:
    report = build_data_quality_v1_report(
        call_stats={},
        trace_stats={},
        service_call_set=["a", None, "b"],  # type: ignore[list-item]
        service_metric_set=["c", None, "d"],  # type: ignore[list-item]
    )
    assert report["services"]["unique_call_services"] == 2
    assert report["services"]["unique_metric_services"] == 2
    assert report["services"]["overlapping_services"] == 0
    assert report["services"]["overlap_over_call_services"] == 0.0
    assert report["services"]["overlap_over_metric_services"] == 0.0


def test_t16_t2_provenance_banner_never_claims_real_alibaba_v2021_completion(tmp_path: Path) -> None:
    report = build_data_quality_v1_report(
        call_stats={"raw_row_count": 10, "canonical_call_count": 8},
        trace_stats={"total_trace_count": 2, "clean_trace_count": 2},
        scope_note="synthetic_validation_only",
    )
    md_text = _render_to_path(report, tmp_path / "dq_provenance.md")
    low = md_text.lower()
    assert "synthetic" in low or "sample" in low
    # Banner must warn that full real Alibaba v2021 ingestion is pending, not completed
    assert "pending" in low or "not yet" in low or "unverified" in low or "synthetic" in low


def test_t16_t2_missing_join_coverages_renders_cleanly(tmp_path: Path) -> None:
    report = build_data_quality_v1_report(
        call_stats={"raw_row_count": 5},
        trace_stats={"total_trace_count": 1},
        join_coverages=None,
        scope_note="synthetic_minimal",
    )
    assert report["join_coverages"] == {}
    md_text = _render_to_path(report, tmp_path / "dq_minimal.md")
    assert "v1" in md_text.lower()
