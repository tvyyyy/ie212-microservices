"""Data quality and join-coverage diagnostics (T16).

Produces structured `data_quality_v1` reports and deterministic Markdown summaries
from Silver/Gold outputs with an explicit provenance banner separating synthetic/sample
validation outputs from pending full 12h real Alibaba v2021 ingestion.
"""

from __future__ import annotations

from pathlib import Path
import re
from typing import Any, Iterable, Mapping

_WINDOWS_DRIVE_PATH_RE = re.compile(r"[A-Za-z]:\\")


def _safe_ratio(numerator: int | float, denominator: int | float) -> float:
    if not denominator:
        return 0.0
    return float(numerator) / float(denominator)


def _format_int(value: Any) -> str:
    if value is None or isinstance(value, bool):
        return "N/A"
    return str(int(value))


def _format_rate(numerator: int | float, denominator: int | float) -> str:
    if not denominator:
        return "0.00% (0/0)"
    ratio = float(numerator) / float(denominator)
    return f"{ratio * 100.0:.2f}% ({numerator}/{denominator})"


def compute_join_coverage(
    left_keys: Iterable[Any],
    right_keys: Iterable[Any],
    joined_row_count: int,
    left_row_count: int | None = None,
) -> dict[str, Any]:
    """Measure key overlap coverage and row-multiplication factor for a join."""
    left_set = set(left_keys)
    right_set = set(right_keys)
    matched = left_set & right_set
    base_rows = left_row_count if left_row_count is not None else len(left_set)
    return {
        "left_unique_keys": len(left_set),
        "right_unique_keys": len(right_set),
        "matched_unique_keys": len(matched),
        "left_key_coverage": len(matched) / len(left_set) if left_set else 0.0,
        "right_key_coverage": len(matched) / len(right_set) if right_set else 0.0,
        "left_row_count": base_rows,
        "joined_row_count": joined_row_count,
        "row_multiplication_factor": (
            joined_row_count / base_rows if base_rows > 0 else 0.0
        ),
    }


def build_data_quality_v1_report(
    call_stats: Mapping[str, Any],
    trace_stats: Mapping[str, Any],
    service_call_set: Iterable[str] = (),
    service_metric_set: Iterable[str] = (),
    join_coverages: Mapping[str, Mapping[str, Any]] | None = None,
    scope_note: str = "unverified_scope",
    *,
    provenance: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble `reports/data_quality_v1` payload with explicit provenance and exclusions."""
    call_services = {s for s in service_call_set if s is not None}
    metric_services = {s for s in service_metric_set if s is not None}
    overlap = call_services & metric_services

    payload: dict[str, Any] = {
        "report_version": "v1",
        "scope_note": scope_note,
        "calls": dict(call_stats),
        "traces": dict(trace_stats),
        "services": {
            "unique_call_services": len(call_services),
            "unique_metric_services": len(metric_services),
            "overlapping_services": len(overlap),
            "overlap_over_metric_services": (
                len(overlap) / len(metric_services) if metric_services else 0.0
            ),
            "overlap_over_call_services": (
                len(overlap) / len(call_services) if call_services else 0.0
            ),
        },
        "join_coverages": {k: dict(v) for k, v in (join_coverages or {}).items()},
    }
    if provenance is not None:
        payload["provenance"] = dict(provenance)
    return payload


def _infer_is_synthetic(
    report: Mapping[str, Any],
    is_synthetic: bool | None,
    provenance_details: Mapping[str, Any] | None,
) -> bool:
    if is_synthetic is not None:
        return bool(is_synthetic)
    merged_prov: dict[str, Any] = {}
    if isinstance(report.get("provenance"), Mapping):
        merged_prov.update(report["provenance"])
    if provenance_details:
        merged_prov.update(provenance_details)
    src_type = str(merged_prov.get("data_source_type", "")).lower()
    if src_type in {"full_12h", "real_full_12h", "production"}:
        return False
    if src_type in {"synthetic", "synthetic_validation", "sample", "fixture"}:
        return True
    scope_note = str(report.get("scope_note", "")).lower()
    if "full_12h" in scope_note and "pending" not in scope_note and "synthetic" not in scope_note:
        return False
    return True


def render_data_quality_v1_markdown(
    report: Mapping[str, Any],
    *,
    is_synthetic: bool | None = None,
    provenance_details: Mapping[str, Any] | None = None,
) -> str:
    """Deterministically render a `data_quality_v1` report dict into Markdown."""
    scope_note = str(report.get("scope_note", "unverified_scope"))
    calls = report.get("calls", {})
    traces = report.get("traces", {})
    services = report.get("services", {})
    join_coverages = report.get("join_coverages", {})

    merged_prov: dict[str, Any] = {}
    if isinstance(report.get("provenance"), Mapping):
        merged_prov.update(report["provenance"])
    if provenance_details:
        merged_prov.update(provenance_details)

    synthetic_mode = _infer_is_synthetic(report, is_synthetic, provenance_details)

    lines: list[str] = [
        "# IE212 Data Quality Report v1",
        "",
    ]

    if synthetic_mode:
        lines.extend(
            [
                "> **PROVENANCE BANNER — SYNTHETIC / SAMPLE VALIDATION ONLY (REAL 12h INGESTION PENDING)**",
                ">",
                f"> - **Execution Scope:** `{scope_note}` (`data_source_type`: `{merged_prov.get('data_source_type', 'synthetic_or_sample')}`).",
                "> - **Real Dataset Status:** Full 12-hour Alibaba v2021 / CASPER Shuffled ingestion is **PENDING** and has **NOT** been executed for this artifact.",
                "> - **Non-Fabrication Guarantee:** All metrics below are computed deterministically from local synthetic/sample validation inputs and do NOT represent full 12-hour Alibaba v2021 cluster statistics.",
                "",
            ]
        )
    else:
        lines.extend(
            [
                "> **PROVENANCE BANNER — REAL DATASET RUN**",
                ">",
                f"> - **Execution Scope:** `{scope_note}` (`data_source_type`: `{merged_prov.get('data_source_type', 'real_dataset')}`).",
                "",
            ]
        )

    lines.extend(
        [
            "## 1. Scope & Provenance Metadata",
            "",
            "| Field | Value |",
            "|---|---|",
            f"| Report Version | `{report.get('report_version', 'v1')}` |",
            f"| Scope Note | `{scope_note}` |",
            f"| Synthetic / Sample Mode | `{synthetic_mode}` |",
            f"| Real 12h Dataset Ingestion | `{'PENDING' if synthetic_mode else 'COMPLETED'}` |",
        ]
    )
    for key in sorted(merged_prov.keys()):
        lines.append(f"| Provenance: `{key}` | `{merged_prov[key]}` |")
    lines.append("")

    raw_rows = int(calls.get("raw_row_count", 0) or 0)
    group_cnt = int(calls.get("group_count_traceid_rpcid", 0) or 0)
    canon_cnt = int(calls.get("canonical_call_count", 0) or 0)
    amb_rows = int(calls.get("ambiguous_row_count", 0) or 0)
    amb_groups = int(calls.get("ambiguous_group_count", 0) or 0)
    exact_dups = int(calls.get("exact_duplicates_collapsed", 0) or 0)
    paired_cnt = int(calls.get("paired_two_sided_count", 0) or 0)
    repaired_cnt = int(calls.get("repaired_endpoint_count", 0) or 0)
    sentinel_calls = int(calls.get("sentinel_call_count", 0) or 0)
    self_loop_calls = int(calls.get("self_loop_call_count", 0) or 0)
    invalid_dur_calls = int(calls.get("invalid_duration_call_count", 0) or 0)
    canon_cov = float(
        calls.get(
            "canonical_coverage_over_groups",
            _safe_ratio(group_cnt - amb_groups, group_cnt) if group_cnt else 0.0,
        )
    )

    lines.extend(
        [
            "## 2. Call Normalization & Deduplication Summary (T13)",
            "",
            "| Metric | Value |",
            "|---|---|",
            f"| Raw Call Rows | {raw_rows} |",
            f"| Candidate `(traceid, rpcid)` Groups | {group_cnt} |",
            f"| Exact Duplicates Collapsed | {exact_dups} |",
            f"| Canonical Calls | {canon_cnt} |",
            f"| Paired Two-Sided Calls | {paired_cnt} |",
            f"| Endpoint-Repaired Paired Calls | {repaired_cnt} |",
            f"| Ambiguous Rows (Excluded) | {amb_rows} |",
            f"| Ambiguous Groups (Excluded) | {amb_groups} |",
            f"| Canonical Group Coverage | {canon_cov * 100.0:.2f}% |",
            f"| Canonical Sentinel-Endpoint Calls | {_format_rate(sentinel_calls, canon_cnt)} |",
            f"| Canonical Self-Loop Calls | {_format_rate(self_loop_calls, canon_cnt)} |",
            f"| Canonical Invalid-Duration Calls | {_format_rate(invalid_dur_calls, canon_cnt)} |",
            "",
        ]
    )

    ambiguity_reasons = calls.get("ambiguity_reasons", {})
    if ambiguity_reasons:
        lines.extend(
            [
                "### Call Ambiguity Reasons",
                "",
                "| Reason | Group Count |",
                "|---|---|",
            ]
        )
        for reason in sorted(ambiguity_reasons.keys()):
            lines.append(f"| `{reason}` | {int(ambiguity_reasons[reason])} |")
        lines.append("")

    total_traces = int(traces.get("total_trace_count", 0) or 0)
    complete_traces = int(traces.get("structurally_complete_trace_count", 0) or 0)
    incomplete_traces = int(traces.get("incomplete_or_ambiguous_trace_count", 0) or 0)
    clean_traces = int(traces.get("clean_trace_count", 0) or 0)
    mismatch_traces = int(traces.get("traces_with_endpoint_mismatch", 0) or 0)
    sentinel_traces = int(traces.get("traces_with_sentinels", 0) or 0)
    multi_root_traces = int(traces.get("traces_with_multiple_roots", 0) or 0)
    proxy_root_traces = int(traces.get("traces_with_proxy_root", 0) or 0)

    lines.extend(
        [
            "## 3. Trace Validation & Structural Completeness (T14)",
            "",
            "| Metric | Value |",
            "|---|---|",
            f"| Total Traces | {total_traces} |",
            f"| Structurally Complete Traces | {_format_rate(complete_traces, total_traces)} |",
            f"| Incomplete or Ambiguous Traces | {_format_rate(incomplete_traces, total_traces)} |",
            f"| Clean Traces (Complete, Zero Mismatch, Zero Sentinel) | {_format_rate(clean_traces, total_traces)} |",
            f"| Traces with Parent-Child Endpoint Mismatch | {_format_rate(mismatch_traces, total_traces)} |",
            f"| Traces with Sentinel Endpoints | {_format_rate(sentinel_traces, total_traces)} |",
            f"| Traces with Multiple Roots | {_format_rate(multi_root_traces, total_traces)} |",
            f"| Traces with Non-`0` Proxy Root | {_format_rate(proxy_root_traces, total_traces)} |",
            f"| Min Call Timestamp (ms) | {_format_int(traces.get('min_timestamp_ms'))} |",
            f"| Max Call Timestamp (ms) | {_format_int(traces.get('max_timestamp_ms'))} |",
            "",
        ]
    )

    excl_reasons = traces.get("exclusion_reason_counts", {})
    struct_excl_reasons = traces.get("structural_exclusion_reason_counts", {})
    all_reason_keys = sorted(set(excl_reasons.keys()) | set(struct_excl_reasons.keys()))
    if all_reason_keys:
        lines.extend(
            [
                "### Trace Quality & Exclusion Reason Breakdown",
                "",
                "| Reason | Non-Clean Trace Count | Structural-Incomplete Count |",
                "|---|---|---|",
            ]
        )
        for reason in all_reason_keys:
            lines.append(
                f"| `{reason}` | {int(excl_reasons.get(reason, 0))} | {int(struct_excl_reasons.get(reason, 0))} |"
            )
        lines.append("")

    uniq_call_svc = int(services.get("unique_call_services", 0) or 0)
    uniq_metric_svc = int(services.get("unique_metric_services", 0) or 0)
    overlap_svc = int(services.get("overlapping_services", 0) or 0)
    ov_metric = float(services.get("overlap_over_metric_services", 0.0) or 0.0)
    ov_call = float(services.get("overlap_over_call_services", 0.0) or 0.0)

    lines.extend(
        [
            "## 4. Service Overlap Diagnostics",
            "",
            "| Metric | Value |",
            "|---|---|",
            f"| Unique Call Services | {uniq_call_svc} |",
            f"| Unique Metric Services | {uniq_metric_svc} |",
            f"| Overlapping Services | {overlap_svc} |",
            f"| Overlap / Metric Services | {ov_metric * 100.0:.2f}% |",
            f"| Overlap / Call Services | {ov_call * 100.0:.2f}% |",
            "",
        ]
    )

    lines.extend(["## 5. Join Coverage Diagnostics", ""])
    if join_coverages:
        lines.extend(
            [
                "| Join Name | Left Keys | Right Keys | Matched Keys | Left Coverage | Right Coverage | Joined Rows | Multiplication Factor |",
                "|---|---|---|---|---|---|---|---|",
            ]
        )
        for jname in sorted(join_coverages.keys()):
            jc = join_coverages[jname]
            lines.append(
                "| `{name}` | {lu} | {ru} | {mu} | {lc:.2f}% | {rc:.2f}% | {jr} | {mf:.4f} |".format(
                    name=jname,
                    lu=int(jc.get("left_unique_keys", 0) or 0),
                    ru=int(jc.get("right_unique_keys", 0) or 0),
                    mu=int(jc.get("matched_unique_keys", 0) or 0),
                    lc=float(jc.get("left_key_coverage", 0.0) or 0.0) * 100.0,
                    rc=float(jc.get("right_key_coverage", 0.0) or 0.0) * 100.0,
                    jr=int(jc.get("joined_row_count", 0) or 0),
                    mf=float(jc.get("row_multiplication_factor", 0.0) or 0.0),
                )
            )
        lines.append("")
    else:
        lines.extend(["No table-level join coverages were supplied for this run.", ""])

    if synthetic_mode:
        lines.extend(
            [
                "## 6. Pending Full 12h Real Alibaba v2021 Ingestion Checklist",
                "",
                "- [ ] Acquire 10-25% trace-complete CASPER Shuffled v2021 partitions (`doi:10.7910/DVN/RXIC9Z`, `seed=1217`) into Bronze Parquet.",
                "- [ ] Stream full 12h Alibaba OSS `Node`, `MSResource`, and `MSRTQps` archives into Bronze Parquet with checksum verification.",
                "- [ ] Re-run Silver call deduplication & trace validation (`scripts/run_silver.py`) across all Bronze partitions.",
                "- [ ] Regenerate `reports/data_quality/data_quality_v1.md` from real Bronze/Silver/Gold runs and update `scope_note` accordingly.",
                "",
            ]
        )

    rendered = "\n".join(lines)
    if _WINDOWS_DRIVE_PATH_RE.search(rendered):
        raise ValueError(
            "Local Windows drive-letter paths are forbidden in rendered data_quality_v1.md."
        )
    return rendered


def write_data_quality_v1_report(
    report: Mapping[str, Any],
    output_path: str | Path,
    *,
    is_synthetic: bool | None = None,
    provenance_details: Mapping[str, Any] | None = None,
) -> Path:
    """Render `data_quality_v1` report to Markdown and write atomically to `output_path`."""
    content = render_data_quality_v1_markdown(
        report,
        is_synthetic=is_synthetic,
        provenance_details=provenance_details,
    )
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(content, encoding="utf-8", newline="\n")
    return out


def build_synthetic_baseline_data_quality_v1_report() -> dict[str, Any]:
    """Build a deterministic synthetic baseline `data_quality_v1` report payload."""
    from ie212.silver.calls import process_silver_calls
    from ie212.silver.traces import validate_traces

    synthetic_raw_calls = [
        # Trace 1: clean paired depth-2 trace
        {
            "traceid": "syn_clean_1",
            "timestamp": 60_000,
            "rpcid": "0",
            "um": "gateway",
            "rpctype": "http",
            "dm": "api",
            "interface": "/checkout",
            "rt": 25.0,
        },
        {
            "traceid": "syn_clean_1",
            "timestamp": 60_002,
            "rpcid": "0",
            "um": "gateway",
            "rpctype": "http",
            "dm": "api",
            "interface": "/checkout",
            "rt": -24.0,
        },
        {
            "traceid": "syn_clean_1",
            "timestamp": 60_005,
            "rpcid": "0.1",
            "um": "api",
            "rpctype": "rpc",
            "dm": "orders",
            "interface": "createOrder",
            "rt": 12.0,
        },
        # Trace 2: proxy root "9" with sentinel endpoint on child
        {
            "traceid": "syn_sentinel_proxy_2",
            "timestamp": 120_000,
            "rpcid": "9",
            "um": "proxy_gw",
            "rpctype": "http",
            "dm": "auth",
            "interface": "/token",
            "rt": 8.0,
        },
        {
            "traceid": "syn_sentinel_proxy_2",
            "timestamp": 120_003,
            "rpcid": "9.1",
            "um": "auth",
            "rpctype": "mc",
            "dm": "(?)",
            "interface": "getSession",
            "rt": 1.5,
        },
        # Trace 3: parent-child endpoint mismatch
        {
            "traceid": "syn_mismatch_3",
            "timestamp": 180_000,
            "rpcid": "0",
            "um": "gateway",
            "rpctype": "http",
            "dm": "api",
            "interface": "/pay",
            "rt": 19.0,
        },
        {
            "traceid": "syn_mismatch_3",
            "timestamp": 180_004,
            "rpcid": "0.1",
            "um": "unexpected_svc",
            "rpctype": "db",
            "dm": "ledger_db",
            "interface": "insert",
            "rt": 5.0,
        },
        # Trace 4: missing parent (0.1.1 without 0.1)
        {
            "traceid": "syn_missing_parent_4",
            "timestamp": 240_000,
            "rpcid": "0",
            "um": "gateway",
            "rpctype": "http",
            "dm": "api",
            "interface": "/list",
            "rt": 11.0,
        },
        {
            "traceid": "syn_missing_parent_4",
            "timestamp": 240_003,
            "rpcid": "0.1.1",
            "um": "orders",
            "rpctype": "userDefined",
            "dm": "orders",
            "interface": "selfCheck",
            "rt": 2.0,
        },
    ]

    silver = process_silver_calls(synthetic_raw_calls)
    tv = validate_traces(silver.canonical_calls, silver.ambiguous_calls)

    service_call_set = {
        svc
        for call in tv.annotated_calls
        for svc in (call.get("um"), call.get("dm"))
        if svc is not None
    }
    service_metric_set = {"gateway", "api", "orders", "auth", "billing_metrics_only"}
    join_coverages = {
        "synthetic_service_call_vs_metric": compute_join_coverage(
            left_keys=sorted(service_call_set),
            right_keys=sorted(service_metric_set),
            joined_row_count=len(service_call_set & service_metric_set),
            left_row_count=len(service_call_set),
        )
    }
    provenance = {
        "data_source_type": "synthetic_validation",
        "real_dataset_ingestion_status": "pending_full_12h_ingestion",
        "seed": 1217,
        "generator": "ie212.quality.reports.build_synthetic_baseline_data_quality_v1_report",
    }
    return build_data_quality_v1_report(
        call_stats=silver.stats,
        trace_stats=tv.stats,
        service_call_set=service_call_set,
        service_metric_set=service_metric_set,
        join_coverages=join_coverages,
        scope_note="synthetic_validation_baseline",
        provenance=provenance,
    )
