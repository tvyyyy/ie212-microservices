"""Trace structure validation and call-tree reconstruction for Silver calls (T14).

Detects missing root, multiple roots, proxy roots, missing parent `rpcid`,
parent-child endpoint inconsistencies (`parent.dm != child.um`), unresolved
ambiguity from `(traceid, rpcid)`, and sentinel endpoints.
Methodologically inspired by Casper (Huye et al., ICPE 2024) without claiming execution of
the standalone single-machine Casper tool.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
import math
import os
from pathlib import Path
import shutil
import tempfile
from typing import Any, Iterable, Mapping, Sequence
import uuid

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from ie212.silver.calls import CallProcessingConfig, process_silver_calls

SUPPORTED_CODECS: frozenset[str] = frozenset({"zstd", "snappy", "gzip", "none"})

_SOURCE_REF_STRUCT = pa.struct(
    [
        pa.field("source_file", pa.string()),
        pa.field("source_row_offset", pa.int64()),
    ]
)

ANNOTATED_CALL_SCHEMA = pa.schema(
    [
        pa.field("traceid", pa.string()),
        pa.field("rpcid", pa.string()),
        pa.field("timestamp_ms", pa.int64()),
        pa.field("rpctype", pa.string()),
        pa.field("is_known_rpctype", pa.bool_()),
        pa.field("interface", pa.string()),
        pa.field("um", pa.string()),
        pa.field("dm", pa.string()),
        pa.field("um_is_sentinel", pa.bool_()),
        pa.field("dm_is_sentinel", pa.bool_()),
        pa.field("has_sentinel_endpoint", pa.bool_()),
        pa.field("is_self_loop", pa.bool_()),
        pa.field("observation_side", pa.string()),
        pa.field("raw_rt_ms", pa.float64()),
        pa.field("caller_rt_ms", pa.float64()),
        pa.field("callee_rt_ms", pa.float64()),
        pa.field("other_rt_ms", pa.float64()),
        pa.field("is_zero_rt", pa.bool_()),
        pa.field("is_invalid_duration", pa.bool_()),
        pa.field("exclude_from_duration_summary", pa.bool_()),
        pa.field("exact_duplicate_count", pa.int64()),
        pa.field("observation_count", pa.int64()),
        pa.field("repaired_from_pair", pa.bool_()),
        pa.field("repaired_fields", pa.list_(pa.string())),
        pa.field("source_refs", pa.list_(_SOURCE_REF_STRUCT)),
        pa.field("parent_rpcid", pa.string()),
        pa.field("call_depth", pa.int64()),
        pa.field("is_valid_rpcid", pa.bool_()),
        pa.field("is_missing_parent", pa.bool_()),
        pa.field("is_parent_endpoint_mismatch", pa.bool_()),
        pa.field("is_duplicate_rpcid", pa.bool_()),
    ]
)

AMBIGUOUS_CALL_SCHEMA = pa.schema(
    [
        pa.field("traceid", pa.string()),
        pa.field("rpcid", pa.string()),
        pa.field("timestamp_ms", pa.int64()),
        pa.field("rpctype", pa.string()),
        pa.field("is_known_rpctype", pa.bool_()),
        pa.field("interface", pa.string()),
        pa.field("um", pa.string()),
        pa.field("dm", pa.string()),
        pa.field("um_is_sentinel", pa.bool_()),
        pa.field("dm_is_sentinel", pa.bool_()),
        pa.field("has_sentinel_endpoint", pa.bool_()),
        pa.field("is_self_loop", pa.bool_()),
        pa.field("observation_side", pa.string()),
        pa.field("raw_rt_ms", pa.float64()),
        pa.field("caller_rt_ms", pa.float64()),
        pa.field("callee_rt_ms", pa.float64()),
        pa.field("other_rt_ms", pa.float64()),
        pa.field("is_zero_rt", pa.bool_()),
        pa.field("is_invalid_duration", pa.bool_()),
        pa.field("exclude_from_duration_summary", pa.bool_()),
        pa.field("exact_duplicate_count", pa.int64()),
        pa.field("source_refs", pa.list_(_SOURCE_REF_STRUCT)),
        pa.field("ambiguity_reason", pa.string()),
        pa.field("group_size_after_exact_dedup", pa.int64()),
    ]
)

TRACE_VALIDATION_SCHEMA = pa.schema(
    [
        pa.field("traceid", pa.string()),
        pa.field("canonical_call_count", pa.int64()),
        pa.field("ambiguous_rpcid_count", pa.int64()),
        pa.field("has_root", pa.bool_()),
        pa.field("root_count", pa.int64()),
        pa.field("root_rpcids", pa.list_(pa.string())),
        pa.field("has_multiple_roots", pa.bool_()),
        pa.field("has_proxy_root", pa.bool_()),
        pa.field("missing_parent_count", pa.int64()),
        pa.field("malformed_rpcid_count", pa.int64()),
        pa.field("endpoint_mismatch_count", pa.int64()),
        pa.field("duplicate_rpcid_count", pa.int64()),
        pa.field("sentinel_call_count", pa.int64()),
        pa.field("min_timestamp_ms", pa.int64()),
        pa.field("max_timestamp_ms", pa.int64()),
        pa.field("is_structurally_complete", pa.bool_()),
        pa.field("is_topology_connected", pa.bool_()),
        pa.field("effective_max_depth", pa.int64()),
        pa.field("is_clean_trace", pa.bool_()),
        pa.field("quality_reasons", pa.list_(pa.string())),
        pa.field("structural_reasons", pa.list_(pa.string())),
    ]
)


@dataclass
class TraceValidationResult:
    """Outputs of trace-level validation and structural annotation."""

    annotated_calls: list[dict[str, Any]] = field(default_factory=list)
    trace_summaries: list[dict[str, Any]] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)


def _coerce_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        return int(val) if math.isfinite(val) else None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _coerce_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def parse_rpcid_parent_and_depth(rpcid: Any) -> tuple[str | None, int, bool]:
    """Parse hierarchical Alibaba `rpcid` into `(parent_rpcid, depth, is_valid_rpcid)`.

    Convention:
    - Root `rpcid` has no dot and consists of ASCII digits (e.g., `"0"`, `"9"`):
      `parent_rpcid = None`, `depth = 1`.
    - Child `rpcid` `"0.1"` has `parent_rpcid = "0"`, `depth = 2`.
    - Child `rpcid` `"0.1.2"` has `parent_rpcid = "0.1"`, `depth = 3`.
    - `None`, empty strings, whitespace-only strings, empty segments (`"0..1"`, `".0"`, `"0."`),
      or non-ASCII-digit segments (`"0.a"`, `"-1"`, `"0.1²"`) return `(None, 0, False)`.
    """
    if rpcid is None:
        return None, 0, False
    token = str(rpcid).strip()
    if not token:
        return None, 0, False
    parts = token.split(".")
    if any(part == "" or not (part.isascii() and part.isdigit()) for part in parts):
        return None, 0, False
    depth = len(parts)
    parent = ".".join(parts[:-1]) if depth > 1 else None
    return parent, depth, True


def validate_traces(
    canonical_calls: Iterable[Mapping[str, Any]],
    ambiguous_calls: Iterable[Mapping[str, Any]] = (),
) -> TraceValidationResult:
    """Validate call-graph topology per `traceid` and annotate each call with depth/flags.

    Completeness and cleanliness semantics:
    - A single non-`"0"` numeric root (e.g., `"9"` proxy root) has `has_root=True`,
      `root_count=1`, `has_proxy_root=True`, `has_multiple_roots=False`, and remains
      `is_structurally_complete=True` if the rest of the tree is intact.
    - Multiple distinct valid roots (`root_count > 1`, e.g., `"0"` and `"9"`) sets
      `has_multiple_roots=True`, appends `"multiple_roots"`, and marks both
      `is_structurally_complete=False` and `is_clean_trace=False`.
    - Sentinel endpoints (`has_sentinel_endpoint`, or `um`/`dm` is `None`/`""`) do not
      break topological completeness (`is_structurally_complete`), but set
      `is_clean_trace=False` and record `"sentinel_endpoint"` in `quality_reasons`.
    - `exclusion_reason_counts` counts every reason in `quality_reasons` for every trace
      excluded from clean traces (`not is_clean_trace`), while
      `structural_exclusion_reason_counts` counts `structural_reasons` for traces with
      `not is_structurally_complete`.
    """
    calls_by_trace: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for call in canonical_calls:
        tid = "" if call.get("traceid") is None else str(call["traceid"]).strip()
        calls_by_trace[tid].append(dict(call))

    ambiguous_by_trace: dict[str, set[str]] = defaultdict(set)
    for amb in ambiguous_calls:
        tid = "" if amb.get("traceid") is None else str(amb["traceid"]).strip()
        raw_rid = amb.get("rpcid")
        rid = "" if raw_rid is None else str(raw_rid).strip()
        ambiguous_by_trace[tid].add(rid)

    all_traceids = sorted(set(calls_by_trace.keys()) | set(ambiguous_by_trace.keys()))
    annotated_calls: list[dict[str, Any]] = []
    trace_summaries: list[dict[str, Any]] = []

    exclusion_reason_counts: dict[str, int] = defaultdict(int)
    structural_exclusion_reason_counts: dict[str, int] = defaultdict(int)
    quality_reason_counts: dict[str, int] = defaultdict(int)
    valid_trace_count = 0
    excluded_trace_count = 0
    global_min_ts: int | None = None
    global_max_ts: int | None = None

    for traceid in all_traceids:
        trace_calls = calls_by_trace.get(traceid, [])
        amb_rpcids = ambiguous_by_trace.get(traceid, set())

        seen_rids: set[str] = set()
        duplicate_rpcids: set[str] = set()
        by_rpcid: dict[str, dict[str, Any]] = {}
        parsed_valid: dict[str, tuple[str | None, int]] = {}

        for c in trace_calls:
            raw_rid = c.get("rpcid")
            rid = "" if raw_rid is None else str(raw_rid).strip()
            if rid in seen_rids:
                duplicate_rpcids.add(rid)
            else:
                seen_rids.add(rid)

            parent_rid, depth, is_valid_rid = parse_rpcid_parent_and_depth(rid)
            if is_valid_rid and rid not in by_rpcid:
                by_rpcid[rid] = c
                parsed_valid[rid] = (parent_rid, depth)

        root_rpcids = sorted(
            rid for rid, (p_rid, _) in parsed_valid.items() if p_rid is None
        )
        root_count = len(root_rpcids)
        has_root = root_count > 0
        has_multiple_roots = root_count > 1
        has_proxy_root = any(rid != "0" for rid in root_rpcids)

        missing_parent_count = 0
        malformed_rpcid_count = 0
        endpoint_mismatch_count = 0
        sentinel_call_count = 0
        trace_min_ts: int | None = None
        trace_max_ts: int | None = None

        for c in trace_calls:
            raw_rid = c.get("rpcid")
            rid = "" if raw_rid is None else str(raw_rid).strip()
            parent_rid, depth, is_valid_rid = parse_rpcid_parent_and_depth(rid)
            is_missing_parent = False
            is_endpoint_mismatch = False

            if not is_valid_rid:
                malformed_rpcid_count += 1
            elif parent_rid is not None:
                parent_call = by_rpcid.get(parent_rid)
                if parent_call is None:
                    is_missing_parent = True
                    missing_parent_count += 1
                else:
                    p_dm = parent_call.get("dm")
                    c_um = c.get("um")
                    p_dm_norm = None if p_dm is None or p_dm == "" else p_dm
                    c_um_norm = None if c_um is None or c_um == "" else c_um
                    if (
                        p_dm_norm is not None
                        and c_um_norm is not None
                        and p_dm_norm != c_um_norm
                    ):
                        is_endpoint_mismatch = True
                        endpoint_mismatch_count += 1

            is_sentinel = (
                bool(c.get("has_sentinel_endpoint"))
                or c.get("um") is None
                or c.get("dm") is None
                or c.get("um") == ""
                or c.get("dm") == ""
            )
            if is_sentinel:
                sentinel_call_count += 1

            raw_ts = (
                c.get("timestamp_ms")
                if c.get("timestamp_ms") is not None
                else c.get("timestamp")
            )
            ts_val = _coerce_int(raw_ts)
            if ts_val is not None:
                if trace_min_ts is None or ts_val < trace_min_ts:
                    trace_min_ts = ts_val
                if trace_max_ts is None or ts_val > trace_max_ts:
                    trace_max_ts = ts_val

            annotated = dict(c)
            annotated["traceid"] = traceid
            annotated["rpcid"] = rid
            annotated["parent_rpcid"] = parent_rid
            annotated["call_depth"] = depth
            annotated["is_valid_rpcid"] = is_valid_rid
            annotated["is_missing_parent"] = is_missing_parent
            annotated["is_parent_endpoint_mismatch"] = is_endpoint_mismatch
            annotated["is_duplicate_rpcid"] = rid in duplicate_rpcids
            annotated["has_sentinel_endpoint"] = is_sentinel
            annotated_calls.append(annotated)

        if trace_min_ts is not None:
            if global_min_ts is None or trace_min_ts < global_min_ts:
                global_min_ts = trace_min_ts
        if trace_max_ts is not None:
            if global_max_ts is None or trace_max_ts > global_max_ts:
                global_max_ts = trace_max_ts

        structural_reasons: list[str] = []
        if not trace_calls:
            structural_reasons.append("no_canonical_calls")
        if not has_root:
            structural_reasons.append("missing_root")
        if has_multiple_roots:
            structural_reasons.append("multiple_roots")
        if missing_parent_count > 0:
            structural_reasons.append("missing_parent")
        if malformed_rpcid_count > 0:
            structural_reasons.append("malformed_rpcid")
        if duplicate_rpcids:
            structural_reasons.append("duplicate_rpcid")
        if amb_rpcids:
            structural_reasons.append("unresolved_rpcid_ambiguity")

        quality_reasons = list(structural_reasons)
        if endpoint_mismatch_count > 0:
            quality_reasons.append("parent_child_endpoint_mismatch")
        if sentinel_call_count > 0:
            quality_reasons.append("sentinel_endpoint")

        is_structurally_complete = len(structural_reasons) == 0
        is_topology_connected = (
            bool(trace_calls)
            and has_root
            and not has_multiple_roots
            and missing_parent_count == 0
            and malformed_rpcid_count == 0
        )

        # Walk actual root->child pointers in parsed_valid to compute connected effective_max_depth
        memo_depth: dict[str, int] = {}
        def _connected_depth(node_rid: str, visiting: set[str] | None = None) -> int:
            if node_rid in memo_depth:
                return memo_depth[node_rid]
            p_rid, _ = parsed_valid[node_rid]
            if p_rid is None:
                memo_depth[node_rid] = 1
                return 1
            if p_rid not in parsed_valid:
                memo_depth[node_rid] = 0
                return 0
            vis = set() if visiting is None else visiting
            if node_rid in vis:
                return 0
            vis.add(node_rid)
            pd = _connected_depth(p_rid, vis)
            val = (pd + 1) if pd > 0 else 0
            memo_depth[node_rid] = val
            return val

        eff_depths = [_connected_depth(rid) for rid in parsed_valid]
        effective_max_depth = max([d for d in eff_depths if d > 0], default=0)

        is_clean_trace = (
            is_structurally_complete
            and endpoint_mismatch_count == 0
            and sentinel_call_count == 0
            and not has_multiple_roots
        )

        if is_structurally_complete:
            valid_trace_count += 1
        else:
            excluded_trace_count += 1
            for r in structural_reasons:
                structural_exclusion_reason_counts[r] += 1

        if not is_clean_trace:
            for r in quality_reasons:
                exclusion_reason_counts[r] += 1
                quality_reason_counts[r] += 1

        trace_summaries.append(
            {
                "traceid": traceid,
                "canonical_call_count": len(trace_calls),
                "ambiguous_rpcid_count": len(amb_rpcids),
                "has_root": has_root,
                "root_count": root_count,
                "root_rpcids": root_rpcids,
                "has_multiple_roots": has_multiple_roots,
                "has_proxy_root": has_proxy_root,
                "missing_parent_count": missing_parent_count,
                "malformed_rpcid_count": malformed_rpcid_count,
                "endpoint_mismatch_count": endpoint_mismatch_count,
                "duplicate_rpcid_count": len(duplicate_rpcids),
                "sentinel_call_count": sentinel_call_count,
                "min_timestamp_ms": trace_min_ts,
                "max_timestamp_ms": trace_max_ts,
                "is_structurally_complete": is_structurally_complete,
                "is_topology_connected": is_topology_connected,
                "effective_max_depth": effective_max_depth,
                "is_clean_trace": is_clean_trace,
                "quality_reasons": quality_reasons,
                "structural_reasons": structural_reasons,
            }
        )

    stats = {
        "total_trace_count": len(all_traceids),
        "structurally_complete_trace_count": valid_trace_count,
        "incomplete_or_ambiguous_trace_count": excluded_trace_count,
        "clean_trace_count": sum(1 for t in trace_summaries if t["is_clean_trace"]),
        "traces_with_endpoint_mismatch": sum(
            1 for t in trace_summaries if t["endpoint_mismatch_count"] > 0
        ),
        "traces_with_sentinels": sum(
            1 for t in trace_summaries if t["sentinel_call_count"] > 0
        ),
        "traces_with_multiple_roots": sum(
            1 for t in trace_summaries if t["has_multiple_roots"]
        ),
        "traces_with_proxy_root": sum(
            1 for t in trace_summaries if t["has_proxy_root"]
        ),
        "exclusion_reason_counts": dict(exclusion_reason_counts),
        "structural_exclusion_reason_counts": dict(structural_exclusion_reason_counts),
        "quality_reason_counts": dict(quality_reason_counts),
        "min_timestamp_ms": global_min_ts,
        "max_timestamp_ms": global_max_ts,
    }
    return TraceValidationResult(
        annotated_calls=annotated_calls,
        trace_summaries=trace_summaries,
        stats=stats,
    )


def _resolve_compression(requested: str = "zstd", fallback: str = "snappy") -> str:
    req = requested.strip().lower()
    fb = fallback.strip().lower()
    if req not in SUPPORTED_CODECS:
        raise ValueError(f"Unsupported Parquet compression codec '{requested}'.")
    if req == "none" or pa.Codec.is_available(req):
        return req
    if fb in SUPPORTED_CODECS and (fb == "none" or pa.Codec.is_available(fb)):
        return fb
    return "none"


def _atomic_swap_directory(staging_dir: Path, target_dir: Path) -> None:
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    backup_dir: Path | None = None
    try:
        if target_dir.exists():
            backup_dir = target_dir.parent / f".backup_{target_dir.name}_{uuid.uuid4().hex[:8]}"
            os.replace(target_dir, backup_dir)
        os.replace(staging_dir, target_dir)
    except Exception:
        if not target_dir.exists() and backup_dir is not None and backup_dir.exists():
            os.replace(backup_dir, target_dir)
        raise
    else:
        if backup_dir is not None and backup_dir.exists():
            shutil.rmtree(backup_dir)


def _normalize_source_refs(raw_refs: Any) -> list[dict[str, Any]]:
    if not raw_refs:
        return []
    normalized: list[dict[str, Any]] = []
    for item in raw_refs:
        if isinstance(item, Mapping):
            sf = item.get("source_file")
            off = _coerce_int(item.get("source_row_offset"))
            normalized.append(
                {
                    "source_file": None if sf is None else str(sf),
                    "source_row_offset": off,
                }
            )
        elif isinstance(item, (tuple, list)) and len(item) >= 2:
            sf = item[0]
            off = _coerce_int(item[1])
            normalized.append(
                {
                    "source_file": None if sf is None else str(sf),
                    "source_row_offset": off,
                }
            )
    return normalized


def _prepare_annotated_call_row(row: Mapping[str, Any]) -> dict[str, Any]:
    ts = _coerce_int(
        row.get("timestamp_ms") if row.get("timestamp_ms") is not None else row.get("timestamp")
    )
    return {
        "traceid": str(row.get("traceid", "")),
        "rpcid": str(row.get("rpcid", "")),
        "timestamp_ms": ts,
        "rpctype": "" if row.get("rpctype") is None else str(row.get("rpctype")),
        "is_known_rpctype": bool(row.get("is_known_rpctype", False)),
        "interface": None if row.get("interface") is None else str(row.get("interface")),
        "um": None if row.get("um") is None else str(row.get("um")),
        "dm": None if row.get("dm") is None else str(row.get("dm")),
        "um_is_sentinel": bool(row.get("um_is_sentinel", row.get("um") is None)),
        "dm_is_sentinel": bool(row.get("dm_is_sentinel", row.get("dm") is None)),
        "has_sentinel_endpoint": bool(row.get("has_sentinel_endpoint", False)),
        "is_self_loop": bool(row.get("is_self_loop", False)),
        "observation_side": (
            None if row.get("observation_side") is None else str(row.get("observation_side"))
        ),
        "raw_rt_ms": _coerce_float(row.get("raw_rt_ms", row.get("rt"))),
        "caller_rt_ms": _coerce_float(row.get("caller_rt_ms")),
        "callee_rt_ms": _coerce_float(row.get("callee_rt_ms")),
        "other_rt_ms": _coerce_float(row.get("other_rt_ms")),
        "is_zero_rt": bool(row.get("is_zero_rt", False)),
        "is_invalid_duration": bool(row.get("is_invalid_duration", False)),
        "exclude_from_duration_summary": bool(row.get("exclude_from_duration_summary", False)),
        "exact_duplicate_count": int(row.get("exact_duplicate_count", 1) or 1),
        "observation_count": int(row.get("observation_count", 1) or 1),
        "repaired_from_pair": bool(row.get("repaired_from_pair", False)),
        "repaired_fields": [str(x) for x in (row.get("repaired_fields") or ())],
        "source_refs": _normalize_source_refs(row.get("source_refs")),
        "parent_rpcid": (
            None if row.get("parent_rpcid") is None else str(row.get("parent_rpcid"))
        ),
        "call_depth": int(row.get("call_depth", 0) or 0),
        "is_valid_rpcid": bool(row.get("is_valid_rpcid", False)),
        "is_missing_parent": bool(row.get("is_missing_parent", False)),
        "is_parent_endpoint_mismatch": bool(row.get("is_parent_endpoint_mismatch", False)),
        "is_duplicate_rpcid": bool(row.get("is_duplicate_rpcid", False)),
    }


def _prepare_ambiguous_call_row(row: Mapping[str, Any]) -> dict[str, Any]:
    ts = _coerce_int(
        row.get("timestamp_ms") if row.get("timestamp_ms") is not None else row.get("timestamp")
    )
    return {
        "traceid": str(row.get("traceid", "")),
        "rpcid": str(row.get("rpcid", "")),
        "timestamp_ms": ts,
        "rpctype": "" if row.get("rpctype") is None else str(row.get("rpctype")),
        "is_known_rpctype": bool(row.get("is_known_rpctype", False)),
        "interface": None if row.get("interface") is None else str(row.get("interface")),
        "um": None if row.get("um") is None else str(row.get("um")),
        "dm": None if row.get("dm") is None else str(row.get("dm")),
        "um_is_sentinel": bool(row.get("um_is_sentinel", row.get("um") is None)),
        "dm_is_sentinel": bool(row.get("dm_is_sentinel", row.get("dm") is None)),
        "has_sentinel_endpoint": bool(row.get("has_sentinel_endpoint", False)),
        "is_self_loop": bool(row.get("is_self_loop", False)),
        "observation_side": (
            None if row.get("observation_side") is None else str(row.get("observation_side"))
        ),
        "raw_rt_ms": _coerce_float(row.get("raw_rt_ms", row.get("rt"))),
        "caller_rt_ms": _coerce_float(row.get("caller_rt_ms")),
        "callee_rt_ms": _coerce_float(row.get("callee_rt_ms")),
        "other_rt_ms": _coerce_float(row.get("other_rt_ms")),
        "is_zero_rt": bool(row.get("is_zero_rt", False)),
        "is_invalid_duration": bool(row.get("is_invalid_duration", False)),
        "exclude_from_duration_summary": bool(row.get("exclude_from_duration_summary", False)),
        "exact_duplicate_count": int(row.get("exact_duplicate_count", 1) or 1),
        "source_refs": _normalize_source_refs(row.get("source_refs")),
        "ambiguity_reason": (
            None if row.get("ambiguity_reason") is None else str(row.get("ambiguity_reason"))
        ),
        "group_size_after_exact_dedup": int(row.get("group_size_after_exact_dedup", 0) or 0),
    }


def _prepare_trace_summary_row(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "traceid": str(row.get("traceid", "")),
        "canonical_call_count": int(row.get("canonical_call_count", 0) or 0),
        "ambiguous_rpcid_count": int(row.get("ambiguous_rpcid_count", 0) or 0),
        "has_root": bool(row.get("has_root", False)),
        "root_count": int(row.get("root_count", 0) or 0),
        "root_rpcids": [str(x) for x in (row.get("root_rpcids") or ())],
        "has_multiple_roots": bool(row.get("has_multiple_roots", False)),
        "has_proxy_root": bool(row.get("has_proxy_root", False)),
        "missing_parent_count": int(row.get("missing_parent_count", 0) or 0),
        "malformed_rpcid_count": int(row.get("malformed_rpcid_count", 0) or 0),
        "endpoint_mismatch_count": int(row.get("endpoint_mismatch_count", 0) or 0),
        "duplicate_rpcid_count": int(row.get("duplicate_rpcid_count", 0) or 0),
        "sentinel_call_count": int(row.get("sentinel_call_count", 0) or 0),
        "min_timestamp_ms": _coerce_int(row.get("min_timestamp_ms")),
        "max_timestamp_ms": _coerce_int(row.get("max_timestamp_ms")),
        "is_structurally_complete": bool(row.get("is_structurally_complete", False)),
        "is_topology_connected": bool(row.get("is_topology_connected", row.get("is_structurally_complete", False))),
        "effective_max_depth": int(row.get("effective_max_depth", 0) or 0),
        "is_clean_trace": bool(row.get("is_clean_trace", False)),
        "quality_reasons": [str(x) for x in (row.get("quality_reasons") or ())],
        "structural_reasons": [str(x) for x in (row.get("structural_reasons") or ())],
    }


def _discover_parquet_partition_groups(
    input_paths: str | Path | Sequence[str | Path],
) -> list[tuple[str, list[Path]]]:
    raw_items: Sequence[str | Path]
    if isinstance(input_paths, (str, Path)):
        raw_items = [input_paths]
    else:
        raw_items = list(input_paths)

    if not raw_items:
        raise FileNotFoundError("No input Parquet paths provided.")

    files_with_roots: list[tuple[Path, Path]] = []
    for item in raw_items:
        p = Path(item)
        if not p.exists():
            raise FileNotFoundError(f"Input path does not exist: {p}")
        if p.is_file():
            if p.suffix.lower() == ".parquet":
                files_with_roots.append((p.resolve(), p.parent.resolve()))
        else:
            if (p / "calls_canonical").is_dir():
                scan_dir = p / "calls_canonical"
            elif (p / "dataset=casper_mscallgraph").is_dir():
                scan_dir = p / "dataset=casper_mscallgraph"
            elif (p / "dataset=ms_call_graph").is_dir():
                scan_dir = p / "dataset=ms_call_graph"
            else:
                scan_dir = p
            root_resolved = scan_dir.resolve()
            for f in sorted(scan_dir.rglob("*.parquet")):
                if f.is_file():
                    files_with_roots.append((f.resolve(), root_resolved))

    seen_files: dict[Path, Path] = {}
    for f, root in files_with_roots:
        if f not in seen_files:
            seen_files[f] = root

    if not seen_files:
        raise FileNotFoundError(f"No Parquet files found under {input_paths!r}.")

    groups: dict[str, list[Path]] = defaultdict(list)
    for idx, (f, root) in enumerate(sorted(seen_files.items())):
        try:
            rel_parent = f.parent.relative_to(root)
            hive_parts = [part for part in rel_parent.parts if "=" in part]
        except ValueError:
            hive_parts = []
        if hive_parts:
            partition_key = "/".join(hive_parts)
        elif f.parent != root:
            partition_key = f.parent.relative_to(root).as_posix()
        else:
            partition_key = f"partition_{idx:05d}_{f.stem}"
        groups[partition_key].append(f)

    return [(k, sorted(v)) for k, v in sorted(groups.items())]


def _create_duckdb_temp_dir(fallback_dir: Path | None = None) -> Path:
    env_raw = (os.environ.get("TMPDIR") or os.environ.get("SPARK_LOCAL_DIRS") or "").strip()
    if env_raw:
        first_env = env_raw.split(",")[0].strip()
        if first_env:
            try:
                base = Path(first_env)
                base.mkdir(parents=True, exist_ok=True)
                return Path(tempfile.mkdtemp(prefix="ie212_duckdb_", dir=str(base)))
            except OSError:
                pass
    if fallback_dir is not None:
        try:
            fallback_dir.mkdir(parents=True, exist_ok=True)
            return Path(tempfile.mkdtemp(prefix=".duckdb_tmp_", dir=str(fallback_dir)))
        except OSError:
            pass
    return Path(tempfile.mkdtemp(prefix="ie212_duckdb_"))


def _write_parquet_table(
    rows: list[dict[str, Any]],
    schema: pa.Schema,
    dest_path: Path,
    compression: str,
) -> None:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=schema)
    with pq.ParquetWriter(dest_path, schema, compression=compression) as writer:
        writer.write_table(table)


def validate_traces_parquet_partitions(
    input_paths: str | Path | Sequence[str | Path],
    output_dir: str | Path,
    *,
    call_config: CallProcessingConfig | None = None,
    memory_limit: str = "2GB",
    compression: str = "zstd",
    dry_run: bool = False,
) -> dict[str, Any]:
    """Stream Bronze or Silver Parquet partitions through call normalization + trace validation.

    Assumes each partition group is trace-complete (true for CASPER Shuffled v2021
    `partition_id` shards). Processes one partition at a time inside DuckDB (`:memory:`)
    with bounded memory and writes Silver Parquet via PyArrow (`calls_canonical`,
    `calls_ambiguous`, `trace_validation`) using atomic directory swap.
    """
    partition_groups = _discover_parquet_partition_groups(input_paths)
    out_root = Path(output_dir)
    codec = _resolve_compression(compression)
    cfg = call_config or CallProcessingConfig()

    if dry_run:
        return {
            "status": "dry_run",
            "partition_count": len(partition_groups),
            "partitions": [key for key, _ in partition_groups],
            "output_dir": str(out_root),
            "compression": codec,
            "memory_limit": memory_limit,
        }

    staging_root = out_root.parent / f".staging_silver_{uuid.uuid4().hex[:8]}"
    staging_canonical = staging_root / "calls_canonical"
    staging_ambiguous = staging_root / "calls_ambiguous"
    staging_traces = staging_root / "trace_validation"

    agg_call_stats: dict[str, Any] = {
        "raw_row_count": 0,
        "group_count_traceid_rpcid": 0,
        "exact_duplicates_collapsed": 0,
        "canonical_call_count": 0,
        "paired_two_sided_count": 0,
        "repaired_endpoint_count": 0,
        "ambiguous_row_count": 0,
        "ambiguous_group_count": 0,
        "ambiguity_reasons": defaultdict(int),
        "sentinel_call_count": 0,
        "self_loop_call_count": 0,
        "invalid_duration_call_count": 0,
    }
    agg_trace_stats: dict[str, Any] = {
        "total_trace_count": 0,
        "structurally_complete_trace_count": 0,
        "incomplete_or_ambiguous_trace_count": 0,
        "clean_trace_count": 0,
        "traces_with_endpoint_mismatch": 0,
        "traces_with_sentinels": 0,
        "traces_with_multiple_roots": 0,
        "traces_with_proxy_root": 0,
        "exclusion_reason_counts": defaultdict(int),
        "structural_exclusion_reason_counts": defaultdict(int),
        "quality_reason_counts": defaultdict(int),
        "min_timestamp_ms": None,
        "max_timestamp_ms": None,
    }
    service_call_set: set[str] = set()
    oss_partition_warning = False

    duck_tmp = _create_duckdb_temp_dir(out_root.parent)
    con = duckdb.connect(":memory:")
    try:
        safe_limit = str(memory_limit).replace("'", "")
        safe_tmp = duck_tmp.resolve().as_posix().replace("'", "''")
        con.execute(f"SET memory_limit = '{safe_limit}'")
        con.execute("SET threads = 2")
        con.execute(f"SET temp_directory = '{safe_tmp}'")

        for part_key, part_files in partition_groups:
            if "oss_mscallgraph" in part_key:
                oss_partition_warning = True

            file_list = [f.as_posix() for f in part_files]
            arrow_tbl = con.read_parquet(file_list).to_arrow_table()
            rows = arrow_tbl.to_pylist()
            del arrow_tbl

            is_pre_canonical = bool(rows) and "observation_side" in rows[0]
            if is_pre_canonical:
                canonical_calls = rows
                ambiguous_calls: list[dict[str, Any]] = []
                # Preserve sibling calls_ambiguous rows if re-running on an existing Silver folder
                sample_parent = part_files[0].parent
                if "calls_canonical" in sample_parent.parts:
                    idx_cc = sample_parent.parts.index("calls_canonical")
                    sibling_amb_dir = Path(*sample_parent.parts[:idx_cc]) / "calls_ambiguous" / Path(*sample_parent.parts[idx_cc + 1:])
                    if sibling_amb_dir.is_dir():
                        amb_files = [af.as_posix() for af in sorted(sibling_amb_dir.rglob("*.parquet"))]
                        if amb_files:
                            ambiguous_calls = con.read_parquet(amb_files).to_arrow_table().to_pylist()
                call_stats = {
                    "raw_row_count": len(rows),
                    "group_count_traceid_rpcid": len(rows),
                    "exact_duplicates_collapsed": 0,
                    "canonical_call_count": len(rows),
                    "paired_two_sided_count": sum(
                        1
                        for r in rows
                        if r.get("observation_side") in ("paired", "paired_zero")
                    ),
                    "repaired_endpoint_count": sum(
                        1 for r in rows if bool(r.get("repaired_from_pair"))
                    ),
                    "ambiguous_row_count": 0,
                    "ambiguous_group_count": 0,
                    "ambiguity_reasons": {},
                    "sentinel_call_count": sum(
                        1
                        for r in rows
                        if bool(r.get("has_sentinel_endpoint"))
                        or r.get("um") is None
                        or r.get("dm") is None
                        or r.get("um") == ""
                        or r.get("dm") == ""
                    ),
                    "self_loop_call_count": sum(
                        1 for r in rows if r.get("is_self_loop")
                    ),
                    "invalid_duration_call_count": sum(
                        1 for r in rows if r.get("is_invalid_duration")
                    ),
                }
            else:
                silver = process_silver_calls(rows, config=cfg)
                canonical_calls = silver.canonical_calls
                ambiguous_calls = silver.ambiguous_calls
                call_stats = silver.stats
            del rows

            tv = validate_traces(canonical_calls, ambiguous_calls)

            for svc_row in tv.annotated_calls:
                if svc_row.get("um") is not None and svc_row.get("um") != "":
                    service_call_set.add(str(svc_row["um"]))
                if svc_row.get("dm") is not None and svc_row.get("dm") != "":
                    service_call_set.add(str(svc_row["dm"]))

            part_subpath = Path(part_key)
            _write_parquet_table(
                [_prepare_annotated_call_row(r) for r in tv.annotated_calls],
                ANNOTATED_CALL_SCHEMA,
                staging_canonical / part_subpath / "part-00000.parquet",
                codec,
            )
            _write_parquet_table(
                [_prepare_ambiguous_call_row(r) for r in ambiguous_calls],
                AMBIGUOUS_CALL_SCHEMA,
                staging_ambiguous / part_subpath / "part-00000.parquet",
                codec,
            )
            _write_parquet_table(
                [_prepare_trace_summary_row(r) for r in tv.trace_summaries],
                TRACE_VALIDATION_SCHEMA,
                staging_traces / part_subpath / "part-00000.parquet",
                codec,
            )

            for k in (
                "raw_row_count",
                "group_count_traceid_rpcid",
                "exact_duplicates_collapsed",
                "canonical_call_count",
                "paired_two_sided_count",
                "repaired_endpoint_count",
                "ambiguous_row_count",
                "ambiguous_group_count",
                "sentinel_call_count",
                "self_loop_call_count",
                "invalid_duration_call_count",
            ):
                agg_call_stats[k] += int(call_stats.get(k, 0) or 0)
            for reason, count in call_stats.get("ambiguity_reasons", {}).items():
                agg_call_stats["ambiguity_reasons"][reason] += int(count)

            for k in (
                "total_trace_count",
                "structurally_complete_trace_count",
                "incomplete_or_ambiguous_trace_count",
                "clean_trace_count",
                "traces_with_endpoint_mismatch",
                "traces_with_sentinels",
                "traces_with_multiple_roots",
                "traces_with_proxy_root",
            ):
                agg_trace_stats[k] += int(tv.stats.get(k, 0) or 0)
            for map_key in (
                "exclusion_reason_counts",
                "structural_exclusion_reason_counts",
                "quality_reason_counts",
            ):
                for reason, count in tv.stats.get(map_key, {}).items():
                    agg_trace_stats[map_key][reason] += int(count)

            p_min = tv.stats.get("min_timestamp_ms")
            p_max = tv.stats.get("max_timestamp_ms")
            if p_min is not None:
                if (
                    agg_trace_stats["min_timestamp_ms"] is None
                    or p_min < agg_trace_stats["min_timestamp_ms"]
                ):
                    agg_trace_stats["min_timestamp_ms"] = p_min
            if p_max is not None:
                if (
                    agg_trace_stats["max_timestamp_ms"] is None
                    or p_max > agg_trace_stats["max_timestamp_ms"]
                ):
                    agg_trace_stats["max_timestamp_ms"] = p_max

        groups_total = agg_call_stats["group_count_traceid_rpcid"]
        amb_groups = agg_call_stats["ambiguous_group_count"]
        agg_call_stats["ambiguity_reasons"] = dict(agg_call_stats["ambiguity_reasons"])
        agg_call_stats["canonical_coverage_over_groups"] = (
            (groups_total - amb_groups) / groups_total if groups_total else 1.0
        )
        for map_key in (
            "exclusion_reason_counts",
            "structural_exclusion_reason_counts",
            "quality_reason_counts",
        ):
            agg_trace_stats[map_key] = dict(agg_trace_stats[map_key])

        out_root.mkdir(parents=True, exist_ok=True)
        _atomic_swap_directory(staging_canonical, out_root / "calls_canonical")
        _atomic_swap_directory(staging_ambiguous, out_root / "calls_ambiguous")
        _atomic_swap_directory(staging_traces, out_root / "trace_validation")
    except Exception:
        if staging_root.exists():
            shutil.rmtree(staging_root, ignore_errors=True)
        raise
    finally:
        try:
            con.close()
        finally:
            shutil.rmtree(duck_tmp, ignore_errors=True)
            if staging_root.exists():
                shutil.rmtree(staging_root, ignore_errors=True)

    return {
        "status": "completed",
        "partition_count": len(partition_groups),
        "partitions": [key for key, _ in partition_groups],
        "compression": codec,
        "memory_limit": memory_limit,
        "partition_completeness_assumption": "trace_complete_per_partition_casper",
        "cross_partition_oss_warning": oss_partition_warning,
        "call_stats": agg_call_stats,
        "trace_stats": agg_trace_stats,
        "service_call_count": len(service_call_set),
        "service_call_set": sorted(service_call_set),
        "output_paths": {
            "calls_canonical": str(out_root / "calls_canonical"),
            "calls_ambiguous": str(out_root / "calls_ambiguous"),
            "trace_validation": str(out_root / "trace_validation"),
        },
    }
