"""Gold trace statistics and communication breakdown by call depth (T17).

Keeps trace `call_count` (number of call occurrences) and `unique_service_count`
(distinct resolved services) strictly separate per agents_ie212.md §6.1, reports
explicit denominators for communication-type shares at every depth tier, and
implements the Luo et al. (2021) Fig. 8b depth >= 2 & self-loop-tagged taxonomy.
"""

from __future__ import annotations

from collections import defaultdict
import json
import math
import os
from pathlib import Path
import shutil
import tempfile
from typing import Any, Iterable, Mapping
import uuid

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

SUPPORTED_CODECS: frozenset[str] = frozenset({"zstd", "snappy", "gzip", "none"})

LUO_FIG8B_MAPPING: dict[str, str] = {
    "db": "IP(S2D)",
    "mc": "IP(S2M)",
    "userDefined": "IP(S^2)",
    "rpc": "RPC",
    "mq": "MQ",
}

TRACE_STATS_SCHEMA = pa.schema(
    [
        pa.field("traceid", pa.string()),
        pa.field("call_count", pa.int64()),
        pa.field("unique_service_count", pa.int64()),
        pa.field("max_depth", pa.int64()),
        pa.field("self_loop_count", pa.int64()),
        pa.field("has_self_loop", pa.bool_()),
        pa.field("sentinel_call_count", pa.int64()),
        pa.field("min_timestamp_ms", pa.int64()),
        pa.field("max_timestamp_ms", pa.int64()),
        pa.field("root_count", pa.int64()),
        pa.field("has_multiple_roots", pa.bool_()),
        pa.field("has_proxy_root", pa.bool_()),
        pa.field("is_structurally_complete", pa.bool_()),
        pa.field("is_clean_trace", pa.bool_()),
        pa.field("quality_reasons", pa.list_(pa.string())),
    ]
)

COMM_TYPE_BY_DEPTH_SCHEMA = pa.schema(
    [
        pa.field("call_depth", pa.int64()),
        pa.field("rpctype", pa.string()),
        pa.field("luo_category", pa.string()),
        pa.field("call_count", pa.int64()),
        pa.field("self_loop_call_count", pa.int64()),
        pa.field("non_self_loop_call_count", pa.int64()),
        pa.field("total_calls_at_depth", pa.int64()),
        pa.field("share", pa.float64()),
        pa.field("excluded_non_positive_depth_count", pa.int64()),
    ]
)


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


def _is_self_loop_call(call: Mapping[str, Any]) -> bool:
    if "is_self_loop" in call and call["is_self_loop"] is not None:
        return bool(call["is_self_loop"])
    um = call.get("um")
    dm = call.get("dm")
    return um is not None and dm is not None and um != "" and dm != "" and str(um) == str(dm)


def map_rpctype_to_luo_category(rpctype: str, call_depth: int | None = None) -> str:
    """Map Alibaba `rpctype` to Luo et al. (2021) Fig. 8b communication category."""
    if rpctype in LUO_FIG8B_MAPPING:
        return LUO_FIG8B_MAPPING[rpctype]
    if rpctype == "http":
        if call_depth == 1:
            return "http_origin"
        if call_depth is not None and call_depth >= 2:
            return "http_depth_ge_2"
        return "http"
    return f"other:{rpctype}"


def build_trace_stats(
    annotated_calls: Iterable[Mapping[str, Any]],
    trace_summaries: Iterable[Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Aggregate per-trace size, unique service count, depth, timestamps, and quality flags.

    Never defaults `is_structurally_complete` or `is_clean_trace` to `True` when
    `trace_summaries` is `None` or lacks an entry for `traceid`; missing summaries
    explicitly yield `False` for both flags and `"missing_trace_summary"` in
    `quality_reasons`.
    """
    calls_by_trace: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for call in annotated_calls:
        tid = "" if call.get("traceid") is None else str(call["traceid"]).strip()
        calls_by_trace[tid].append(call)

    summary_map: dict[str, Mapping[str, Any]] = {
        ("" if s.get("traceid") is None else str(s["traceid"]).strip()): s
        for s in (trace_summaries or ())
    }
    all_traceids = sorted(set(calls_by_trace.keys()) | set(summary_map.keys()))

    rows: list[dict[str, Any]] = []
    for traceid in all_traceids:
        t_calls = calls_by_trace.get(traceid, [])
        services: set[str] = set()
        depths: list[int] = []
        self_loop_count = 0
        fallback_sentinel_count = 0
        fallback_min_ts: int | None = None
        fallback_max_ts: int | None = None

        for c in t_calls:
            um = c.get("um")
            dm = c.get("dm")
            if um is not None and um != "":
                services.add(str(um))
            if dm is not None and dm != "":
                services.add(str(dm))

            depth = _coerce_int(c.get("call_depth")) or 0
            if depth > 0:
                depths.append(depth)
            if _is_self_loop_call(c):
                self_loop_count += 1
            if (
                bool(c.get("has_sentinel_endpoint"))
                or um is None
                or dm is None
                or um == ""
                or dm == ""
            ):
                fallback_sentinel_count += 1

            raw_ts = (
                c.get("timestamp_ms")
                if c.get("timestamp_ms") is not None
                else c.get("timestamp")
            )
            ts_val = _coerce_int(raw_ts)
            if ts_val is not None:
                if fallback_min_ts is None or ts_val < fallback_min_ts:
                    fallback_min_ts = ts_val
                if fallback_max_ts is None or ts_val > fallback_max_ts:
                    fallback_max_ts = ts_val

        summary = summary_map.get(traceid)
        if summary is None:
            is_complete = False
            is_clean = False
            sentinel_count = fallback_sentinel_count
            min_ts = fallback_min_ts
            max_ts = fallback_max_ts
            root_count = 0
            has_multiple_roots = False
            has_proxy_root = False
            quality_reasons = ["missing_trace_summary"]
        else:
            is_complete = bool(summary.get("is_structurally_complete", False))
            is_clean = bool(summary.get("is_clean_trace", False))
            sentinel_count = int(
                summary.get("sentinel_call_count", fallback_sentinel_count) or 0
            )
            min_ts = _coerce_int(
                summary.get("min_timestamp_ms", fallback_min_ts)
            )
            max_ts = _coerce_int(
                summary.get("max_timestamp_ms", fallback_max_ts)
            )
            root_count = int(summary.get("root_count", 0) or 0)
            has_multiple_roots = bool(
                summary.get("has_multiple_roots", root_count > 1)
            )
            has_proxy_root = bool(summary.get("has_proxy_root", False))
            quality_reasons = [str(x) for x in summary.get("quality_reasons", [])]

        rows.append(
            {
                "traceid": traceid,
                "call_count": len(t_calls),
                "unique_service_count": len(services),
                "max_depth": max(depths) if depths else 0,
                "self_loop_count": self_loop_count,
                "has_self_loop": self_loop_count > 0,
                "sentinel_call_count": sentinel_count,
                "min_timestamp_ms": min_ts,
                "max_timestamp_ms": max_ts,
                "root_count": root_count,
                "has_multiple_roots": has_multiple_roots,
                "has_proxy_root": has_proxy_root,
                "is_structurally_complete": is_complete,
                "is_clean_trace": is_clean,
                "quality_reasons": quality_reasons,
            }
        )
    return rows


def _resolve_trace_filters(
    *,
    only_complete_traces: bool,
    complete_traceids: set[str] | None,
    trace_summaries: Iterable[Mapping[str, Any]] | None,
    only_clean_traces: bool = False,
) -> tuple[set[str] | None, set[str] | None]:
    summary_list = list(trace_summaries) if trace_summaries is not None else None

    effective_complete: set[str] | None = complete_traceids
    if only_complete_traces and effective_complete is None:
        if summary_list is not None:
            effective_complete = {
                "" if s.get("traceid") is None else str(s["traceid"]).strip()
                for s in summary_list
                if s.get("is_structurally_complete")
            }
        else:
            raise ValueError(
                "complete_traceids or trace_summaries must be provided when only_complete_traces=True."
            )

    effective_clean: set[str] | None = None
    if only_clean_traces:
        if summary_list is None:
            raise ValueError(
                "trace_summaries must be provided when only_clean_traces=True."
            )
        effective_clean = {
            "" if s.get("traceid") is None else str(s["traceid"]).strip()
            for s in summary_list
            if s.get("is_clean_trace")
        }

    return effective_complete, effective_clean


def build_comm_type_by_depth(
    annotated_calls: Iterable[Mapping[str, Any]],
    only_complete_traces: bool = False,
    complete_traceids: set[str] | None = None,
    *,
    trace_summaries: Iterable[Mapping[str, Any]] | None = None,
    metadata_out: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Compute communication type counts and shares per depth with explicit denominators.

    Raises `ValueError` when `only_complete_traces=True` and both `complete_traceids`
    and `trace_summaries` are `None` (never silently bypasses completeness filtering).
    """
    effective_complete, _ = _resolve_trace_filters(
        only_complete_traces=only_complete_traces,
        complete_traceids=complete_traceids,
        trace_summaries=trace_summaries,
        only_clean_traces=False,
    )

    counts_by_depth_type: dict[tuple[int, str], int] = defaultdict(int)
    self_loop_by_depth_type: dict[tuple[int, str], int] = defaultdict(int)
    totals_by_depth: dict[int, int] = defaultdict(int)
    excluded_non_positive_depth_count = 0
    excluded_incomplete_trace_count = 0
    included_call_count = 0

    for call in annotated_calls:
        tid = "" if call.get("traceid") is None else str(call["traceid"]).strip()
        if only_complete_traces and effective_complete is not None:
            if tid not in effective_complete:
                excluded_incomplete_trace_count += 1
                continue

        depth = _coerce_int(call.get("call_depth")) or 0
        if depth <= 0:
            excluded_non_positive_depth_count += 1
            continue

        rpctype = "" if call.get("rpctype") is None else str(call["rpctype"])
        counts_by_depth_type[(depth, rpctype)] += 1
        if _is_self_loop_call(call):
            self_loop_by_depth_type[(depth, rpctype)] += 1
        totals_by_depth[depth] += 1
        included_call_count += 1

    if metadata_out is not None:
        metadata_out["only_complete_traces"] = only_complete_traces
        metadata_out["included_call_count"] = included_call_count
        metadata_out["excluded_incomplete_trace_count"] = excluded_incomplete_trace_count
        metadata_out["excluded_non_positive_depth_count"] = (
            excluded_non_positive_depth_count
        )

    results: list[dict[str, Any]] = []
    for (depth, rpctype), count in sorted(counts_by_depth_type.items()):
        denom = totals_by_depth[depth]
        self_loops = self_loop_by_depth_type[(depth, rpctype)]
        results.append(
            {
                "call_depth": depth,
                "rpctype": rpctype,
                "luo_category": map_rpctype_to_luo_category(rpctype, depth),
                "call_count": count,
                "self_loop_call_count": self_loops,
                "non_self_loop_call_count": count - self_loops,
                "total_calls_at_depth": denom,
                "share": count / denom if denom > 0 else 0.0,
                "excluded_non_positive_depth_count": excluded_non_positive_depth_count,
            }
        )
    return results


def _finalize_luo_fig8b_breakdown(
    *,
    depth1_counts: dict[str, int],
    depth1_self_loops: dict[str, int],
    depth_ge_2_counts: dict[tuple[int, str], int],
    depth_ge_2_self_loops: dict[tuple[int, str], int],
    excluded_non_positive_depth: int,
    excluded_incomplete_trace: int,
    excluded_unclean_trace: int,
) -> dict[str, Any]:
    depth1_total = sum(depth1_counts.values())
    depth1_http = depth1_counts.get("http", 0)
    depth1_by_rpctype: list[dict[str, Any]] = []
    for rpctype, cnt in sorted(depth1_counts.items()):
        sl = depth1_self_loops.get(rpctype, 0)
        depth1_by_rpctype.append(
            {
                "rpctype": rpctype,
                "luo_category": map_rpctype_to_luo_category(rpctype, 1),
                "call_count": cnt,
                "self_loop_call_count": sl,
                "non_self_loop_call_count": cnt - sl,
                "share": cnt / depth1_total if depth1_total > 0 else 0.0,
            }
        )

    depth_ge_2_totals_by_depth: dict[int, int] = defaultdict(int)
    overall_counts_by_type: dict[str, int] = defaultdict(int)
    overall_self_loops_by_type: dict[str, int] = defaultdict(int)

    for (depth, rpctype), cnt in depth_ge_2_counts.items():
        depth_ge_2_totals_by_depth[depth] += cnt
        overall_counts_by_type[rpctype] += cnt
        overall_self_loops_by_type[rpctype] += depth_ge_2_self_loops.get(
            (depth, rpctype), 0
        )

    depth_ge_2_total = sum(overall_counts_by_type.values())

    depth_ge_2_overall: list[dict[str, Any]] = []
    depth_ge_2_self_loop_tagged: list[dict[str, Any]] = []
    for rpctype, cnt in sorted(overall_counts_by_type.items()):
        luo_cat = map_rpctype_to_luo_category(rpctype, 2)
        sl = overall_self_loops_by_type[rpctype]
        non_sl = cnt - sl
        depth_ge_2_overall.append(
            {
                "rpctype": rpctype,
                "luo_category": luo_cat,
                "call_count": cnt,
                "self_loop_call_count": sl,
                "non_self_loop_call_count": non_sl,
                "total_depth_ge_2_calls": depth_ge_2_total,
                "share": cnt / depth_ge_2_total if depth_ge_2_total > 0 else 0.0,
                "self_loop_share_within_type": sl / cnt if cnt > 0 else 0.0,
            }
        )
        if sl > 0:
            depth_ge_2_self_loop_tagged.append(
                {
                    "rpctype": rpctype,
                    "luo_category": luo_cat,
                    "is_self_loop": True,
                    "call_count": sl,
                    "total_depth_ge_2_calls": depth_ge_2_total,
                    "share": sl / depth_ge_2_total if depth_ge_2_total > 0 else 0.0,
                }
            )
        if non_sl > 0:
            depth_ge_2_self_loop_tagged.append(
                {
                    "rpctype": rpctype,
                    "luo_category": luo_cat,
                    "is_self_loop": False,
                    "call_count": non_sl,
                    "total_depth_ge_2_calls": depth_ge_2_total,
                    "share": non_sl / depth_ge_2_total if depth_ge_2_total > 0 else 0.0,
                }
            )

    depth_ge_2_by_depth: list[dict[str, Any]] = []
    for (depth, rpctype), cnt in sorted(depth_ge_2_counts.items()):
        denom = depth_ge_2_totals_by_depth[depth]
        sl = depth_ge_2_self_loops.get((depth, rpctype), 0)
        depth_ge_2_by_depth.append(
            {
                "call_depth": depth,
                "rpctype": rpctype,
                "luo_category": map_rpctype_to_luo_category(rpctype, depth),
                "call_count": cnt,
                "self_loop_call_count": sl,
                "non_self_loop_call_count": cnt - sl,
                "total_calls_at_depth": denom,
                "share": cnt / denom if denom > 0 else 0.0,
            }
        )

    return {
        "depth_1_summary": {
            "total_calls": depth1_total,
            "http_call_count": depth1_http,
            "http_share": depth1_http / depth1_total if depth1_total > 0 else 0.0,
            "non_http_call_count": depth1_total - depth1_http,
            "by_rpctype": depth1_by_rpctype,
        },
        "depth_ge_2_total_calls": depth_ge_2_total,
        "depth_ge_2_overall": depth_ge_2_overall,
        "depth_ge_2_self_loop_tagged": depth_ge_2_self_loop_tagged,
        "depth_ge_2_by_depth": depth_ge_2_by_depth,
        "total_included_calls": depth1_total + depth_ge_2_total,
        "excluded_counts": {
            "non_positive_depth": excluded_non_positive_depth,
            "incomplete_trace": excluded_incomplete_trace,
            "unclean_trace": excluded_unclean_trace,
        },
    }


def build_luo_fig8b_comm_breakdown(
    annotated_calls: Iterable[Mapping[str, Any]],
    *,
    only_complete_traces: bool = True,
    complete_traceids: set[str] | None = None,
    trace_summaries: Iterable[Mapping[str, Any]] | None = None,
    only_clean_traces: bool = False,
) -> dict[str, Any]:
    """Build Luo et al. (2021) Fig. 8b depth >= 2 communication breakdown with self-loop tags.

    Separates depth-1 `http` origin requests from depth >= 2 internal/inter-service calls:
    - `db` -> `IP(S2D)`
    - `mc` -> `IP(S2M)`
    - `userDefined` -> `IP(S^2)` (self-loop tagged)
    - `rpc` -> `RPC` (with self-loop vs non-self-loop counts)
    - `mq` -> `MQ`
    """
    effective_complete, effective_clean = _resolve_trace_filters(
        only_complete_traces=only_complete_traces,
        complete_traceids=complete_traceids,
        trace_summaries=trace_summaries,
        only_clean_traces=only_clean_traces,
    )

    depth1_counts: dict[str, int] = defaultdict(int)
    depth1_self_loops: dict[str, int] = defaultdict(int)
    depth_ge_2_counts: dict[tuple[int, str], int] = defaultdict(int)
    depth_ge_2_self_loops: dict[tuple[int, str], int] = defaultdict(int)

    excluded_non_positive_depth = 0
    excluded_incomplete_trace = 0
    excluded_unclean_trace = 0

    for call in annotated_calls:
        tid = "" if call.get("traceid") is None else str(call["traceid"]).strip()
        if only_complete_traces and effective_complete is not None:
            if tid not in effective_complete:
                excluded_incomplete_trace += 1
                continue
        if only_clean_traces and effective_clean is not None:
            if tid not in effective_clean:
                excluded_unclean_trace += 1
                continue

        depth = _coerce_int(call.get("call_depth")) or 0
        if depth <= 0:
            excluded_non_positive_depth += 1
            continue

        rpctype = "" if call.get("rpctype") is None else str(call["rpctype"])
        is_sl = _is_self_loop_call(call)
        if depth == 1:
            depth1_counts[rpctype] += 1
            if is_sl:
                depth1_self_loops[rpctype] += 1
        else:
            depth_ge_2_counts[(depth, rpctype)] += 1
            if is_sl:
                depth_ge_2_self_loops[(depth, rpctype)] += 1

    return _finalize_luo_fig8b_breakdown(
        depth1_counts=depth1_counts,
        depth1_self_loops=depth1_self_loops,
        depth_ge_2_counts=depth_ge_2_counts,
        depth_ge_2_self_loops=depth_ge_2_self_loops,
        excluded_non_positive_depth=excluded_non_positive_depth,
        excluded_incomplete_trace=excluded_incomplete_trace,
        excluded_unclean_trace=excluded_unclean_trace,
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


def _discover_silver_partitions(
    silver_dir: str | Path,
) -> list[tuple[str, list[Path], list[Path]]]:
    root = Path(silver_dir)
    if not root.exists():
        raise FileNotFoundError(f"Silver directory does not exist: {root}")

    if (root / "calls_annotated").is_dir():
        calls_root = root / "calls_annotated"
    elif (root / "calls_canonical").is_dir():
        calls_root = root / "calls_canonical"
    else:
        calls_root = root

    traces_root = root / "trace_validation" if (root / "trace_validation").is_dir() else None

    call_files = sorted(f for f in calls_root.rglob("*.parquet") if f.is_file())
    if not call_files:
        raise FileNotFoundError(f"No Silver call Parquet files found under {calls_root}")

    calls_by_part: dict[str, list[Path]] = defaultdict(list)
    for idx, f in enumerate(call_files):
        rel_parent = f.parent.relative_to(calls_root)
        part_key = rel_parent.as_posix() if rel_parent != Path(".") else f"partition_{idx:05d}_{f.stem}"
        calls_by_part[part_key].append(f)

    traces_by_part: dict[str, list[Path]] = defaultdict(list)
    if traces_root is not None:
        for idx, f in enumerate(sorted(f for f in traces_root.rglob("*.parquet") if f.is_file())):
            rel_parent = f.parent.relative_to(traces_root)
            part_key = rel_parent.as_posix() if rel_parent != Path(".") else f"partition_{idx:05d}_{f.stem}"
            traces_by_part[part_key].append(f)

    return [
        (part_key, sorted(c_files), sorted(traces_by_part.get(part_key, [])))
        for part_key, c_files in sorted(calls_by_part.items())
    ]


def build_trace_stats_from_parquet(
    silver_dir: str | Path,
    output_dir: str | Path,
    *,
    only_complete_traces: bool = True,
    only_clean_traces: bool = False,
    memory_limit: str = "2GB",
    compression: str = "zstd",
    dry_run: bool = False,
) -> dict[str, Any]:
    """Stream Silver Parquet partitions to produce Gold `trace_stats` and Luo Fig. 8b summaries."""
    partitions = _discover_silver_partitions(silver_dir)
    out_root = Path(output_dir)
    codec = _resolve_compression(compression)

    if only_complete_traces or only_clean_traces:
        has_any_summaries = any(bool(t_files) for _, _, t_files in partitions)
        if not has_any_summaries:
            raise ValueError(
                "Silver trace_validation Parquet files are required when only_complete_traces=True or only_clean_traces=True."
            )

    if dry_run:
        return {
            "status": "dry_run",
            "partition_count": len(partitions),
            "partitions": [k for k, _, _ in partitions],
            "only_complete_traces": only_complete_traces,
            "only_clean_traces": only_clean_traces,
            "output_dir": str(out_root),
            "compression": codec,
            "memory_limit": memory_limit,
        }

    staging_root = out_root.parent / f".staging_gold_traces_{uuid.uuid4().hex[:8]}"
    staging_trace_stats = staging_root / "trace_stats"

    # Accumulated global breakdown counters (O(#depths * #rpctypes) memory)
    comm_counts_by_depth_type: dict[tuple[int, str], int] = defaultdict(int)
    comm_self_loops_by_depth_type: dict[tuple[int, str], int] = defaultdict(int)
    comm_totals_by_depth: dict[int, int] = defaultdict(int)
    comm_excl_non_pos_depth = 0
    comm_excl_incomplete = 0

    fig8b_depth1_counts: dict[str, int] = defaultdict(int)
    fig8b_depth1_self_loops: dict[str, int] = defaultdict(int)
    fig8b_depth_ge_2_counts: dict[tuple[int, str], int] = defaultdict(int)
    fig8b_depth_ge_2_self_loops: dict[tuple[int, str], int] = defaultdict(int)
    fig8b_excl_non_pos = 0
    fig8b_excl_incomplete = 0
    fig8b_excl_unclean = 0

    total_trace_count = 0
    total_call_count = 0
    complete_trace_count = 0
    clean_trace_count = 0

    duck_tmp = _create_duckdb_temp_dir(out_root.parent)
    con = duckdb.connect(":memory:")
    try:
        safe_limit = str(memory_limit).replace("'", "")
        safe_tmp = duck_tmp.resolve().as_posix().replace("'", "''")
        con.execute(f"SET memory_limit = '{safe_limit}'")
        con.execute("SET threads = 2")
        con.execute(f"SET temp_directory = '{safe_tmp}'")

        for part_key, call_files, trace_files in partitions:
            c_list = [f.as_posix() for f in call_files]
            calls_tbl = con.read_parquet(c_list).to_arrow_table()
            calls_rows = calls_tbl.to_pylist()
            del calls_tbl

            summaries_rows: list[dict[str, Any]] | None = None
            if trace_files:
                t_list = [f.as_posix() for f in trace_files]
                tr_tbl = con.read_parquet(t_list).to_arrow_table()
                summaries_rows = tr_tbl.to_pylist()
                del tr_tbl

            stats_rows = build_trace_stats(calls_rows, summaries_rows)
            total_trace_count += len(stats_rows)
            total_call_count += len(calls_rows)
            complete_trace_count += sum(
                1 for r in stats_rows if r["is_structurally_complete"]
            )
            clean_trace_count += sum(1 for r in stats_rows if r["is_clean_trace"])

            part_dest = staging_trace_stats / Path(part_key) / "part-00000.parquet"
            part_dest.parent.mkdir(parents=True, exist_ok=True)
            stats_table = pa.Table.from_pylist(stats_rows, schema=TRACE_STATS_SCHEMA)
            with pq.ParquetWriter(part_dest, TRACE_STATS_SCHEMA, compression=codec) as writer:
                writer.write_table(stats_table)

            complete_ids: set[str]
            clean_ids: set[str]
            if summaries_rows is not None:
                complete_ids = {
                    "" if s.get("traceid") is None else str(s["traceid"]).strip()
                    for s in summaries_rows
                    if s.get("is_structurally_complete")
                }
                clean_ids = {
                    "" if s.get("traceid") is None else str(s["traceid"]).strip()
                    for s in summaries_rows
                    if s.get("is_clean_trace")
                }
            else:
                complete_ids = set()
                clean_ids = set()

            for call in calls_rows:
                tid = "" if call.get("traceid") is None else str(call["traceid"]).strip()
                depth = _coerce_int(call.get("call_depth")) or 0
                rpctype = "" if call.get("rpctype") is None else str(call["rpctype"])
                is_sl = _is_self_loop_call(call)

                # Accumulate comm_type_by_depth
                if only_complete_traces and complete_ids is not None and tid not in complete_ids:
                    comm_excl_incomplete += 1
                elif depth <= 0:
                    comm_excl_non_pos_depth += 1
                else:
                    comm_counts_by_depth_type[(depth, rpctype)] += 1
                    if is_sl:
                        comm_self_loops_by_depth_type[(depth, rpctype)] += 1
                    comm_totals_by_depth[depth] += 1

                # Accumulate Luo Fig. 8b breakdown
                if only_complete_traces and complete_ids is not None and tid not in complete_ids:
                    fig8b_excl_incomplete += 1
                elif only_clean_traces and clean_ids is not None and tid not in clean_ids:
                    fig8b_excl_unclean += 1
                elif depth <= 0:
                    fig8b_excl_non_pos += 1
                elif depth == 1:
                    fig8b_depth1_counts[rpctype] += 1
                    if is_sl:
                        fig8b_depth1_self_loops[rpctype] += 1
                else:
                    fig8b_depth_ge_2_counts[(depth, rpctype)] += 1
                    if is_sl:
                        fig8b_depth_ge_2_self_loops[(depth, rpctype)] += 1

            del calls_rows

        comm_type_by_depth: list[dict[str, Any]] = []
        for (depth, rpctype), count in sorted(comm_counts_by_depth_type.items()):
            denom = comm_totals_by_depth[depth]
            sl = comm_self_loops_by_depth_type[(depth, rpctype)]
            comm_type_by_depth.append(
                {
                    "call_depth": depth,
                    "rpctype": rpctype,
                    "luo_category": map_rpctype_to_luo_category(rpctype, depth),
                    "call_count": count,
                    "self_loop_call_count": sl,
                    "non_self_loop_call_count": count - sl,
                    "total_calls_at_depth": denom,
                    "share": count / denom if denom > 0 else 0.0,
                    "excluded_non_positive_depth_count": comm_excl_non_pos_depth,
                }
            )

        luo_fig8b = _finalize_luo_fig8b_breakdown(
            depth1_counts=fig8b_depth1_counts,
            depth1_self_loops=fig8b_depth1_self_loops,
            depth_ge_2_counts=fig8b_depth_ge_2_counts,
            depth_ge_2_self_loops=fig8b_depth_ge_2_self_loops,
            excluded_non_positive_depth=fig8b_excl_non_pos,
            excluded_incomplete_trace=fig8b_excl_incomplete,
            excluded_unclean_trace=fig8b_excl_unclean,
        )

        out_root.mkdir(parents=True, exist_ok=True)
        _atomic_swap_directory(staging_trace_stats, out_root / "trace_stats")

        comm_parquet = out_root / "comm_type_by_depth.parquet"
        comm_table = pa.Table.from_pylist(
            comm_type_by_depth, schema=COMM_TYPE_BY_DEPTH_SCHEMA
        )
        with pq.ParquetWriter(
            comm_parquet, COMM_TYPE_BY_DEPTH_SCHEMA, compression=codec
        ) as writer:
            writer.write_table(comm_table)

        comm_json = out_root / "comm_type_by_depth.json"
        comm_json.write_text(json.dumps(comm_type_by_depth, indent=2), encoding="utf-8")

        fig8b_json = out_root / "luo_fig8b_comm_breakdown.json"
        fig8b_json.write_text(json.dumps(luo_fig8b, indent=2), encoding="utf-8")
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
        "partition_count": len(partitions),
        "partitions": [k for k, _, _ in partitions],
        "compression": codec,
        "memory_limit": memory_limit,
        "only_complete_traces": only_complete_traces,
        "only_clean_traces": only_clean_traces,
        "total_trace_count": total_trace_count,
        "total_call_count": total_call_count,
        "structurally_complete_trace_count": complete_trace_count,
        "clean_trace_count": clean_trace_count,
        "comm_type_by_depth_rows": len(comm_type_by_depth),
        "comm_type_by_depth": comm_type_by_depth,
        "luo_fig8b_comm_breakdown": luo_fig8b,
        "output_paths": {
            "trace_stats": str(out_root / "trace_stats"),
            "comm_type_by_depth_parquet": str(out_root / "comm_type_by_depth.parquet"),
            "comm_type_by_depth_json": str(out_root / "comm_type_by_depth.json"),
            "luo_fig8b_comm_breakdown_json": str(out_root / "luo_fig8b_comm_breakdown.json"),
        },
    }
