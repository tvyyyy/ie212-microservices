"""Gold service-minute complete time index and 30s->60s alignment (T20).

Enforces live-verified cadence rules from docs/decisions.md and agents_ie212.md §5.2:
- Both `Node` and `MSResource` sample every 30,000 ms (`ts % 30000 == 0`).
- Aligning 30s -> 60s maps `:00` and `:30` of minute `t` strictly to
  `minute_ts = (ts // 60000) * 60000` (never mixing `:30` from `t + 1`).
- Builds a complete `(service_id, minute_ts)` index grid, maps containers -> services -> hosts,
  verifies key uniqueness, and audits row multiplication factor (`≈ 1.0`).
"""

from __future__ import annotations

from collections import defaultdict
import math
from typing import Any, Iterable, Mapping, Sequence


def _to_finite_float(val: Any) -> float | None:
    """Coerce numeric value to a finite float, rejecting None, bool, NaN, Inf, and bad strings."""
    if val is None or isinstance(val, bool):
        return None
    try:
        fval = float(val)
    except (TypeError, ValueError):
        return None
    return fval if math.isfinite(fval) else None


def _coerce_int_ts(val: Any, field_name: str) -> int:
    """Strictly parse an integer timestamp/step value, rejecting None, bool, NaN, Inf, and non-integers."""
    if val is None or isinstance(val, bool):
        raise ValueError(f"{field_name} must be an integer, got {val!r}")
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        if not math.isfinite(val) or not val.is_integer():
            raise ValueError(f"{field_name} must be an integer, got {val!r}")
        return int(val)
    if isinstance(val, str):
        stripped = val.strip()
        if not stripped:
            raise ValueError(f"{field_name} must be an integer, got {val!r}")
        try:
            return int(stripped)
        except ValueError as exc:
            raise ValueError(f"{field_name} must be an integer, got {val!r}") from exc
    raise ValueError(f"{field_name} must be an integer, got {val!r}")


def _is_explicit_true(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value == 1
    if isinstance(value, float):
        return math.isfinite(value) and value == 1.0
    if isinstance(value, str):
        return value.strip().lower() in {"true", "1", "yes"}
    return False


def _safe_mean(values: Sequence[float]) -> float | None:
    """Compute an overflow-safe finite arithmetic mean using pre-division and math.fsum."""
    if not values:
        return None
    n = len(values)
    mean = math.fsum(v / n for v in values)
    return mean if math.isfinite(mean) else None


def _safe_weighted_mean(pairs: Sequence[tuple[float, float]]) -> float | None:
    """Compute an overflow-safe finite weighted mean for (value, positive_weight) pairs."""
    if not pairs:
        return None
    max_w = max(w for _, w in pairs)
    if not math.isfinite(max_w) or max_w <= 0.0:
        return None
    scaled = [w / max_w for _, w in pairs]
    denom = math.fsum(scaled)
    if not math.isfinite(denom) or denom <= 0.0:
        return None
    mean = math.fsum(v * (sw / denom) for (v, _), sw in zip(pairs, scaled))
    return mean if math.isfinite(mean) else None


def _normalize_host_id(val: Any) -> str | None:
    if val is None or isinstance(val, bool):
        return None
    text = str(val).strip()
    return text if text else None


def _extract_container_host_weights(rrow: Mapping[str, Any]) -> dict[str, float]:
    """Extract normalized host weight distribution summing to 1.0 for a container-minute."""
    raw_weights = rrow.get("nodeid_weights")
    if isinstance(raw_weights, Mapping) and raw_weights:
        weights: dict[str, float] = defaultdict(float)
        for k, v in raw_weights.items():
            nid = _normalize_host_id(k)
            w = _to_finite_float(v)
            if nid is not None and w is not None and w > 0.0:
                weights[nid] += w
        if weights:
            max_w = max(weights.values())
            if max_w > 0.0:
                scaled = {nid: w / max_w for nid, w in weights.items()}
                total = math.fsum(scaled.values())
                if total > 0.0 and math.isfinite(total):
                    return {nid: sw / total for nid, sw in scaled.items()}

    raw_values = rrow.get("nodeid_values")
    if raw_values is None:
        raw_values = rrow.get("nodeids")
    if raw_values is not None and not isinstance(raw_values, (str, bytes)) and isinstance(raw_values, Iterable):
        hosts = sorted({nid for item in raw_values if (nid := _normalize_host_id(item)) is not None})
        if hosts:
            w = 1.0 / len(hosts)
            return {nid: w for nid in hosts}

    raw_nid = rrow.get("nodeid")
    if raw_nid is not None and not isinstance(raw_nid, (str, bytes)) and isinstance(raw_nid, Iterable):
        hosts = sorted({nid for item in raw_nid if (nid := _normalize_host_id(item)) is not None})
        if hosts:
            w = 1.0 / len(hosts)
            return {nid: w for nid in hosts}
    if isinstance(raw_nid, str) and "," in raw_nid:
        hosts = sorted({nid for part in raw_nid.split(",") if (nid := _normalize_host_id(part)) is not None})
        if hosts:
            w = 1.0 / len(hosts)
            return {nid: w for nid in hosts}
    nid = _normalize_host_id(raw_nid)
    if nid is not None:
        return {nid: 1.0}
    return {}


def align_30s_to_60s(
    rows: Iterable[Mapping[str, Any]],
    entity_keys: Sequence[str],
    value_columns: Sequence[str],
    cadence_ms: int = 30_000,
    minute_ms: int = 60_000,
    passthrough_keys: Sequence[str] = (),
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Aggregate 30s measurements strictly within each 60s minute `[t, t + 60s)`."""
    if not entity_keys:
        raise ValueError("entity_keys must be non-empty")
    cadence_ms = _coerce_int_ts(cadence_ms, "cadence_ms")
    minute_ms = _coerce_int_ts(minute_ms, "minute_ms")
    if cadence_ms <= 0:
        raise ValueError("cadence_ms must be > 0")
    if minute_ms <= 0:
        raise ValueError("minute_ms must be > 0")
    if minute_ms % cadence_ms != 0:
        raise ValueError("minute_ms must be divisible by cadence_ms")

    expected_half_windows = minute_ms // cadence_ms
    grouped: dict[tuple[Any, ...], list[tuple[int, Mapping[str, Any]]]] = defaultdict(list)
    input_count = 0
    misaligned_count = 0

    for row in rows:
        input_count += 1
        ts = _coerce_int_ts(row["timestamp"], "timestamp")
        if ts % cadence_ms != 0:
            misaligned_count += 1
            continue
        minute_ts = (ts // minute_ms) * minute_ms
        key = tuple(row[k] for k in entity_keys) + (minute_ts,)
        grouped[key].append((ts, row))

    aligned_rows: list[dict[str, Any]] = []
    partial_minute_count = 0
    duplicate_half_window_count = 0
    duplicate_half_window_rows_dropped = 0
    conflicting_half_window_groups = 0
    non_finite_value_count = 0

    for key, bucket in sorted(
        grouped.items(),
        key=lambda kv: (
            tuple("" if x is None else str(x) for x in kv[0][:-1]),
            kv[0][-1],
        ),
    ):
        entity_dict = dict(zip(entity_keys, key[:-1]))
        minute_ts = key[-1]
        by_ts: dict[int, list[Mapping[str, Any]]] = defaultdict(list)
        for ts, r in bucket:
            by_ts[ts].append(r)

        unique_ts = sorted(by_ts.keys())
        raw_rows_in_minute = len(bucket)
        if raw_rows_in_minute > len(unique_ts):
            duplicate_half_window_count += 1
            duplicate_half_window_rows_dropped += raw_rows_in_minute - len(unique_ts)
        is_partial = len(unique_ts) < expected_half_windows
        if is_partial:
            partial_minute_count += 1

        out: dict[str, Any] = {
            **entity_dict,
            "minute_ts": minute_ts,
            "half_window_sample_count": len(unique_ts),
            "raw_rows_in_minute": raw_rows_in_minute,
            "is_partial_minute": is_partial,
        }

        bucket_has_conflict = False
        for pk in passthrough_keys:
            pk_weights: dict[str, float] = defaultdict(float)
            for ts in unique_ts:
                ts_vals = sorted(
                    {
                        h
                        for r in by_ts[ts]
                        if (h := _normalize_host_id(r.get(pk))) is not None
                    }
                )
                if len(ts_vals) > 1:
                    bucket_has_conflict = True
                if ts_vals:
                    share = 1.0 / len(ts_vals)
                    for h in ts_vals:
                        pk_weights[h] += share

            total_w = sum(pk_weights.values())
            vals = sorted(pk_weights.keys())
            out[pk] = vals[0] if len(vals) == 1 else None
            out[f"{pk}_ambiguous_in_minute"] = len(vals) > 1
            out[f"{pk}_values"] = vals
            out[f"{pk}_weights"] = (
                {h: pk_weights[h] / total_w for h in vals} if total_w > 0.0 else {}
            )

        for col in value_columns:
            per_ts_vals: list[float] = []
            for ts in unique_ts:
                ts_nums: list[float] = []
                for r in by_ts[ts]:
                    raw_v = r.get(col)
                    fval = _to_finite_float(raw_v)
                    if fval is None:
                        if raw_v is not None:
                            non_finite_value_count += 1
                    else:
                        ts_nums.append(fval)
                if ts_nums:
                    if max(ts_nums) - min(ts_nums) > 1e-12:
                        bucket_has_conflict = True
                    ts_mean = _safe_mean(ts_nums)
                    if ts_mean is not None:
                        per_ts_vals.append(ts_mean)
            out[col] = _safe_mean(per_ts_vals)

        if bucket_has_conflict:
            conflicting_half_window_groups += 1

        aligned_rows.append(out)

    stats = {
        "input_row_count": input_count,
        "misaligned_row_count": misaligned_count,
        "output_minute_row_count": len(aligned_rows),
        "partial_minute_count": partial_minute_count,
        "duplicate_half_window_groups": duplicate_half_window_count,
        "duplicate_half_window_rows_dropped": duplicate_half_window_rows_dropped,
        "conflicting_half_window_groups": conflicting_half_window_groups,
        "non_finite_value_count": non_finite_value_count,
        "is_unique_key": len(aligned_rows) == len(grouped),
    }
    return aligned_rows, stats


def build_service_minute_index(
    services: Iterable[str],
    min_minute_ts: int,
    max_minute_ts: int,
    resource_minute_rows: Iterable[Mapping[str, Any]] = (),
    node_minute_rows: Iterable[Mapping[str, Any]] = (),
    label_rows: Iterable[Mapping[str, Any]] = (),
    minute_step_ms: int = 60_000,
    host_to_service_weighting: str = "container_count_weighted",
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Build complete `(service_id, minute_ts)` index with pre-aggregated host mappings.

    Pre-aggregates container -> service -> host at `(service_id, minute_ts)` grain before
    joining onto the complete grid so `row_multiplication_factor` stays strictly `1.0`.
    """
    service_list = sorted({str(s) for s in services if s is not None})
    min_minute_ts = _coerce_int_ts(min_minute_ts, "min_minute_ts")
    max_minute_ts = _coerce_int_ts(max_minute_ts, "max_minute_ts")
    minute_step_ms = _coerce_int_ts(minute_step_ms, "minute_step_ms")
    if minute_step_ms <= 0:
        raise ValueError("minute_step_ms must be > 0")
    if max_minute_ts < min_minute_ts:
        raise ValueError("max_minute_ts must be >= min_minute_ts")
    if min_minute_ts % minute_step_ms != 0:
        raise ValueError(
            "min_minute_ts must be aligned to minute_step_ms (min_minute_ts % minute_step_ms == 0)"
        )
    if host_to_service_weighting not in ("container_count_weighted", "unweighted"):
        raise ValueError(
            f"Unsupported host_to_service_weighting: {host_to_service_weighting!r}"
        )

    minutes = list(range(min_minute_ts, max_minute_ts + 1, minute_step_ms))

    # Index Node utilization by (nodeid, minute_ts)
    node_lookup: dict[tuple[str, int], Mapping[str, Any]] = {}
    node_dup_keys = 0
    for nrow in node_minute_rows:
        nid = _normalize_host_id(nrow.get("nodeid"))
        if nid is None:
            continue
        mts = _coerce_int_ts(nrow["minute_ts"], "minute_ts")
        nkey = (nid, mts)
        if nkey in node_lookup:
            node_dup_keys += 1
        else:
            node_lookup[nkey] = nrow

    # Pre-aggregate MSResource at (msname, minute_ts) to prevent join fan-out
    res_by_svc_min: dict[tuple[str, int], list[Mapping[str, Any]]] = defaultdict(list)
    seen_container_min: set[tuple[str, str, int]] = set()
    dup_container_min = 0
    for rrow in resource_minute_rows:
        mts = _coerce_int_ts(rrow["minute_ts"], "minute_ts")
        ckey = (str(rrow["msname"]), str(rrow["msinstanceid"]), mts)
        if ckey in seen_container_min:
            dup_container_min += 1
            continue
        seen_container_min.add(ckey)
        res_by_svc_min[(ckey[0], ckey[2])].append(rrow)

    label_lookup: dict[tuple[str, int], Mapping[str, Any]] = {}
    dup_label_keys = 0
    for lrow in label_rows:
        origin_mts = _coerce_int_ts(
            lrow["forecast_origin_minute"], "forecast_origin_minute"
        )
        if lrow.get("target_minute") is not None:
            target_mts = _coerce_int_ts(lrow["target_minute"], "target_minute")
            if target_mts <= origin_mts:
                raise ValueError(
                    f"label target_minute ({target_mts}) must be > forecast_origin_minute ({origin_mts})"
                )
        lkey = (str(lrow["service_id"]), origin_mts)
        if lkey in label_lookup:
            dup_label_keys += 1
        else:
            label_lookup[lkey] = lrow

    grid_rows: list[dict[str, Any]] = []
    seen_grid_keys: set[tuple[str, int]] = set()
    matched_resource_minutes = 0
    matched_host_minutes = 0
    matched_label_minutes = 0
    migrated_container_minutes = 0

    for svc in service_list:
        for mts in minutes:
            gkey = (svc, mts)
            seen_grid_keys.add(gkey)
            containers = res_by_svc_min.get(gkey, [])

            host_weights: dict[str, float] = defaultdict(float)
            for c in containers:
                c_weights = _extract_container_host_weights(c)
                if len(c_weights) > 1:
                    migrated_container_minutes += 1
                for nid, w in c_weights.items():
                    host_weights[nid] += w
            node_ids = sorted(host_weights.keys())

            cpus = [
                fval
                for c in containers
                if (fval := _to_finite_float(c.get("instance_cpu_usage"))) is not None
            ]
            mems = [
                fval
                for c in containers
                if (fval := _to_finite_float(c.get("instance_memory_usage"))) is not None
            ]
            mean_inst_cpu = _safe_mean(cpus)
            mean_inst_mem = _safe_mean(mems)

            # Aggregate host utilization across hosts with independent finite-metric denominators
            cpu_pairs: list[tuple[float, float]] = []
            mem_pairs: list[tuple[float, float]] = []
            for nid in node_ids:
                w = 1.0 if host_to_service_weighting == "unweighted" else host_weights[nid]
                if not math.isfinite(w) or w <= 0.0:
                    continue
                ninfo = node_lookup.get((nid, mts))
                if ninfo is None:
                    continue
                ncpu = _to_finite_float(ninfo.get("node_cpu_usage"))
                if ncpu is not None:
                    cpu_pairs.append((ncpu, w))
                nmem = _to_finite_float(ninfo.get("node_memory_usage"))
                if nmem is not None:
                    mem_pairs.append((nmem, w))

            mean_host_cpu = _safe_weighted_mean(cpu_pairs)
            mean_host_mem = _safe_weighted_mean(mem_pairs)
            has_host_mapping = (mean_host_cpu is not None) or (mean_host_mem is not None)

            if containers:
                matched_resource_minutes += 1
            if has_host_mapping:
                matched_host_minutes += 1

            lbl = label_lookup.get(gkey)
            if lbl is not None:
                matched_label_minutes += 1

            mean_rt_ms = _to_finite_float(lbl.get("mean_rt_ms")) if lbl is not None else None
            y_mean_rpc_rt_ms = (
                _to_finite_float(lbl.get("y_mean_rpc_rt_ms")) if lbl is not None else None
            )
            total_mcr = (
                _to_finite_float(lbl.get("total_provider_rpc_mcr"))
                if lbl is not None
                else None
            )
            has_valid_target = (
                _is_explicit_true(lbl.get("has_valid_target"))
                and (y_mean_rpc_rt_ms is not None)
                if lbl is not None
                else False
            )
            target_minute = (
                _coerce_int_ts(lbl["target_minute"], "target_minute")
                if (lbl is not None and lbl.get("target_minute") is not None)
                else (mts + minute_step_ms)
            )
            label_status = (
                lbl.get("label_status") if lbl is not None else "missing_label_record"
            )
            target_missing_reason = (
                lbl.get("target_missing_reason")
                if lbl is not None
                else "missing_label_record"
            )

            has_features_a = bool(
                containers
                and mean_inst_cpu is not None
                and mean_inst_mem is not None
                and mean_rt_ms is not None
                and total_mcr is not None
            )
            has_features_b = has_features_a
            has_features_c = bool(
                has_features_b
                and mean_host_cpu is not None
                and mean_host_mem is not None
            )

            grid_rows.append(
                {
                    "service_id": svc,
                    "minute_ts": mts,
                    "forecast_origin_minute": mts,
                    "target_minute": target_minute,
                    "container_count": len(containers),
                    "host_count": len(node_ids),
                    "host_ids": node_ids,
                    "mean_instance_cpu_usage": mean_inst_cpu,
                    "mean_instance_memory_usage": mean_inst_mem,
                    "mean_host_cpu_usage": mean_host_cpu,
                    "mean_host_memory_usage": mean_host_mem,
                    "has_resource_mapping": bool(containers),
                    "has_host_mapping": has_host_mapping,
                    "has_label_record": lbl is not None,
                    "mean_rt_ms": mean_rt_ms,
                    "total_provider_rpc_mcr": total_mcr,
                    "label_status": label_status,
                    "y_mean_rpc_rt_ms": y_mean_rpc_rt_ms,
                    "has_valid_target": has_valid_target,
                    "target_missing_reason": target_missing_reason,
                    "has_features_a": has_features_a,
                    "has_features_b": has_features_b,
                    "has_features_c": has_features_c,
                }
            )

    expected_rows = len(service_list) * len(minutes)
    stats = {
        "service_count": len(service_list),
        "minute_count": len(minutes),
        "expected_grid_rows": expected_rows,
        "actual_grid_rows": len(grid_rows),
        "unique_key_count": len(seen_grid_keys),
        "is_unique_service_minute": len(grid_rows) == len(seen_grid_keys),
        "row_multiplication_factor": (
            len(grid_rows) / expected_rows if expected_rows > 0 else 1.0
        ),
        "host_to_service_weighting": host_to_service_weighting,
        "duplicate_node_keys_ignored": node_dup_keys,
        "duplicate_container_keys_ignored": dup_container_min,
        "duplicate_label_keys_ignored": dup_label_keys,
        "migrated_container_minutes": migrated_container_minutes,
        "matched_resource_minutes": matched_resource_minutes,
        "matched_host_minutes": matched_host_minutes,
        "matched_label_minutes": matched_label_minutes,
    }
    return grid_rows, stats
