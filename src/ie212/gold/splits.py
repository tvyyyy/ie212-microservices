"""Chronological 70/15/15 splits, train_only warm-up graph boundary, and common cohort (T24).

Implements anti-leakage rules from docs/split_cohort.md and agents_ie212.md §6.3 & §8.1:
- Global chronological 70/15/15 split by target timestamp `t + 1` (never random row split).
- Dedicated warm-up window inside Train (`0..warmup_end`) for constructing `train_only`
  service dependency graphs; model training only uses origins strictly after warm-up.
- Services unseen in `train_only` graph are flagged `is_unseen_in_train_graph=True`
  without peeking at future edges.
- Common cohort intersection across feature sets A, B, and C with exact sample-loss logging.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any, Iterable, Mapping


@dataclass(frozen=True)
class TemporalSplitBoundaries:
    """Chronological boundaries shared across all services."""

    min_target_minute: int
    max_target_minute: int
    train_end_minute: int
    val_end_minute: int
    graph_warmup_end_minute: int
    total_unique_minutes: int
    train_minute_count: int
    val_minute_count: int
    test_minute_count: int
    warmup_minute_count: int


def _parse_strict_int(value: Any, field_name: str) -> int:
    """Strictly parse an integer timestamp/parameter, rejecting None, bool, NaN, Inf, and non-integers."""
    if value is None or isinstance(value, bool):
        raise ValueError(f"{field_name} must be an integer, got {value!r}")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            raise ValueError(f"{field_name} must be an integer, got {value!r}")
        return int(value)
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise ValueError(f"{field_name} must be an integer, got {value!r}")
        try:
            return int(stripped)
        except ValueError as exc:
            raise ValueError(f"{field_name} must be an integer, got {value!r}") from exc
    raise ValueError(f"{field_name} must be an integer, got {value!r}")


def _parse_finite_timestamp(value: Any) -> int | float | None:
    """Safely parse a finite timestamp for non-raising call filtering."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        try:
            return int(stripped)
        except ValueError:
            try:
                fval = float(stripped)
            except ValueError:
                return None
            return fval if math.isfinite(fval) else None
    return None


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


def compute_temporal_split_boundaries(
    target_minutes: Iterable[int],
    train_ratio: float = 0.70,
    val_ratio: float = 0.15,
    test_ratio: float = 0.15,
    warmup_minutes: int | None = 180,
    warmup_fraction_fallback: float = 0.35,
) -> TemporalSplitBoundaries:
    """Compute global chronological boundaries on sorted unique `target_minute` values."""
    for name, ratio in (
        ("train_ratio", train_ratio),
        ("val_ratio", val_ratio),
        ("test_ratio", test_ratio),
    ):
        if (
            isinstance(ratio, bool)
            or not isinstance(ratio, (int, float))
            or not math.isfinite(ratio)
            or ratio <= 0.0
        ):
            raise ValueError(f"{name} must be finite and strictly positive, got {ratio!r}")
    if not abs((train_ratio + val_ratio + test_ratio) - 1.0) < 1e-6:
        raise ValueError("Split ratios must sum to 1.0")

    if (
        isinstance(warmup_fraction_fallback, bool)
        or not isinstance(warmup_fraction_fallback, (int, float))
        or not math.isfinite(warmup_fraction_fallback)
        or not (0.0 < warmup_fraction_fallback < 1.0)
    ):
        raise ValueError("warmup_fraction_fallback must be in (0, 1)")

    if warmup_minutes is not None:
        warmup_minutes = _parse_strict_int(warmup_minutes, "warmup_minutes")
        if warmup_minutes < 1:
            raise ValueError("warmup_minutes must be >= 1")

    unique_mins = sorted({_parse_strict_int(m, "target_minute") for m in target_minutes})
    n = len(unique_mins)
    if n < 5:
        raise ValueError("Need at least 5 unique target minutes to form train/val/test splits.")

    train_count = max(2, int(round(n * train_ratio)))
    val_count = max(1, int(round(n * val_ratio)))
    if train_count + val_count >= n:
        train_count = max(2, n - 2)
        val_count = 1
    test_count = n - train_count - val_count

    train_mins = unique_mins[:train_count]
    val_mins = unique_mins[train_count : train_count + val_count]

    if warmup_minutes is not None and warmup_minutes < train_count:
        wu_count = warmup_minutes
    else:
        wu_count = max(1, min(train_count - 1, int(round(train_count * warmup_fraction_fallback))))

    return TemporalSplitBoundaries(
        min_target_minute=unique_mins[0],
        max_target_minute=unique_mins[-1],
        train_end_minute=train_mins[-1],
        val_end_minute=val_mins[-1],
        graph_warmup_end_minute=train_mins[wu_count - 1],
        total_unique_minutes=n,
        train_minute_count=train_count,
        val_minute_count=val_count,
        test_minute_count=test_count,
        warmup_minute_count=wu_count,
    )


def filter_calls_for_train_only_graph(
    calls: Iterable[Mapping[str, Any]],
    boundaries: TemporalSplitBoundaries,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Retain only calls strictly before `boundaries.graph_warmup_end_minute` (`timestamp_ms < cutoff`)."""
    cutoff = boundaries.graph_warmup_end_minute
    retained: list[dict[str, Any]] = []
    retained_services: set[str] = set()
    input_count = 0
    excluded_at_or_after = 0
    excluded_at_boundary = 0
    excluded_invalid_ts = 0

    for call in calls:
        input_count += 1
        raw_ts = call.get("timestamp_ms")
        if raw_ts is None:
            raw_ts = call.get("timestamp")

        ts = _parse_finite_timestamp(raw_ts)
        if ts is None:
            excluded_invalid_ts += 1
            continue

        if ts < cutoff:
            copied = dict(call)
            retained.append(copied)
            if copied.get("um") is not None:
                retained_services.add(str(copied["um"]))
            if copied.get("dm") is not None:
                retained_services.add(str(copied["dm"]))
        else:
            excluded_at_or_after += 1
            if ts == cutoff:
                excluded_at_boundary += 1

    stats = {
        "snapshot_name": "train_only",
        "cutoff_minute_exclusive": cutoff,
        "input_call_count": input_count,
        "retained_call_count": len(retained),
        "excluded_at_or_after_cutoff_count": excluded_at_or_after,
        "excluded_at_boundary_count": excluded_at_boundary,
        "excluded_invalid_timestamp_count": excluded_invalid_ts,
        "excluded_total_count": excluded_at_or_after + excluded_invalid_ts,
        "retained_service_count": len(retained_services),
    }
    return retained, stats


def assign_split_and_warmup_flags(
    rows: Iterable[Mapping[str, Any]],
    boundaries: TemporalSplitBoundaries,
    train_graph_services: Iterable[str] = (),
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Assign `split` (`train_warmup`, `train`, `validation`, `test`) and `unseen` flags."""
    known_train_services = {str(s) for s in (train_graph_services or ()) if s is not None}
    out_rows: list[dict[str, Any]] = []
    counts = {"train_warmup": 0, "train": 0, "validation": 0, "test": 0, "unseen_rows": 0}

    for row in rows:
        target_min = _parse_strict_int(row["target_minute"], "target_minute")

        has_origin = (
            "forecast_origin_minute" in row and row["forecast_origin_minute"] is not None
        )
        has_minute_ts = "minute_ts" in row and row["minute_ts"] is not None
        origin_min: int | None = None
        minute_ts_val: int | None = None

        if has_origin:
            origin_min = _parse_strict_int(
                row["forecast_origin_minute"], "forecast_origin_minute"
            )
            if origin_min >= target_min:
                raise ValueError(
                    f"forecast_origin_minute ({origin_min}) must be < target_minute ({target_min})"
                )

        if has_minute_ts:
            minute_ts_val = _parse_strict_int(row["minute_ts"], "minute_ts")
            if minute_ts_val >= target_min:
                raise ValueError(
                    f"minute_ts ({minute_ts_val}) must be < target_minute ({target_min})"
                )
            if origin_min is not None and origin_min != minute_ts_val:
                raise ValueError(
                    f"forecast_origin_minute ({origin_min}) != minute_ts ({minute_ts_val})"
                )

        svc = str(row["service_id"])
        if target_min <= boundaries.graph_warmup_end_minute:
            split = "train_warmup"
        elif target_min <= boundaries.train_end_minute:
            split = "train"
        elif target_min <= boundaries.val_end_minute:
            split = "validation"
        else:
            split = "test"

        is_unseen = svc not in known_train_services
        counts[split] += 1
        if is_unseen:
            counts["unseen_rows"] += 1

        copied = dict(row)
        if not has_origin and minute_ts_val is not None:
            copied["forecast_origin_minute"] = minute_ts_val
        copied["split"] = split
        copied["is_train_warmup"] = split == "train_warmup"
        copied["is_unseen_in_train_graph"] = is_unseen
        out_rows.append(copied)

    return out_rows, counts


def build_common_cohort(
    rows: Iterable[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Filter to post-warmup rows valid across common A/B/C cohort and log loss per step."""
    materialized = [dict(r) for r in rows]
    n_total = len(materialized)

    def _svc_count(seq: Sequence[Mapping[str, Any]] | list[dict[str, Any]]) -> int:
        return len({str(r["service_id"]) for r in seq})

    step_label = [r for r in materialized if _is_explicit_true(r.get("has_valid_target", False))]
    step_post_warmup = [
        r
        for r in step_label
        if isinstance(r.get("split"), str)
        and r.get("split") in {"train", "validation", "test"}
        and not _is_explicit_true(r.get("is_train_warmup", False))
    ]
    step_a = [r for r in step_post_warmup if _is_explicit_true(r.get("has_features_a", False))]
    step_b = [r for r in step_a if _is_explicit_true(r.get("has_features_b", False))]
    step_c = [r for r in step_b if _is_explicit_true(r.get("has_features_c", False))]

    total_services = _svc_count(materialized)
    valid_target_services = _svc_count(step_label)
    post_warmup_services = _svc_count(step_post_warmup)
    a_services = _svc_count(step_a)
    b_services = _svc_count(step_b)
    c_services = _svc_count(step_c)

    split_counts = {"train": 0, "validation": 0, "test": 0}
    for r in step_c:
        sp = r.get("split")
        if sp in split_counts:
            split_counts[sp] += 1

    loss_log = {
        "total_rows": n_total,
        "after_valid_target": len(step_label),
        "dropped_invalid_target": n_total - len(step_label),
        "after_exclude_warmup": len(step_post_warmup),
        "dropped_warmup": len(step_label) - len(step_post_warmup),
        "after_feature_set_A": len(step_a),
        "dropped_missing_A": len(step_post_warmup) - len(step_a),
        "after_feature_set_B": len(step_b),
        "dropped_missing_B": len(step_a) - len(step_b),
        "after_feature_set_C_common_cohort": len(step_c),
        "dropped_missing_C": len(step_b) - len(step_c),
        "common_cohort_service_count": c_services,
        "total_service_count": total_services,
        "after_valid_target_service_count": valid_target_services,
        "dropped_invalid_target_services": total_services - valid_target_services,
        "after_exclude_warmup_service_count": post_warmup_services,
        "dropped_warmup_services": valid_target_services - post_warmup_services,
        "after_feature_set_A_service_count": a_services,
        "dropped_missing_A_services": post_warmup_services - a_services,
        "after_feature_set_B_service_count": b_services,
        "dropped_missing_B_services": a_services - b_services,
        "dropped_missing_C_services": b_services - c_services,
        "common_cohort_split_counts": split_counts,
    }
    return step_c, loss_log


def compute_expanding_graph_cutoffs(
    boundaries: TemporalSplitBoundaries,
    *,
    initial_warmup_minutes: int = 60,
    step_minutes: int = 60,
    minute_ms: int = 60_000,
) -> list[int]:
    """Compute causal expanding pre-t graph snapshot cutoffs strictly capped at `train_end_minute`."""
    if initial_warmup_minutes < 1 or step_minutes < 1:
        raise ValueError("initial_warmup_minutes and step_minutes must be >= 1")
    start_cutoff = boundaries.min_target_minute + initial_warmup_minutes * minute_ms
    if start_cutoff > boundaries.train_end_minute:
        return [boundaries.graph_warmup_end_minute]
    cutoffs: list[int] = []
    cur = start_cutoff
    step_ms = step_minutes * minute_ms
    while cur <= boundaries.train_end_minute:
        cutoffs.append(cur)
        cur += step_ms
    if boundaries.train_end_minute not in cutoffs:
        cutoffs.append(boundaries.train_end_minute)
    return sorted(set(cutoffs))
