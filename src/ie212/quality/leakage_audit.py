"""P2 anti-leakage stage gate audit (T45a).

Enforces the six mandatory causality, alignment, deduplication, split-boundary,
warm-up graph isolation, and Alibaba Issue #119 expression guards before Week 3
feature engineering (A/B/C) and forecasting models run.
"""

from __future__ import annotations

import math
import os
from pathlib import Path
import re
import shutil
import tempfile
from typing import Any, Iterable, Mapping

from ie212.gold.splits import TemporalSplitBoundaries

_WINDOWS_DRIVE_PATH_RE = re.compile(r"[A-Za-z]:\\")
_FORBIDDEN_CPU_SUBTRACT_RE = re.compile(
    r"node_cpu\w*\s*-\s*sum\(\s*(?:instance|container)_cpu",
    re.IGNORECASE,
)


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


def _to_finite_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        fval = float(value)
    except (TypeError, ValueError):
        return None
    return fval if math.isfinite(fval) else None


def _to_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer():
            return int(value)
        return None
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        try:
            return int(stripped)
        except ValueError:
            return None
    return None


def _get_boundary_value(
    boundaries: TemporalSplitBoundaries | Mapping[str, Any] | None,
    key: str,
) -> int | None:
    if boundaries is None:
        return None
    if isinstance(boundaries, Mapping):
        return _to_int(boundaries.get(key))
    return _to_int(getattr(boundaries, key, None))


def _check_target_label_integrity(
    label_list: list[Mapping[str, Any]],
    service_minute_list: list[Mapping[str, Any]],
    step_ms: int,
) -> tuple[bool, list[str]]:
    violations: list[str] = []
    origin_index: dict[tuple[str, int], Mapping[str, Any]] = {}
    for row in label_list:
        svc = row.get("service_id")
        origin = _to_int(row.get("forecast_origin_minute"))
        if svc is not None and origin is not None:
            origin_index[(str(svc), origin)] = row

    def _inspect_row(row: Mapping[str, Any], source: str) -> None:
        origin = _to_int(
            row.get("forecast_origin_minute")
            if row.get("forecast_origin_minute") is not None
            else row.get("minute_ts")
        )
        target = _to_int(row.get("target_minute"))
        has_valid = _is_explicit_true(row.get("has_valid_target", False))
        y_val = _to_finite_float(row.get("y_mean_rpc_rt_ms"))
        total_mcr = _to_finite_float(row.get("total_provider_rpc_mcr"))
        label_status = str(row.get("label_status") or "")
        missing_reason = row.get("target_missing_reason")

        if origin is not None and target is not None:
            if target <= origin:
                violations.append(
                    f"{source} non-causal target_minute ({target}) <= origin ({origin}) for service {row.get('service_id')!r}"
                )
            elif has_valid and (target - origin) != step_ms:
                violations.append(
                    f"{source} gap lead(1) violation: delta={target - origin}ms != {step_ms}ms for service {row.get('service_id')!r}"
                )

        if has_valid:
            if y_val is None or y_val < 0.0:
                violations.append(
                    f"{source} has_valid_target=True with invalid y_mean_rpc_rt_ms={row.get('y_mean_rpc_rt_ms')!r}"
                )
            if missing_reason not in (None, ""):
                violations.append(
                    f"{source} has_valid_target=True alongside target_missing_reason={missing_reason!r}"
                )
            if y_val is not None and y_val == 0.0:
                svc = row.get("service_id")
                target_row = (
                    origin_index.get((str(svc), target))
                    if (svc is not None and target is not None)
                    else None
                )
                if target_row is not None:
                    t_mcr = _to_finite_float(target_row.get("total_provider_rpc_mcr"))
                    t_stat = str(target_row.get("label_status") or "")
                    bad_target_denom = (
                        (t_mcr is not None and t_mcr <= 0.0)
                        or t_stat in {"zero_denominator", "missing_metric", "window_incompatible"}
                    )
                    contradictory_valid_origin = (
                        label_status == "valid" and (total_mcr is None or total_mcr <= 0.0)
                    )
                    if bad_target_denom or contradictory_valid_origin:
                        violations.append(
                            f"{source} suspected zero-imputation on zero-MCR/missing target for service {row.get('service_id')!r} at target {target}"
                        )
                else:
                    bad_origin_denom = (
                        (total_mcr is not None and total_mcr <= 0.0)
                        or label_status in {"zero_denominator", "missing_metric", "window_incompatible"}
                    )
                    if bad_origin_denom or total_mcr is None:
                        violations.append(
                            f"{source} suspected zero-imputation on zero-MCR/missing target for service {row.get('service_id')!r} at target {target}"
                        )

    for r in label_list:
        _inspect_row(r, "labels")
    for r in service_minute_list:
        if "has_valid_target" in r or "y_mean_rpc_rt_ms" in r:
            _inspect_row(r, "service_minute")

    return len(violations) == 0, violations


def _check_alignment_and_unique_grid(
    service_minute_list: list[Mapping[str, Any]],
    grid_stats: Mapping[str, Any] | None,
    expected_window_ms: int,
) -> tuple[bool, list[str]]:
    violations: list[str] = []
    seen_keys: set[tuple[str, int]] = set()
    dup_count = 0
    misaligned_count = 0

    for row in service_minute_list:
        svc = row.get("service_id")
        mts = _to_int(
            row.get("minute_ts")
            if row.get("minute_ts") is not None
            else row.get("forecast_origin_minute")
        )
        if svc is None or mts is None:
            continue
        if mts % expected_window_ms != 0:
            misaligned_count += 1
        key = (str(svc), mts)
        if key in seen_keys:
            dup_count += 1
        else:
            seen_keys.add(key)

    if dup_count > 0:
        violations.append(f"Duplicate (service_id, minute_ts) keys in service_minute: {dup_count}")
    if misaligned_count > 0:
        violations.append(f"Off-grid minute_ts values in service_minute: {misaligned_count}")

    if grid_stats is not None:
        rmf = _to_finite_float(grid_stats.get("row_multiplication_factor"))
        if rmf is not None and abs(rmf - 1.0) > 1e-9:
            violations.append(
                f"grid_stats row_multiplication_factor={rmf} != 1.0 (30s->60s alignment or join fan-out)"
            )
        if grid_stats.get("is_unique_service_minute") is False:
            violations.append("grid_stats.is_unique_service_minute is False")

    return len(violations) == 0, violations


def _check_call_dedup_and_mq_semantics(
    call_list: list[Mapping[str, Any]],
) -> tuple[bool, list[str]]:
    violations: list[str] = []
    seen_keys: set[tuple[str, str]] = set()
    dup_keys = 0
    bad_mq_count = 0
    bad_single_side_count = 0

    for call in call_list:
        tid = call.get("traceid")
        rid = call.get("rpcid")
        if tid is not None and rid is not None:
            key = (str(tid).strip(), str(rid).strip())
            if key in seen_keys:
                dup_keys += 1
            else:
                seen_keys.add(key)

        rpctype = str(call.get("rpctype") or "")
        raw_rt = _to_finite_float(
            call.get("raw_rt_ms") if call.get("raw_rt_ms") is not None else call.get("rt")
        )
        callee_rt = _to_finite_float(call.get("callee_rt_ms"))
        if rpctype == "mq" and raw_rt is not None and raw_rt < 0.0:
            if callee_rt is not None or not _is_explicit_true(call.get("is_invalid_duration", False)):
                bad_mq_count += 1
        elif rpctype and rpctype not in {"rpc", "http"} and callee_rt is not None:
            bad_single_side_count += 1

    if dup_keys > 0:
        violations.append(f"Un-deduplicated canonical_calls: {dup_keys} duplicate (traceid, rpcid) keys")
    if bad_mq_count > 0:
        violations.append(
            f"Negative mq RT misclassified as callee or missing is_invalid_duration flag: {bad_mq_count}"
        )
    if bad_single_side_count > 0:
        violations.append(
            f"Non-two-sided rpctype carrying callee_rt_ms: {bad_single_side_count}"
        )

    return len(violations) == 0, violations


def _check_chronological_split_boundaries(
    service_minute_list: list[Mapping[str, Any]],
    boundaries: TemporalSplitBoundaries | Mapping[str, Any] | None,
) -> tuple[bool, list[str]]:
    violations: list[str] = []
    by_split: dict[str, list[int]] = {}
    warmup_end = _get_boundary_value(boundaries, "graph_warmup_end_minute")
    train_end = _get_boundary_value(boundaries, "train_end_minute")
    val_end = _get_boundary_value(boundaries, "val_end_minute")

    for row in service_minute_list:
        target = _to_int(row.get("target_minute"))
        origin = _to_int(row.get("forecast_origin_minute"))
        mts = _to_int(row.get("minute_ts"))
        if origin is not None and target is not None and origin >= target:
            violations.append(
                f"forecast_origin_minute ({origin}) >= target_minute ({target}) for {row.get('service_id')!r}"
            )
        if mts is not None and origin is not None and mts != origin:
            violations.append(f"minute_ts ({mts}) != forecast_origin_minute ({origin})")

        split = row.get("split")
        if isinstance(split, str) and target is not None:
            by_split.setdefault(split, []).append(target)
            if warmup_end is not None and train_end is not None and val_end is not None:
                if split == "train_warmup" and target > warmup_end:
                    violations.append(f"train_warmup row at target {target} > warmup_end {warmup_end}")
                elif split == "train" and not (warmup_end < target <= train_end):
                    violations.append(
                        f"train row at target {target} outside ({warmup_end}, {train_end}]"
                    )
                elif split == "validation" and not (train_end < target <= val_end):
                    violations.append(
                        f"validation row at target {target} outside ({train_end}, {val_end}]"
                    )
                elif split == "test" and target <= val_end:
                    violations.append(f"test row at target {target} <= val_end {val_end}")

    ordered_splits = ["train_warmup", "train", "validation", "test"]
    present = [(s, min(by_split[s]), max(by_split[s])) for s in ordered_splits if by_split.get(s)]
    for idx in range(len(present) - 1):
        s_prev, _, max_prev = present[idx]
        s_next, min_next, _ = present[idx + 1]
        if max_prev >= min_next:
            violations.append(
                f"Chronological split overlap: max({s_prev})={max_prev} >= min({s_next})={min_next}"
            )

    return len(violations) == 0, violations


def _check_train_only_warmup_isolation(
    train_only_list: list[Mapping[str, Any]],
    service_minute_list: list[Mapping[str, Any]],
    boundaries: TemporalSplitBoundaries | Mapping[str, Any] | None,
) -> tuple[bool, list[str]]:
    violations: list[str] = []
    cutoff = _get_boundary_value(boundaries, "graph_warmup_end_minute")
    if cutoff is None:
        warmup_targets = [
            t
            for r in service_minute_list
            if r.get("split") == "train_warmup"
            and (t := _to_int(r.get("target_minute"))) is not None
        ]
        if warmup_targets:
            cutoff = max(warmup_targets)
        else:
            train_targets = [
                t
                for r in service_minute_list
                if r.get("split") == "train"
                and (t := _to_int(r.get("target_minute"))) is not None
            ]
            if train_targets:
                cutoff = min(train_targets)

    if cutoff is not None and train_only_list:
        at_or_after = 0
        invalid_ts = 0
        for call in train_only_list:
            raw_ts = call.get("timestamp_ms") if call.get("timestamp_ms") is not None else call.get("timestamp")
            ts_val = _to_finite_float(raw_ts)
            if ts_val is None:
                invalid_ts += 1
            elif ts_val >= float(cutoff):
                at_or_after += 1
        if at_or_after > 0:
            violations.append(
                f"train_only_calls leaked {at_or_after} calls with timestamp >= warmup_cutoff ({cutoff})"
            )
        if invalid_ts > 0:
            violations.append(f"train_only_calls contains {invalid_ts} non-finite/missing timestamps")

    return len(violations) == 0, violations


def _check_forbidden_issue119_expressions(
    feature_columns: Iterable[str],
    service_minute_list: list[Mapping[str, Any]],
    label_list: list[Mapping[str, Any]],
) -> tuple[bool, list[str]]:
    violations: list[str] = []
    candidates: list[str] = [str(c) for c in feature_columns]
    for seq in (service_minute_list, label_list):
        for row in seq[:100]:
            candidates.extend(str(k) for k in row.keys())

    seen_bad: set[str] = set()
    for expr in candidates:
        norm = " ".join(expr.strip().lower().split())
        if (
            "node_cpu_usage - sum(instance_cpu_usage)" in norm
            or "node_cpu - sum(container_cpu)" in norm
            or _FORBIDDEN_CPU_SUBTRACT_RE.search(norm)
        ):
            if expr not in seen_bad:
                seen_bad.add(expr)
                violations.append(
                    f"Forbidden Alibaba Issue #119 expression detected: {expr!r}"
                )

    return len(violations) == 0, violations


def render_stage_gate_t45a_markdown(
    audit_result: Mapping[str, Any],
    report_path: str | Path | None = None,
) -> str:
    """Render structured T45a anti-leakage audit summary as deterministic Markdown."""
    passed = bool(audit_result.get("passed", False))
    status_str = "PASS" if passed else "FAIL"
    scope_note = str(audit_result.get("scope_note", "synthetic_or_sample_validation"))
    checks: Mapping[str, Any] = audit_result.get("checks", {})

    lines = [
        "# IE212 Stage Gate T45a — P2 Anti-Leakage Audit",
        "",
        f"> **Status: {status_str}** | **Scope:** `{scope_note}`",
        "",
        "## Check Summary",
        "",
        "| Check | Status | Violation Count | Details |",
        "|---|---|---:|---|",
    ]
    for check_name, detail in checks.items():
        c_pass = bool(detail.get("passed", False))
        v_list = detail.get("violations", [])
        summary = "OK" if not v_list else "; ".join(str(v) for v in v_list[:3])
        lines.append(
            f"| `{check_name}` | `{'PASS' if c_pass else 'FAIL'}` | {len(v_list)} | {summary} |"
        )
    lines.append("")

    all_violations = [
        (cname, v)
        for cname, detail in checks.items()
        for v in detail.get("violations", [])
    ]
    if all_violations:
        lines.extend(["## Violations", ""])
        for cname, v in all_violations:
            lines.append(f"- `{cname}`: {v}")
        lines.append("")

    rendered = "\n".join(lines)
    if _WINDOWS_DRIVE_PATH_RE.search(rendered):
        raise ValueError("Windows drive-letter paths are forbidden in stage_gate_t45a.md.")

    if report_path is not None:
        out = Path(report_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(rendered, encoding="utf-8", newline="\n")
    return rendered


def run_stage_gate_t45a_audit(
    *,
    labels: Iterable[Mapping[str, Any]] = (),
    service_minute_rows: Iterable[Mapping[str, Any]] = (),
    grid_stats: Mapping[str, Any] | None = None,
    canonical_calls: Iterable[Mapping[str, Any]] = (),
    train_only_calls: Iterable[Mapping[str, Any]] = (),
    boundaries: TemporalSplitBoundaries | Mapping[str, Any] | None = None,
    feature_columns: Iterable[str] = (),
    report_path: str | Path | None = None,
    expected_window_ms: int = 60_000,
    horizon_minutes: int = 1,
    scope_note: str = "synthetic_or_sample_validation",
    require_non_empty: bool = False,
) -> dict[str, Any]:
    """Run all six P2 anti-leakage checks (T45a) and optionally write Markdown report."""
    label_list = [dict(r) for r in labels]
    sm_list = [dict(r) for r in service_minute_rows]
    call_list = [dict(r) for r in canonical_calls]
    train_call_list = [dict(r) for r in train_only_calls]
    feat_list = [str(c) for c in feature_columns]
    step_ms = int(horizon_minutes) * int(expected_window_ms)

    c1_ok, c1_v = _check_target_label_integrity(label_list, sm_list, step_ms)
    c2_ok, c2_v = _check_alignment_and_unique_grid(sm_list, grid_stats, expected_window_ms)
    c3_ok, c3_v = _check_call_dedup_and_mq_semantics(call_list)
    c4_ok, c4_v = _check_chronological_split_boundaries(sm_list, boundaries)
    c5_ok, c5_v = _check_train_only_warmup_isolation(train_call_list, sm_list, boundaries)
    c6_ok, c6_v = _check_forbidden_issue119_expressions(feat_list, sm_list, label_list)

    if require_non_empty:
        if not label_list:
            c1_ok = False
            c1_v.append("Required labels table is empty (vacuous PASS blocked)")
        if not sm_list:
            c2_ok = False
            c2_v.append("Required service_minute table is empty (vacuous PASS blocked)")
        if not call_list:
            c3_ok = False
            c3_v.append("Required canonical_calls table is empty (vacuous PASS blocked)")
        if not train_call_list:
            c5_ok = False
            c5_v.append("Required train_only_calls table is empty (vacuous PASS blocked)")

    checks = {
        "target_label_integrity": {"passed": c1_ok, "violations": c1_v},
        "alignment_and_unique_grid": {"passed": c2_ok, "violations": c2_v},
        "call_dedup_and_mq_semantics": {"passed": c3_ok, "violations": c3_v},
        "chronological_split_boundaries": {"passed": c4_ok, "violations": c4_v},
        "train_only_warmup_isolation": {"passed": c5_ok, "violations": c5_v},
        "forbidden_issue119_expressions": {"passed": c6_ok, "violations": c6_v},
    }
    all_passed = all(c["passed"] for c in checks.values())
    result: dict[str, Any] = {
        "stage": "stage_gate_t45a",
        "status": "PASS" if all_passed else "FAIL",
        "passed": all_passed,
        "all_passed": all_passed,
        "scope_note": scope_note,
        "counts": {
            "labels": len(label_list),
            "service_minute": len(sm_list),
            "canonical_calls": len(call_list),
            "train_only_calls": len(train_call_list),
        },
        "checks": checks,
    }
    if report_path is not None:
        render_stage_gate_t45a_markdown(result, report_path=report_path)
        result["report_path"] = str(report_path)
    return result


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


def _resolve_parquet_files(candidates: list[Path]) -> list[str]:
    for cand in candidates:
        if cand.is_file():
            return [cand.resolve().as_posix()]
        if cand.is_dir():
            files = sorted(cand.rglob("*.parquet"))
            if files:
                return [f.resolve().as_posix() for f in files]
    return []


def verify_gold_parquet_dir_sql(
    input_dir: str | Path,
    *,
    boundaries: TemporalSplitBoundaries | Mapping[str, Any] | None = None,
    grid_stats: Mapping[str, Any] | None = None,
    feature_columns: Iterable[str] = (),
    report_path: str | Path | None = None,
    expected_window_ms: int = 60_000,
    horizon_minutes: int = 1,
    scope_note: str = "full_12h_or_sample_sql",
    memory_limit: str = "2GB",
    require_non_empty: bool = False,
) -> dict[str, Any]:
    """Out-of-core DuckDB SQL implementation of T45a anti-leakage verification for large Gold datasets."""
    import duckdb

    root = Path(input_dir)
    step_ms = int(horizon_minutes) * int(expected_window_ms)

    lbl_files = _resolve_parquet_files([root / "labels.parquet", root / "labels"])
    sm_files = _resolve_parquet_files(
        [root / "service_minute.parquet", root / "service_minute_index.parquet", root / "service_minute"]
    )
    call_files = _resolve_parquet_files(
        [
            root / "canonical_calls.parquet",
            root / "annotated_calls.parquet",
            root / "calls_canonical",
            root.parent / "silver" / "calls_canonical",
        ]
    )
    train_files = _resolve_parquet_files([root / "train_only_calls.parquet", root / "train_only_calls"])

    def _arr_lit(paths: list[str]) -> str:
        return "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in paths) + "]"

    fallback_tmp_parent = (
        root
        if root.is_dir()
        else (Path(report_path).parent if report_path is not None else root.parent)
    )
    duck_tmp = _create_duckdb_temp_dir(fallback_tmp_parent)
    con = duckdb.connect(":memory:")
    try:
        safe_limit = str(memory_limit).replace("'", "")
        safe_tmp = duck_tmp.resolve().as_posix().replace("'", "''")
        con.execute(f"SET memory_limit = '{safe_limit}'")
        con.execute("SET threads = 2")
        con.execute(f"SET temp_directory = '{safe_tmp}'")

        counts = {"labels": 0, "service_minute": 0, "canonical_calls": 0, "train_only_calls": 0}
        c1_v: list[str] = []
        c2_v: list[str] = []
        c3_v: list[str] = []
        c4_v: list[str] = []
        c5_v: list[str] = []
        c6_v: list[str] = []

        if lbl_files:
            con.execute(f"CREATE TEMP VIEW v_labels AS SELECT * FROM read_parquet({_arr_lit(lbl_files)})")
            counts["labels"] = int(con.execute("SELECT COUNT(*) FROM v_labels").fetchone()[0])
            bad_causality = int(
                con.execute(
                    "SELECT COUNT(*) FROM v_labels WHERE forecast_origin_minute IS NOT NULL AND target_minute IS NOT NULL AND target_minute <= forecast_origin_minute"
                ).fetchone()[0]
            )
            if bad_causality:
                c1_v.append(f"labels non-causal target_minute <= origin: {bad_causality}")
            bad_gap = int(
                con.execute(
                    f"SELECT COUNT(*) FROM v_labels WHERE has_valid_target AND (target_minute - forecast_origin_minute) <> {step_ms}"
                ).fetchone()[0]
            )
            if bad_gap:
                c1_v.append(f"labels gap lead(1) violation != {step_ms}ms: {bad_gap}")
            bad_y = int(
                con.execute(
                    "SELECT COUNT(*) FROM v_labels WHERE has_valid_target AND (y_mean_rpc_rt_ms IS NULL OR y_mean_rpc_rt_ms < 0)"
                ).fetchone()[0]
            )
            if bad_y:
                c1_v.append(f"labels has_valid_target=True with invalid y_mean_rpc_rt_ms: {bad_y}")
            bad_reason = int(
                con.execute(
                    "SELECT COUNT(*) FROM v_labels WHERE has_valid_target AND target_missing_reason IS NOT NULL AND target_missing_reason <> ''"
                ).fetchone()[0]
            )
            if bad_reason:
                c1_v.append(f"labels has_valid_target=True alongside target_missing_reason: {bad_reason}")
            zero_imp = int(
                con.execute(
                    """
                    SELECT COUNT(*) FROM v_labels l
                    LEFT JOIN v_labels t
                      ON l.service_id = t.service_id AND l.target_minute = t.forecast_origin_minute
                    WHERE l.has_valid_target AND l.y_mean_rpc_rt_ms = 0.0
                      AND (
                        (t.forecast_origin_minute IS NOT NULL AND (t.total_provider_rpc_mcr <= 0 OR COALESCE(t.label_status, '') IN ('zero_denominator', 'missing_metric', 'window_incompatible')))
                        OR (t.forecast_origin_minute IS NOT NULL AND COALESCE(l.label_status, '') = 'valid' AND (l.total_provider_rpc_mcr IS NULL OR l.total_provider_rpc_mcr <= 0))
                        OR (t.forecast_origin_minute IS NULL AND (l.total_provider_rpc_mcr IS NULL OR l.total_provider_rpc_mcr <= 0 OR COALESCE(l.label_status, '') IN ('zero_denominator', 'missing_metric', 'window_incompatible')))
                      )
                    """
                ).fetchone()[0]
            )
            if zero_imp:
                c1_v.append(f"labels suspected zero-imputation on zero-MCR/missing target: {zero_imp}")
        elif require_non_empty:
            c1_v.append("Required labels table is missing/empty (vacuous PASS blocked)")

        if sm_files:
            con.execute(f"CREATE TEMP VIEW v_sm AS SELECT * FROM read_parquet({_arr_lit(sm_files)})")
            counts["service_minute"] = int(con.execute("SELECT COUNT(*) FROM v_sm").fetchone()[0])
            sm_cols = {r[0] for r in con.execute("DESCRIBE v_sm").fetchall()}
            mcol = "minute_ts" if "minute_ts" in sm_cols else "forecast_origin_minute"
            dup_cnt = int(
                con.execute(
                    f"SELECT COUNT(*) FROM (SELECT service_id, {mcol} FROM v_sm GROUP BY 1, 2 HAVING COUNT(*) > 1)"
                ).fetchone()[0]
            )
            if dup_cnt:
                c2_v.append(f"Duplicate (service_id, minute_ts) keys in service_minute: {dup_cnt}")
            off_grid = int(
                con.execute(f"SELECT COUNT(*) FROM v_sm WHERE {mcol} % {expected_window_ms} <> 0").fetchone()[0]
            )
            if off_grid:
                c2_v.append(f"Off-grid minute_ts values in service_minute: {off_grid}")
            if {"has_valid_target", "target_minute", "forecast_origin_minute"}.issubset(sm_cols):
                sm_bad_c = int(
                    con.execute(
                        "SELECT COUNT(*) FROM v_sm WHERE forecast_origin_minute >= target_minute"
                    ).fetchone()[0]
                )
                if sm_bad_c:
                    c4_v.append(f"service_minute forecast_origin_minute >= target_minute: {sm_bad_c}")
            if "split" in sm_cols and "target_minute" in sm_cols:
                split_stats = con.execute(
                    "SELECT split, MIN(target_minute), MAX(target_minute) FROM v_sm WHERE split IS NOT NULL GROUP BY split"
                ).fetchall()
                by_sp = {r[0]: (int(r[1]), int(r[2])) for r in split_stats}
                wu = _get_boundary_value(boundaries, "graph_warmup_end_minute")
                te = _get_boundary_value(boundaries, "train_end_minute")
                ve = _get_boundary_value(boundaries, "val_end_minute")
                if wu is not None and "train_warmup" in by_sp and by_sp["train_warmup"][1] > wu:
                    c4_v.append(f"train_warmup max {by_sp['train_warmup'][1]} > warmup_end {wu}")
                if wu is not None and te is not None and "train" in by_sp and (by_sp["train"][0] <= wu or by_sp["train"][1] > te):
                    c4_v.append(f"train outside ({wu}, {te}]")
                if te is not None and ve is not None and "validation" in by_sp and (by_sp["validation"][0] <= te or by_sp["validation"][1] > ve):
                    c4_v.append(f"validation outside ({te}, {ve}]")
                if ve is not None and "test" in by_sp and by_sp["test"][0] <= ve:
                    c4_v.append(f"test min {by_sp['test'][0]} <= val_end {ve}")
                ordered = [s for s in ("train_warmup", "train", "validation", "test") if s in by_sp]
                for idx in range(len(ordered) - 1):
                    s1, s2 = ordered[idx], ordered[idx + 1]
                    if by_sp[s1][1] >= by_sp[s2][0]:
                        c4_v.append(f"Chronological split overlap between {s1} and {s2}")
            for col in sm_cols:
                norm = " ".join(col.strip().lower().split())
                if "node_cpu_usage - sum(instance_cpu_usage)" in norm or _FORBIDDEN_CPU_SUBTRACT_RE.search(norm):
                    c6_v.append(f"Forbidden Alibaba Issue #119 expression detected: {col!r}")
        elif require_non_empty:
            c2_v.append("Required service_minute table is missing/empty (vacuous PASS blocked)")

        if grid_stats is not None:
            rmf = _to_finite_float(grid_stats.get("row_multiplication_factor"))
            if rmf is not None and abs(rmf - 1.0) > 1e-9:
                c2_v.append(f"grid_stats row_multiplication_factor={rmf} != 1.0")
            if grid_stats.get("is_unique_service_minute") is False:
                c2_v.append("grid_stats.is_unique_service_minute is False")

        if call_files:
            con.execute(f"CREATE TEMP VIEW v_calls AS SELECT * FROM read_parquet({_arr_lit(call_files)})")
            counts["canonical_calls"] = int(con.execute("SELECT COUNT(*) FROM v_calls").fetchone()[0])
            c_cols = {r[0] for r in con.execute("DESCRIBE v_calls").fetchall()}
            dup_calls = int(
                con.execute(
                    "SELECT COUNT(*) FROM (SELECT TRIM(traceid), TRIM(rpcid) FROM v_calls WHERE traceid IS NOT NULL AND rpcid IS NOT NULL GROUP BY 1, 2 HAVING COUNT(*) > 1)"
                ).fetchone()[0]
            )
            if dup_calls:
                c3_v.append(f"Un-deduplicated canonical_calls: {dup_calls} duplicate (traceid, rpcid) keys")
            rt_col = "raw_rt_ms" if "raw_rt_ms" in c_cols else "rt"
            if {"rpctype", rt_col, "callee_rt_ms", "is_invalid_duration"}.issubset(c_cols):
                bad_mq = int(
                    con.execute(
                        f"SELECT COUNT(*) FROM v_calls WHERE rpctype = 'mq' AND {rt_col} < 0 AND (callee_rt_ms IS NOT NULL OR NOT is_invalid_duration)"
                    ).fetchone()[0]
                )
                if bad_mq:
                    c3_v.append(f"Negative mq RT misclassified as callee or missing flag: {bad_mq}")
                bad_ss = int(
                    con.execute(
                        "SELECT COUNT(*) FROM v_calls WHERE rpctype NOT IN ('rpc', 'http') AND callee_rt_ms IS NOT NULL"
                    ).fetchone()[0]
                )
                if bad_ss:
                    c3_v.append(f"Non-two-sided rpctype carrying callee_rt_ms: {bad_ss}")
        elif require_non_empty:
            c3_v.append("Required canonical_calls table is missing/empty (vacuous PASS blocked)")

        if train_files:
            con.execute(f"CREATE TEMP VIEW v_tcalls AS SELECT * FROM read_parquet({_arr_lit(train_files)})")
            counts["train_only_calls"] = int(con.execute("SELECT COUNT(*) FROM v_tcalls").fetchone()[0])
            tc_cols = {r[0] for r in con.execute("DESCRIBE v_tcalls").fetchall()}
            ts_col = "timestamp_ms" if "timestamp_ms" in tc_cols else "timestamp"
            cutoff = _get_boundary_value(boundaries, "graph_warmup_end_minute")
            if cutoff is None and sm_files:
                row = con.execute("SELECT MAX(target_minute) FROM v_sm WHERE split = 'train_warmup'").fetchone()
                if row and row[0] is not None:
                    cutoff = int(row[0])
            if cutoff is not None:
                leaked = int(
                    con.execute(f"SELECT COUNT(*) FROM v_tcalls WHERE {ts_col} IS NULL OR {ts_col} >= {cutoff}").fetchone()[0]
                )
                if leaked:
                    c5_v.append(f"train_only_calls leaked or invalid timestamps >= {cutoff}: {leaked}")
        elif require_non_empty:
            c5_v.append("Required train_only_calls table is missing/empty (vacuous PASS blocked)")

        for expr in feature_columns:
            norm = " ".join(str(expr).strip().lower().split())
            if "node_cpu_usage - sum(instance_cpu_usage)" in norm or _FORBIDDEN_CPU_SUBTRACT_RE.search(norm):
                c6_v.append(f"Forbidden Alibaba Issue #119 expression detected: {expr!r}")

        checks = {
            "target_label_integrity": {"passed": len(c1_v) == 0, "violations": c1_v},
            "alignment_and_unique_grid": {"passed": len(c2_v) == 0, "violations": c2_v},
            "call_dedup_and_mq_semantics": {"passed": len(c3_v) == 0, "violations": c3_v},
            "chronological_split_boundaries": {"passed": len(c4_v) == 0, "violations": c4_v},
            "train_only_warmup_isolation": {"passed": len(c5_v) == 0, "violations": c5_v},
            "forbidden_issue119_expressions": {"passed": len(c6_v) == 0, "violations": c6_v},
        }
        all_passed = all(c["passed"] for c in checks.values())
        result = {
            "stage": "stage_gate_t45a",
            "status": "PASS" if all_passed else "FAIL",
            "passed": all_passed,
            "all_passed": all_passed,
            "scope_note": scope_note,
            "counts": counts,
            "checks": checks,
        }
        if report_path is not None:
            render_stage_gate_t45a_markdown(result, report_path=report_path)
            result["report_path"] = str(report_path)
        return result
    finally:
        try:
            con.close()
        finally:
            shutil.rmtree(duck_tmp, ignore_errors=True)
