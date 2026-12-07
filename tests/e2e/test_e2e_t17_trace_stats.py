"""Opaque-box E2E tests for Feature T17: Gold trace stats, Luo Fig. 8b, and Parquet/CLI."""

from __future__ import annotations

import inspect
from pathlib import Path
from typing import Any

import pytest

from ie212.gold.trace_stats import build_comm_type_by_depth, build_trace_stats
from ie212.silver.traces import validate_traces

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIGS_DIR = REPO_ROOT / "configs"
NONEXISTENT_DOTENV = REPO_ROOT / ".env.e2e.nonexistent"


# ---------------------------------------------------------------------------
# Tier 1: Happy-Path Tests (5 test functions)
# ---------------------------------------------------------------------------


def test_t17_t1_build_trace_stats_separates_call_count_unique_services_and_metadata() -> None:
    calls = [
        {"traceid": "t1", "rpcid": "0", "timestamp_ms": 1000, "um": "gw", "dm": "api", "rpctype": "http", "call_depth": 1, "is_self_loop": False, "has_sentinel_endpoint": False},
        {"traceid": "t1", "rpcid": "0.1", "timestamp_ms": 1005, "um": "api", "dm": "orders", "rpctype": "rpc", "call_depth": 2, "is_self_loop": False, "has_sentinel_endpoint": False},
        {"traceid": "t1", "rpcid": "0.2", "timestamp_ms": 1010, "um": "api", "dm": "orders", "rpctype": "rpc", "call_depth": 2, "is_self_loop": False, "has_sentinel_endpoint": False},
        {"traceid": "t1", "rpcid": "0.2.1", "timestamp_ms": 1020, "um": "orders", "dm": "orders", "rpctype": "userDefined", "call_depth": 3, "is_self_loop": True, "has_sentinel_endpoint": False},
    ]
    val_res = validate_traces(calls)
    stats_rows = build_trace_stats(val_res.annotated_calls, val_res.trace_summaries)
    assert len(stats_rows) == 1
    row = stats_rows[0]
    assert row["call_count"] == 4
    assert row["unique_service_count"] == 3  # gw, api, orders
    assert row["max_depth"] == 3
    assert row["self_loop_count"] == 1
    assert row["has_self_loop"] is True
    assert row["sentinel_call_count"] == 0
    assert row["min_timestamp_ms"] == 1000
    assert row["max_timestamp_ms"] == 1020
    assert row["quality_reasons"] == []


def test_t17_t1_build_comm_type_by_depth_shares_sum_to_one() -> None:
    calls = [
        {"traceid": "t1", "call_depth": 1, "rpctype": "http"},
        {"traceid": "t1", "call_depth": 2, "rpctype": "rpc"},
        {"traceid": "t1", "call_depth": 2, "rpctype": "db"},
        {"traceid": "t1", "call_depth": 3, "rpctype": "mc"},
    ]
    rows = build_comm_type_by_depth(calls, only_complete_traces=False)
    by_depth: dict[int, list[dict[str, Any]]] = {}
    for r in rows:
        by_depth.setdefault(r["call_depth"], []).append(r)

    assert len(by_depth[1]) == 1
    assert by_depth[1][0]["share"] == pytest.approx(1.0)
    assert sum(r["share"] for r in by_depth[2]) == pytest.approx(1.0)
    assert len(by_depth[2]) == 2
    assert by_depth[3][0]["share"] == pytest.approx(1.0)


def test_t17_t1_luo_fig8b_depth_ge_2_and_self_loop_tagged_breakdown() -> None:
    import ie212.gold.trace_stats as ts_mod

    annotated = [
        # Depth 1 http (must be reported separately, excluded from depth >= 2)
        {"traceid": "t1", "call_depth": 1, "rpctype": "http", "is_self_loop": False},
        # Depth >= 2: db self-loop IP(S2D), db non-self-loop, mc self-loop IP(S2M), userDefined self-loop IP(S^2), rpc, mq
        {"traceid": "t1", "call_depth": 2, "rpctype": "db", "is_self_loop": True},
        {"traceid": "t1", "call_depth": 2, "rpctype": "db", "is_self_loop": False},
        {"traceid": "t1", "call_depth": 2, "rpctype": "mc", "is_self_loop": True},
        {"traceid": "t1", "call_depth": 3, "rpctype": "userDefined", "is_self_loop": True},
        {"traceid": "t1", "call_depth": 2, "rpctype": "rpc", "is_self_loop": False},
        {"traceid": "t1", "call_depth": 2, "rpctype": "mq", "is_self_loop": False},
    ]

    candidates = [
        name
        for name in dir(ts_mod)
        if not name.startswith("_")
        and callable(getattr(ts_mod, name))
        and any(tok in name.lower() for tok in ("luo", "8b", "breakdown", "depth_ge_2"))
    ]
    assert candidates, (
        "T17 requires a public Luo Fig. 8b depth >= 2 + self-loop-tagged breakdown function in ie212.gold.trace_stats"
    )
    fn = getattr(ts_mod, candidates[0])
    sig = inspect.signature(fn)
    kwargs: dict[str, Any] = {}
    params = list(sig.parameters.keys())
    kwargs[params[0]] = annotated
    if "only_complete_traces" in sig.parameters:
        kwargs["only_complete_traces"] = True
    if "complete_traceids" in sig.parameters:
        kwargs["complete_traceids"] = {"t1"}

    out = fn(**kwargs)
    serialized = str(out)
    # Must contain self-loop tags IP(S2D), IP(S2M), IP(S^2)/IP(S²) and separate depth-1 http
    assert "IP(S2D)" in serialized
    assert "IP(S2M)" in serialized
    assert ("IP(S²)" in serialized) or ("IP(S^2)" in serialized) or ("IP(S2)" in serialized)
    assert "http" in serialized.lower()


def test_t17_t1_only_complete_traces_true_with_complete_traceids_filters_properly() -> None:
    calls = [
        {"traceid": "t_ok", "call_depth": 1, "rpctype": "http"},
        {"traceid": "t_ok", "call_depth": 2, "rpctype": "rpc"},
        {"traceid": "t_bad", "call_depth": 2, "rpctype": "db"},
    ]
    rows = build_comm_type_by_depth(
        calls, only_complete_traces=True, complete_traceids={"t_ok"}
    )
    depth2 = [r for r in rows if r["call_depth"] == 2]
    assert len(depth2) == 1
    assert depth2[0]["rpctype"] == "rpc"
    assert depth2[0]["call_count"] == 1


def test_t17_t1_parquet_adapter_and_run_gold_cli_in_tmp_path(
    cli_runner: Any,
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    import ie212.gold.trace_stats as ts_mod

    parquet_fns = [
        name
        for name in dir(ts_mod)
        if not name.startswith("_")
        and callable(getattr(ts_mod, name))
        and ("parquet" in name.lower() or "duckdb" in name.lower())
    ]
    assert parquet_fns, (
        "T17 requires a partition-wise Parquet adapter in ie212.gold.trace_stats"
    )

    help_out = cli_runner.help_text("run_gold.py")
    assert "planned stub" not in help_out.lower(), (
        "scripts/run_gold.py is still a planned_stub; T17 requires promoted CLI execution"
    )

    raw = lakehouse_builder.make_ms_call_graph(n_traces=8, n_minutes=3, include_noise=False)
    from ie212.silver.calls import process_silver_calls

    call_res = process_silver_calls(raw)
    trace_res = validate_traces(call_res.canonical_calls, call_res.ambiguous_calls)
    annot_rows = [{k: v for k, v in r.items() if k != "source_refs"} for r in trace_res.annotated_calls]
    silver_dir = tmp_path / "silver"
    lakehouse_builder.write_parquet(annot_rows, "silver/calls_canonical/part-00000.parquet")
    lakehouse_builder.write_parquet(trace_res.trace_summaries, "silver/trace_validation/part-00000.parquet")
    gold_dir = tmp_path / "gold_out"

    cli_args = [
        "--config",
        str(CONFIGS_DIR / "lakehouse.yaml"),
        "--config-dir",
        str(CONFIGS_DIR),
        "--dotenv",
        str(NONEXISTENT_DOTENV),
    ]
    if "--input-dir" in help_out:
        cli_args.extend(["--input-dir", str(silver_dir)])
    elif "--silver-dir" in help_out:
        cli_args.extend(["--silver-dir", str(silver_dir)])

    if "--output-dir" in help_out:
        cli_args.extend(["--output-dir", str(gold_dir)])
    elif "--gold-dir" in help_out:
        cli_args.extend(["--gold-dir", str(gold_dir)])

    res = cli_runner.run("run_gold.py", cli_args)
    assert res.returncode == 0, f"run_gold.py failed: stderr={res.stderr}\nstdout={res.stdout}"
    assert any(gold_dir.rglob("*.parquet")) or any(gold_dir.rglob("*.json"))


# ---------------------------------------------------------------------------
# Tier 2: Boundary, Corner & Negative Tests (7 test functions)
# ---------------------------------------------------------------------------


def test_t17_t2_only_complete_traces_true_with_complete_traceids_none_raises_value_error() -> None:
    calls = [{"traceid": "t1", "call_depth": 1, "rpctype": "http"}]
    with pytest.raises(ValueError):
        build_comm_type_by_depth(calls, only_complete_traces=True, complete_traceids=None)


def test_t17_t2_trace_summaries_none_never_silently_defaults_is_clean_trace_true() -> None:
    dirty_calls = [
        {
            "traceid": "t_dirty",
            "rpcid": "0.1",
            "um": "a",
            "dm": None,
            "rpctype": "rpc",
            "call_depth": 2,
            "has_sentinel_endpoint": True,
            "is_missing_parent": True,
        }
    ]
    rows = build_trace_stats(dirty_calls, trace_summaries=None)
    assert len(rows) == 1
    assert rows[0]["is_clean_trace"] is not True


def test_t17_t2_call_depth_le_0_excluded_and_counted() -> None:
    import ie212.gold.trace_stats as ts_mod

    calls = [
        {"traceid": "t1", "call_depth": 0, "rpctype": "http"},
        {"traceid": "t1", "call_depth": -1, "rpctype": "rpc"},
        {"traceid": "t1", "call_depth": 1, "rpctype": "http"},
        {"traceid": "t1", "call_depth": 2, "rpctype": "rpc"},
    ]
    rows = build_comm_type_by_depth(calls, only_complete_traces=False)
    assert all(r["call_depth"] > 0 for r in rows)
    assert sum(r["call_count"] for r in rows) == 2

    # Verify excluded call_depth <= 0 count is tracked by a public T17 breakdown/stats API
    tracker_fns = [
        getattr(ts_mod, name)
        for name in dir(ts_mod)
        if not name.startswith("_")
        and callable(getattr(ts_mod, name))
        and any(tok in name.lower() for tok in ("luo", "8b", "breakdown", "summary", "stats"))
        and name != "build_trace_stats"
    ]
    assert tracker_fns, "T17 must expose excluded call_depth <= 0 count in its breakdown/summary API"
    found_excluded = False
    for fn in tracker_fns:
        sig = inspect.signature(fn)
        params = list(sig.parameters.keys())
        kwargs: dict[str, Any] = {params[0]: calls}
        if "only_complete_traces" in sig.parameters:
            kwargs["only_complete_traces"] = False
        res = fn(**kwargs)
        text = str(res).lower()
        if ("excluded" in text or "invalid_depth" in text or "depth_le_0" in text) and "2" in text:
            found_excluded = True
            break
    assert found_excluded, "Expected excluded call_depth <= 0 count == 2 to be reported"


def test_t17_t2_summary_only_trace_with_zero_calls() -> None:
    summary_only = [
        {
            "traceid": "t_empty_canon",
            "canonical_call_count": 0,
            "ambiguous_rpcid_count": 1,
            "sentinel_call_count": 0,
            "min_timestamp_ms": None,
            "max_timestamp_ms": None,
            "is_structurally_complete": False,
            "is_clean_trace": False,
            "quality_reasons": ["no_canonical_calls", "unresolved_rpcid_ambiguity"],
        }
    ]
    rows = build_trace_stats([], trace_summaries=summary_only)
    assert len(rows) == 1
    row = rows[0]
    assert row["call_count"] == 0
    assert row["unique_service_count"] == 0
    assert row["max_depth"] == 0
    assert row["min_timestamp_ms"] is None
    assert row["max_timestamp_ms"] is None
    assert row["is_structurally_complete"] is False
    assert row["is_clean_trace"] is False


def test_t17_t2_depth_1_self_loop_not_counted_in_luo_fig8b_depth_ge_2() -> None:
    import ie212.gold.trace_stats as ts_mod

    annotated = [
        {"traceid": "t1", "call_depth": 1, "rpctype": "db", "is_self_loop": True},
        {"traceid": "t1", "call_depth": 1, "rpctype": "http", "is_self_loop": False},
        {"traceid": "t1", "call_depth": 2, "rpctype": "rpc", "is_self_loop": False},
    ]
    candidates = [
        name
        for name in dir(ts_mod)
        if not name.startswith("_")
        and callable(getattr(ts_mod, name))
        and any(tok in name.lower() for tok in ("luo", "8b", "breakdown", "depth_ge_2"))
    ]
    assert candidates, "T17 Luo Fig. 8b breakdown function required"
    fn = getattr(ts_mod, candidates[0])
    sig = inspect.signature(fn)
    kwargs: dict[str, Any] = {list(sig.parameters.keys())[0]: annotated}
    if "only_complete_traces" in sig.parameters:
        kwargs["only_complete_traces"] = False
    out = fn(**kwargs)
    # Depth-1 db self-loop must NOT appear as IP(S2D) in depth >= 2 breakdown
    out_str = str(out)
    assert "IP(S2D)" not in out_str or "'call_count': 0" in out_str or '"call_count": 0' in out_str or "count': 0" in out_str


def test_t17_t2_empty_calls_returns_empty_without_error() -> None:
    assert build_trace_stats([]) == []
    assert build_comm_type_by_depth([]) == []


def test_t17_t2_run_gold_cli_rejects_missing_input_in_tmp_path(
    cli_runner: Any,
    tmp_path: Path,
) -> None:
    help_out = cli_runner.help_text("run_gold.py")
    assert "planned stub" not in help_out.lower(), (
        "scripts/run_gold.py is still a planned_stub; T17 requires promoted CLI execution"
    )
    in_flag = "--input-dir" if "--input-dir" in help_out else "--silver-dir"
    out_flag = "--output-dir" if "--output-dir" in help_out else "--gold-dir"
    res = cli_runner.run(
        "run_gold.py",
        [
            "--config",
            str(CONFIGS_DIR / "lakehouse.yaml"),
            "--config-dir",
            str(CONFIGS_DIR),
            "--dotenv",
            str(NONEXISTENT_DOTENV),
            in_flag,
            str(tmp_path / "does_not_exist"),
            out_flag,
            str(tmp_path / "gold_out"),
        ],
    )
    assert res.returncode != 0
