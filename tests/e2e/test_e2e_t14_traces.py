"""Opaque-box E2E tests for Feature T14: Silver trace validation & Parquet/CLI adapter."""

from __future__ import annotations

import inspect
from pathlib import Path
from typing import Any

import pytest

from ie212.silver.calls import process_silver_calls
from ie212.silver.traces import parse_rpcid_parent_and_depth, validate_traces

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIGS_DIR = REPO_ROOT / "configs"
NONEXISTENT_DOTENV = REPO_ROOT / ".env.e2e.nonexistent"


# ---------------------------------------------------------------------------
# Tier 1: Happy-Path Tests (5 test functions)
# ---------------------------------------------------------------------------


def test_t14_t1_clean_multi_depth_tree_and_summary_fields() -> None:
    calls = [
        {
            "traceid": "t_clean",
            "rpcid": "0",
            "timestamp_ms": 1000,
            "um": "client",
            "dm": "gateway",
            "rpctype": "http",
            "has_sentinel_endpoint": False,
        },
        {
            "traceid": "t_clean",
            "rpcid": "0.1",
            "timestamp_ms": 1005,
            "um": "gateway",
            "dm": "orders",
            "rpctype": "rpc",
            "has_sentinel_endpoint": False,
        },
        {
            "traceid": "t_clean",
            "rpcid": "0.1.1",
            "timestamp_ms": 1012,
            "um": "orders",
            "dm": "mysql",
            "rpctype": "db",
            "has_sentinel_endpoint": False,
        },
    ]

    result = validate_traces(calls)
    assert len(result.trace_summaries) == 1
    summary = result.trace_summaries[0]
    assert summary["traceid"] == "t_clean"
    assert summary["is_structurally_complete"] is True
    assert summary["is_clean_trace"] is True
    assert summary["root_count"] == 1
    assert summary["has_multiple_roots"] is False
    assert summary["has_proxy_root"] is False
    assert summary["sentinel_call_count"] == 0
    assert summary["min_timestamp_ms"] == 1000
    assert summary["max_timestamp_ms"] == 1012
    assert summary["quality_reasons"] == []

    by_rid = {c["rpcid"]: c for c in result.annotated_calls}
    assert by_rid["0"]["call_depth"] == 1
    assert by_rid["0"]["parent_rpcid"] is None
    assert by_rid["0.1"]["call_depth"] == 2
    assert by_rid["0.1"]["parent_rpcid"] == "0"
    assert by_rid["0.1.1"]["call_depth"] == 3
    assert by_rid["0.1.1"]["parent_rpcid"] == "0.1"


def test_t14_t1_batch_of_clean_traces_stats_totals() -> None:
    calls = [
        {"traceid": "t1", "rpcid": "0", "timestamp_ms": 100, "um": "gw", "dm": "auth", "rpctype": "http"},
        {"traceid": "t1", "rpcid": "0.1", "timestamp_ms": 104, "um": "auth", "dm": "redis", "rpctype": "mc"},
        {"traceid": "t2", "rpcid": "0", "timestamp_ms": 200, "um": "gw", "dm": "pay", "rpctype": "rpc"},
    ]
    res = validate_traces(calls)
    assert res.stats["total_trace_count"] == 2
    assert res.stats["structurally_complete_trace_count"] == 2
    assert res.stats["clean_trace_count"] == 2
    assert res.stats["incomplete_or_ambiguous_trace_count"] == 0
    assert res.stats["exclusion_reason_counts"] == {}


def test_t14_t1_pipeline_from_process_silver_calls_with_two_sided_pairing() -> None:
    raw = [
        {"traceid": "t_pair", "timestamp": 5000, "rpcid": "0", "um": "gw", "rpctype": "http", "dm": "api", "interface": "/v1", "rt": 25.0},
        {"traceid": "t_pair", "timestamp": 5004, "rpcid": "0", "um": "gw", "rpctype": "http", "dm": "api", "interface": "/v1", "rt": -24.0},
        {"traceid": "t_pair", "timestamp": 5006, "rpcid": "0.1", "um": "api", "rpctype": "rpc", "dm": "db", "interface": "query", "rt": 10.0},
        {"traceid": "t_pair", "timestamp": 5007, "rpcid": "0.1", "um": "api", "rpctype": "rpc", "dm": "db", "interface": "query", "rt": -9.0},
    ]
    silver_calls = process_silver_calls(raw)
    assert len(silver_calls.canonical_calls) == 2
    assert silver_calls.ambiguous_calls == []

    trace_res = validate_traces(silver_calls.canonical_calls, silver_calls.ambiguous_calls)
    assert trace_res.stats["clean_trace_count"] == 1
    assert max(c["call_depth"] for c in trace_res.annotated_calls) == 2


def test_t14_t1_streaming_parquet_duckdb_adapter_roundtrip_tmp_path(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    import ie212.silver.traces as traces_mod

    raw = lakehouse_builder.make_ms_call_graph(n_traces=12, n_minutes=4, include_noise=True)
    call_res = process_silver_calls(raw)
    canonical_rows = [
        {k: v for k, v in row.items() if k != "source_refs"}
        for row in call_res.canonical_calls
    ]
    ambiguous_rows = [
        {k: v for k, v in row.items() if k != "source_refs"}
        for row in call_res.ambiguous_calls
    ]
    canon_dir = lakehouse_builder.write_partitioned_parquet(
        canonical_rows, "silver/calls_canonical", ["rpctype"]
    )
    ambig_path = lakehouse_builder.write_parquet(
        ambiguous_rows, "silver/calls_ambiguous.parquet"
    )
    out_dir = tmp_path / "silver" / "trace_validation_out"

    # Discover public Parquet/DuckDB streaming adapter in ie212.silver.traces
    candidates = [
        name
        for name in dir(traces_mod)
        if not name.startswith("_")
        and callable(getattr(traces_mod, name))
        and ("parquet" in name.lower() or "duckdb" in name.lower())
    ]
    assert candidates, (
        "T14 requires a public streaming Parquet/DuckDB adapter function in ie212.silver.traces"
    )
    adapter = getattr(traces_mod, candidates[0])
    sig = inspect.signature(adapter)
    kwargs: dict[str, Any] = {}
    for pname in sig.parameters:
        low = pname.lower()
        if "ambiguous" in low:
            kwargs[pname] = ambig_path
        elif "canonical" in low or "input" in low or "calls" in low:
            kwargs[pname] = canon_dir
        elif "output" in low or "summary" in low or "out" in low:
            kwargs[pname] = out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    result = adapter(**kwargs)
    assert result is not None

    trace_val_files = list((out_dir / "trace_validation").rglob("*.parquet"))
    assert trace_val_files, (
        "Streaming trace validation adapter must write trace_validation Parquet output under tmp_path"
    )
    rows = [
        r
        for pf in trace_val_files
        for r in lakehouse_builder.read_parquet_duckdb(pf)
    ]
    assert len(rows) > 0


def test_t14_t1_run_silver_cli_executes_end_to_end_in_tmp_path(
    cli_runner: Any,
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    help_out = cli_runner.help_text("run_silver.py")
    assert "planned stub" not in help_out.lower(), (
        "scripts/run_silver.py is still a planned_stub; T14 requires promoted CLI execution"
    )

    raw = lakehouse_builder.make_ms_call_graph(n_traces=10, n_minutes=3, include_noise=True)
    bronze_dir = tmp_path / "bronze"
    lakehouse_builder.write_parquet(raw, "bronze/ms_call_graph.parquet")
    silver_dir = tmp_path / "silver_out"

    cli_args = [
        "--config",
        str(CONFIGS_DIR / "lakehouse.yaml"),
        "--config-dir",
        str(CONFIGS_DIR),
        "--dotenv",
        str(NONEXISTENT_DOTENV),
    ]
    if "--input-dir" in help_out:
        cli_args.extend(["--input-dir", str(bronze_dir)])
    elif "--bronze-dir" in help_out:
        cli_args.extend(["--bronze-dir", str(bronze_dir)])
    elif "--input" in help_out:
        cli_args.extend(["--input", str(bronze_dir / "ms_call_graph.parquet")])

    if "--output-dir" in help_out:
        cli_args.extend(["--output-dir", str(silver_dir)])
    elif "--silver-dir" in help_out:
        cli_args.extend(["--silver-dir", str(silver_dir)])

    res = cli_runner.run("run_silver.py", cli_args)
    assert res.returncode == 0, f"run_silver.py failed: stderr={res.stderr}\nstdout={res.stdout}"
    assert any(silver_dir.rglob("*.parquet")) or any(silver_dir.rglob("*.json")), (
        "run_silver.py must produce Silver outputs inside tmp_path"
    )


# ---------------------------------------------------------------------------
# Tier 2: Boundary, Corner & Negative Tests (7 test functions)
# ---------------------------------------------------------------------------


def test_t14_t2_whitespace_rpcid_stripped_before_lookup_and_malformed_non_numeric_rejected() -> None:
    # Valid numeric dotted rpcids with surrounding whitespace must strip before parent lookup
    clean_ws = [
        {"traceid": "t_ws", "rpcid": " 0 ", "timestamp_ms": 100, "um": "gw", "dm": "api", "rpctype": "http"},
        {"traceid": "t_ws", "rpcid": " 0.1 ", "timestamp_ms": 102, "um": "api", "dm": "db", "rpctype": "db"},
    ]
    res_ws = validate_traces(clean_ws)
    s_ws = res_ws.trace_summaries[0]
    assert s_ws["is_structurally_complete"] is True
    assert s_ws["missing_parent_count"] == 0
    assert s_ws["malformed_rpcid_count"] == 0

    # Malformed & non-numeric dotted segments must be rejected
    for bad_rid in ("", "   ", "0..1", ".1", "0.", "0.abc", "root", "0.-1"):
        parent, depth, is_valid = parse_rpcid_parent_and_depth(bad_rid)
        assert is_valid is False, f"Expected rpcid={bad_rid!r} to be invalid"
        assert depth == 0
        assert parent is None

    bad_calls = [
        {"traceid": "t_bad_rid", "rpcid": "0", "timestamp_ms": 100, "um": "gw", "dm": "api", "rpctype": "http"},
        {"traceid": "t_bad_rid", "rpcid": "0.abc", "timestamp_ms": 101, "um": "api", "dm": "db", "rpctype": "db"},
    ]
    res_bad = validate_traces(bad_calls)
    s_bad = res_bad.trace_summaries[0]
    assert s_bad["malformed_rpcid_count"] == 1
    assert s_bad["is_structurally_complete"] is False
    assert "malformed_rpcid" in res_bad.stats["exclusion_reason_counts"]


def test_t14_t2_multiple_roots_tracked() -> None:
    calls = [
        {"traceid": "t_multi_root", "rpcid": "0", "timestamp_ms": 100, "um": "u1", "dm": "a", "rpctype": "http"},
        {"traceid": "t_multi_root", "rpcid": "1", "timestamp_ms": 105, "um": "u2", "dm": "b", "rpctype": "http"},
    ]
    res = validate_traces(calls)
    summary = res.trace_summaries[0]
    assert summary["root_count"] == 2
    assert summary["has_multiple_roots"] is True


def test_t14_t2_non_zero_proxy_root_tracked() -> None:
    calls = [
        {"traceid": "t_proxy", "rpcid": "9", "timestamp_ms": 200, "um": "proxy", "dm": "svc_a", "rpctype": "http"},
        {"traceid": "t_proxy", "rpcid": "9.1", "timestamp_ms": 203, "um": "svc_a", "dm": "svc_b", "rpctype": "rpc"},
    ]
    res = validate_traces(calls)
    summary = res.trace_summaries[0]
    assert summary["has_root"] is True
    assert summary["root_count"] == 1
    assert summary["has_proxy_root"] is True
    assert summary["has_multiple_roots"] is False


def test_t14_t2_parent_child_endpoint_mismatch_counted_consistently_in_exclusion_reason_counts() -> None:
    calls = [
        {"traceid": "t_mismatch", "rpcid": "0", "timestamp_ms": 300, "um": "client", "dm": "api", "rpctype": "http"},
        {"traceid": "t_mismatch", "rpcid": "0.1", "timestamp_ms": 302, "um": "other_svc", "dm": "db", "rpctype": "db"},
    ]
    res = validate_traces(calls)
    summary = res.trace_summaries[0]
    assert summary["endpoint_mismatch_count"] == 1
    assert summary["is_clean_trace"] is False
    assert "parent_child_endpoint_mismatch" in summary["quality_reasons"]
    assert res.stats["traces_with_endpoint_mismatch"] == 1
    assert res.stats["exclusion_reason_counts"].get("parent_child_endpoint_mismatch") == 1


def test_t14_t2_sentinel_calls_clarify_is_clean_trace_false() -> None:
    calls = [
        {
            "traceid": "t_sentinel",
            "rpcid": "0",
            "timestamp_ms": 400,
            "um": None,
            "dm": "api",
            "rpctype": "http",
            "has_sentinel_endpoint": True,
        },
        {
            "traceid": "t_sentinel",
            "rpcid": "0.1",
            "timestamp_ms": 405,
            "um": "api",
            "dm": "db",
            "rpctype": "db",
            "has_sentinel_endpoint": False,
        },
    ]
    res = validate_traces(calls)
    summary = res.trace_summaries[0]
    assert summary["sentinel_call_count"] == 1
    assert res.stats["traces_with_sentinels"] == 1
    assert summary["is_clean_trace"] is False


def test_t14_t2_missing_root_missing_parent_duplicate_rpcid_and_unresolved_ambiguity() -> None:
    canonical = [
        # Missing root + missing parent
        {"traceid": "t_orphan", "rpcid": "0.1", "timestamp_ms": 100, "um": "a", "dm": "b", "rpctype": "rpc"},
        # Present root, missing intermediate parent 0.1
        {"traceid": "t_gap", "rpcid": "0", "timestamp_ms": 200, "um": "a", "dm": "b", "rpctype": "http"},
        {"traceid": "t_gap", "rpcid": "0.1.1", "timestamp_ms": 202, "um": "c", "dm": "d", "rpctype": "db"},
        # Duplicate rpcid
        {"traceid": "t_dup", "rpcid": "0", "timestamp_ms": 300, "um": "a", "dm": "b", "rpctype": "http"},
        {"traceid": "t_dup", "rpcid": "0.1", "timestamp_ms": 301, "um": "b", "dm": "c", "rpctype": "rpc"},
        {"traceid": "t_dup", "rpcid": "0.1", "timestamp_ms": 302, "um": "b", "dm": "c", "rpctype": "rpc"},
    ]
    ambiguous = [
        {"traceid": "t_ambig_only", "rpcid": "0"},
    ]
    res = validate_traces(canonical, ambiguous)
    by_id = {s["traceid"]: s for s in res.trace_summaries}

    assert by_id["t_orphan"]["is_structurally_complete"] is False
    assert "missing_root" in by_id["t_orphan"]["quality_reasons"]
    assert "missing_parent" in by_id["t_orphan"]["quality_reasons"]

    assert by_id["t_gap"]["is_structurally_complete"] is False
    assert by_id["t_gap"]["missing_parent_count"] == 1

    assert by_id["t_dup"]["is_structurally_complete"] is False
    assert by_id["t_dup"]["duplicate_rpcid_count"] == 1

    assert by_id["t_ambig_only"]["is_structurally_complete"] is False
    assert "no_canonical_calls" in by_id["t_ambig_only"]["quality_reasons"]
    assert "unresolved_rpcid_ambiguity" in by_id["t_ambig_only"]["quality_reasons"]


def test_t14_t2_empty_inputs_and_cli_missing_input_error(
    cli_runner: Any,
    tmp_path: Path,
) -> None:
    empty_res = validate_traces((), ())
    assert empty_res.annotated_calls == []
    assert empty_res.trace_summaries == []
    assert empty_res.stats["total_trace_count"] == 0

    help_out = cli_runner.help_text("run_silver.py")
    assert "planned stub" not in help_out.lower(), (
        "scripts/run_silver.py is still a planned_stub; T14 requires promoted CLI execution"
    )
    missing_dir = tmp_path / "nonexistent_bronze_input"
    flag = "--input-dir" if "--input-dir" in help_out else ("--bronze-dir" if "--bronze-dir" in help_out else "--input")
    out_flag = "--output-dir" if "--output-dir" in help_out else "--silver-dir"
    res = cli_runner.run(
        "run_silver.py",
        [
            "--config",
            str(CONFIGS_DIR / "lakehouse.yaml"),
            "--config-dir",
            str(CONFIGS_DIR),
            "--dotenv",
            str(NONEXISTENT_DOTENV),
            flag,
            str(missing_dir),
            out_flag,
            str(tmp_path / "silver_out"),
        ],
    )
    assert res.returncode != 0
