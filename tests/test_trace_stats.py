"""Unit tests for Gold trace statistics and Luo Fig. 8b breakdown (T17)."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ie212.gold.trace_stats import (
    build_comm_type_by_depth,
    build_luo_fig8b_comm_breakdown,
    build_trace_stats,
    build_trace_stats_from_parquet,
    map_rpctype_to_luo_category,
)
from ie212.silver.traces import validate_traces, validate_traces_parquet_partitions


def _sample_calls() -> list[dict]:
    return [
        # Complete + clean trace t1 (depth 1 http, depth 2 rpc self-loop, depth 2 db, depth 3 mc)
        {
            "traceid": "t1",
            "timestamp_ms": 1000,
            "rpcid": "0",
            "um": "gw",
            "dm": "api",
            "rpctype": "http",
            "is_self_loop": False,
        },
        {
            "traceid": "t1",
            "timestamp_ms": 1002,
            "rpcid": "0.1",
            "um": "api",
            "dm": "api",
            "rpctype": "rpc",
            "is_self_loop": True,
        },
        {
            "traceid": "t1",
            "timestamp_ms": 1004,
            "rpcid": "0.2",
            "um": "api",
            "dm": "mysql",
            "rpctype": "db",
            "is_self_loop": False,
        },
        {
            "traceid": "t1",
            "timestamp_ms": 1006,
            "rpcid": "0.2.1",
            "um": "mysql",
            "dm": "redis",
            "rpctype": "mc",
            "is_self_loop": False,
        },
        # Complete but NOT clean trace t2 (sentinel endpoint on userDefined self-loop + mq)
        {
            "traceid": "t2",
            "timestamp_ms": 2000,
            "rpcid": "0",
            "um": "gw",
            "dm": "svc_a",
            "rpctype": "http",
            "is_self_loop": False,
        },
        {
            "traceid": "t2",
            "timestamp_ms": 2003,
            "rpcid": "0.1",
            "um": "svc_a",
            "dm": "svc_a",
            "rpctype": "userDefined",
            "is_self_loop": True,
        },
        {
            "traceid": "t2",
            "timestamp_ms": 2005,
            "rpcid": "0.2",
            "um": "svc_a",
            "dm": None,
            "rpctype": "mq",
            "is_self_loop": False,
            "has_sentinel_endpoint": True,
        },
        # Incomplete trace t3 (missing parent 0.1)
        {
            "traceid": "t3",
            "timestamp_ms": 3000,
            "rpcid": "0",
            "um": "gw",
            "dm": "svc_b",
            "rpctype": "http",
            "is_self_loop": False,
        },
        {
            "traceid": "t3",
            "timestamp_ms": 3004,
            "rpcid": "0.1.1",
            "um": "svc_b",
            "dm": "svc_c",
            "rpctype": "rpc",
            "is_self_loop": False,
        },
    ]


def test_build_trace_stats_never_defaults_missing_summaries_to_true() -> None:
    tv = validate_traces(_sample_calls())

    # Without trace_summaries -> NEVER default to True!
    no_summary_rows = build_trace_stats(tv.annotated_calls, trace_summaries=None)
    by_id = {r["traceid"]: r for r in no_summary_rows}
    assert by_id["t1"]["call_count"] == 4
    assert by_id["t1"]["unique_service_count"] == 4  # gw, api, mysql, redis
    assert by_id["t1"]["is_structurally_complete"] is False
    assert by_id["t1"]["is_clean_trace"] is False
    assert by_id["t1"]["quality_reasons"] == ["missing_trace_summary"]
    assert by_id["t1"]["min_timestamp_ms"] == 1000
    assert by_id["t1"]["max_timestamp_ms"] == 1006
    assert by_id["t2"]["sentinel_call_count"] == 1

    # With trace_summaries -> propagates completeness, cleanliness, sentinels, timestamps
    with_summary_rows = build_trace_stats(tv.annotated_calls, tv.trace_summaries)
    by_id_sum = {r["traceid"]: r for r in with_summary_rows}
    assert by_id_sum["t1"]["is_structurally_complete"] is True
    assert by_id_sum["t1"]["is_clean_trace"] is True
    assert by_id_sum["t2"]["is_structurally_complete"] is True
    assert by_id_sum["t2"]["is_clean_trace"] is False
    assert by_id_sum["t2"]["sentinel_call_count"] == 1
    assert "sentinel_endpoint" in by_id_sum["t2"]["quality_reasons"]
    assert by_id_sum["t3"]["is_structurally_complete"] is False
    assert "missing_parent" in by_id_sum["t3"]["quality_reasons"]


def test_build_comm_type_by_depth_strict_completeness_and_non_positive_depth() -> None:
    tv = validate_traces(_sample_calls())

    # Must raise ValueError if only_complete_traces=True and both complete_traceids & trace_summaries are None
    with pytest.raises(ValueError, match="complete_traceids"):
        build_comm_type_by_depth(tv.annotated_calls, only_complete_traces=True)

    # Empty set is a valid explicit filter returning []
    assert (
        build_comm_type_by_depth(
            tv.annotated_calls, only_complete_traces=True, complete_traceids=set()
        )
        == []
    )

    # Inject a non-positive call_depth row on complete trace t1
    calls_with_bad_depth = list(tv.annotated_calls) + [
        {
            "traceid": "t1",
            "rpcid": "bad",
            "call_depth": 0,
            "rpctype": "rpc",
            "is_self_loop": False,
        },
        {
            "traceid": "t1",
            "rpcid": "neg",
            "call_depth": -1,
            "rpctype": "db",
            "is_self_loop": False,
        },
    ]
    meta: dict = {}
    rows = build_comm_type_by_depth(
        calls_with_bad_depth,
        only_complete_traces=True,
        trace_summaries=tv.trace_summaries,
        metadata_out=meta,
    )
    assert meta["excluded_incomplete_trace_count"] == 2  # t3 calls
    assert meta["excluded_non_positive_depth_count"] == 2
    assert meta["included_call_count"] == 7  # t1 (4) + t2 (3)

    depth2_rpc = [r for r in rows if r["call_depth"] == 2 and r["rpctype"] == "rpc"][0]
    assert depth2_rpc["luo_category"] == "RPC"
    assert depth2_rpc["self_loop_call_count"] == 1
    assert depth2_rpc["non_self_loop_call_count"] == 0
    assert depth2_rpc["excluded_non_positive_depth_count"] == 2


def test_build_luo_fig8b_comm_breakdown_taxonomy_and_self_loops() -> None:
    assert map_rpctype_to_luo_category("db", 2) == "IP(S2D)"
    assert map_rpctype_to_luo_category("mc", 2) == "IP(S2M)"
    assert map_rpctype_to_luo_category("userDefined", 2) == "IP(S^2)"
    assert map_rpctype_to_luo_category("rpc", 2) == "RPC"
    assert map_rpctype_to_luo_category("mq", 2) == "MQ"
    assert map_rpctype_to_luo_category("http", 1) == "http_origin"
    assert map_rpctype_to_luo_category("http", 2) == "http_depth_ge_2"

    tv = validate_traces(_sample_calls())

    with pytest.raises(ValueError):
        build_luo_fig8b_comm_breakdown(tv.annotated_calls, only_complete_traces=True)
    with pytest.raises(ValueError):
        build_luo_fig8b_comm_breakdown(
            tv.annotated_calls, only_complete_traces=False, only_clean_traces=True
        )

    # Include unexpected depth-2 http to verify explicit preservation
    calls = list(tv.annotated_calls) + [
        {
            "traceid": "t1",
            "rpcid": "0.3",
            "call_depth": 2,
            "rpctype": "http",
            "is_self_loop": False,
        },
        {
            "traceid": "t1",
            "rpcid": "bad",
            "call_depth": 0,
            "rpctype": "rpc",
            "is_self_loop": False,
        },
    ]

    breakdown = build_luo_fig8b_comm_breakdown(
        calls,
        only_complete_traces=True,
        trace_summaries=tv.trace_summaries,
        only_clean_traces=False,
    )
    assert breakdown["depth_1_summary"]["total_calls"] == 2
    assert breakdown["depth_1_summary"]["http_call_count"] == 2
    assert breakdown["depth_1_summary"]["http_share"] == 1.0

    # Depth >= 2 across t1 & t2: rpc(1, self-loop), db(1), mc(1), userDefined(1, self-loop), mq(1), http(1) = 6
    assert breakdown["depth_ge_2_total_calls"] == 6
    overall_by_cat = {r["luo_category"]: r for r in breakdown["depth_ge_2_overall"]}
    assert overall_by_cat["IP(S2D)"]["call_count"] == 1
    assert overall_by_cat["IP(S2M)"]["call_count"] == 1
    assert overall_by_cat["IP(S^2)"]["self_loop_call_count"] == 1
    assert overall_by_cat["RPC"]["self_loop_call_count"] == 1
    assert overall_by_cat["MQ"]["call_count"] == 1
    assert overall_by_cat["http_depth_ge_2"]["call_count"] == 1

    assert breakdown["excluded_counts"]["incomplete_trace"] == 2
    assert breakdown["excluded_counts"]["non_positive_depth"] == 1

    # With only_clean_traces=True -> t2 excluded
    clean_only = build_luo_fig8b_comm_breakdown(
        calls,
        only_complete_traces=True,
        trace_summaries=tv.trace_summaries,
        only_clean_traces=True,
    )
    assert clean_only["excluded_counts"]["unclean_trace"] == 3
    assert clean_only["depth_1_summary"]["total_calls"] == 1


def test_build_trace_stats_from_parquet_partitioned(tmp_path: Path) -> None:
    bronze_dir = tmp_path / "bronze"
    p_dir = bronze_dir / "dataset=casper_mscallgraph" / "source_file_stem=partition_id_0"
    p_dir.mkdir(parents=True)

    schema = pa.schema(
        [
            pa.field("traceid", pa.string()),
            pa.field("timestamp", pa.int64()),
            pa.field("rpcid", pa.string()),
            pa.field("um", pa.string()),
            pa.field("rpctype", pa.string()),
            pa.field("dm", pa.string()),
            pa.field("interface", pa.string()),
            pa.field("rt", pa.float64()),
        ]
    )
    raw_rows = [
        {
            "traceid": c["traceid"],
            "timestamp": c["timestamp_ms"],
            "rpcid": c["rpcid"],
            "um": c["um"] if c["um"] is not None else "(?)",
            "rpctype": c["rpctype"],
            "dm": c["dm"] if c["dm"] is not None else "(?)",
            "interface": "op",
            "rt": 5.0,
        }
        for c in _sample_calls()
    ]
    pq.write_table(pa.Table.from_pylist(raw_rows, schema=schema), p_dir / "part-00000.parquet")

    silver_dir = tmp_path / "silver"
    validate_traces_parquet_partitions(bronze_dir, silver_dir)

    gold_dir = tmp_path / "gold"
    dry = build_trace_stats_from_parquet(silver_dir, gold_dir, dry_run=True)
    assert dry["status"] == "dry_run"
    assert not gold_dir.exists()

    gold_res = build_trace_stats_from_parquet(
        silver_dir,
        gold_dir,
        only_complete_traces=True,
        only_clean_traces=False,
        memory_limit="512MB",
        compression="snappy",
    )
    assert gold_res["status"] == "completed"
    assert gold_res["total_trace_count"] == 3
    assert gold_res["structurally_complete_trace_count"] == 2
    assert gold_res["clean_trace_count"] == 1
    assert (gold_dir / "comm_type_by_depth.parquet").is_file()
    assert (gold_dir / "comm_type_by_depth.json").is_file()
    assert (gold_dir / "luo_fig8b_comm_breakdown.json").is_file()

    fig8b = json.loads((gold_dir / "luo_fig8b_comm_breakdown.json").read_text(encoding="utf-8"))
    assert fig8b["depth_1_summary"]["total_calls"] == 2
    assert fig8b["depth_ge_2_total_calls"] == 5

    con = duckdb.connect()
    try:
        rows = con.execute(
            f"SELECT traceid, call_count, unique_service_count, is_clean_trace "
            f"FROM read_parquet('{(gold_dir / 'trace_stats').as_posix()}/**/*.parquet') "
            f"ORDER BY traceid"
        ).fetchall()
    finally:
        con.close()
    assert rows == [
        ("t1", 4, 4, True),
        ("t2", 3, 2, False),
        ("t3", 2, 3, False),
    ]
