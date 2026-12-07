"""Hand-calculated synthetic fixtures for trace validation and Gold trace_stats/edges (T14, T15, T17, T18)."""

from pathlib import Path

from ie212.gold.service_edges import build_service_edges, project_service_graph
from ie212.gold.trace_stats import build_comm_type_by_depth, build_trace_stats
from ie212.quality.reports import build_data_quality_v1_report
from ie212.silver.calls import process_silver_calls
from ie212.silver.traces import validate_traces


def test_trace_validation_missing_parent_and_endpoint_mismatch():
    raw_calls = [
        # Trace A: clean complete trace (depth 2, 2 calls, 3 distinct services)
        {
            "traceid": "trace_clean",
            "timestamp": 1000,
            "rpcid": "0",
            "um": "gateway",
            "rpctype": "http",
            "dm": "api",
            "interface": "/v1",
            "rt": 20.0,
        },
        {
            "traceid": "trace_clean",
            "timestamp": 1005,
            "rpcid": "0.1",
            "um": "api",
            "rpctype": "rpc",
            "dm": "orders",
            "interface": "create",
            "rt": 10.0,
        },
        # Trace B: missing parent (has 0 and 0.1.1 without 0.1)
        {
            "traceid": "trace_missing_parent",
            "timestamp": 2000,
            "rpcid": "0",
            "um": "gateway",
            "rpctype": "http",
            "dm": "api",
            "interface": "/v1",
            "rt": 15.0,
        },
        {
            "traceid": "trace_missing_parent",
            "timestamp": 2005,
            "rpcid": "0.1.1",
            "um": "orders",
            "rpctype": "db",
            "dm": "mysql",
            "interface": "select",
            "rt": 4.0,
        },
        # Trace C: parent-child endpoint conflict (0 dm=api, 0.1 um=other)
        {
            "traceid": "trace_conflict",
            "timestamp": 3000,
            "rpcid": "0",
            "um": "gateway",
            "rpctype": "http",
            "dm": "api",
            "interface": "/v1",
            "rt": 18.0,
        },
        {
            "traceid": "trace_conflict",
            "timestamp": 3005,
            "rpcid": "0.1",
            "um": "unexpected_caller",
            "rpctype": "rpc",
            "dm": "billing",
            "interface": "charge",
            "rt": 7.0,
        },
    ]

    silver = process_silver_calls(raw_calls)
    tv = validate_traces(silver.canonical_calls, silver.ambiguous_calls)

    summaries = {s["traceid"]: s for s in tv.trace_summaries}
    assert summaries["trace_clean"]["is_clean_trace"] is True
    assert summaries["trace_clean"]["is_structurally_complete"] is True

    assert summaries["trace_missing_parent"]["missing_parent_count"] == 1
    assert summaries["trace_missing_parent"]["is_structurally_complete"] is False
    assert "missing_parent" in summaries["trace_missing_parent"]["quality_reasons"]

    assert summaries["trace_conflict"]["endpoint_mismatch_count"] == 1
    assert summaries["trace_conflict"]["is_clean_trace"] is False
    assert "parent_child_endpoint_mismatch" in summaries["trace_conflict"]["quality_reasons"]

    # T17: Gold trace_stats separates call_count and unique_service_count
    stats_rows = build_trace_stats(tv.annotated_calls, tv.trace_summaries)
    by_trace = {r["traceid"]: r for r in stats_rows}
    assert by_trace["trace_clean"]["call_count"] == 2
    assert by_trace["trace_clean"]["unique_service_count"] == 3
    assert by_trace["trace_clean"]["max_depth"] == 2

    comm_depth = build_comm_type_by_depth(tv.annotated_calls)
    depth1 = [r for r in comm_depth if r["call_depth"] == 1]
    assert depth1[0]["rpctype"] == "http"
    assert depth1[0]["call_count"] == 3
    assert depth1[0]["total_calls_at_depth"] == 3
    assert depth1[0]["share"] == 1.0

    # T18: service_edges and undirected projection
    edges = build_service_edges(silver.canonical_calls)
    assert any(
        e["caller_service"] == "gateway"
        and e["callee_service"] == "api"
        and e["observed_call_count"] == 3
        for e in edges
    )
    undirected = project_service_graph(edges, directed=False, exclude_self_loops=True)
    assert all(e["directed"] is False for e in undirected)

    # T16: quality report structure
    dq = build_data_quality_v1_report(
        silver.stats,
        tv.stats,
        service_call_set={"gateway", "api", "orders"},
        service_metric_set={"api", "orders", "auth"},
        scope_note="synthetic_test_only",
    )
    assert dq["services"]["overlapping_services"] == 2
    assert dq["traces"]["total_trace_count"] == 3


def test_parse_rpcid_parent_and_depth_strict_numeric() -> None:
    from ie212.silver.traces import parse_rpcid_parent_and_depth

    assert parse_rpcid_parent_and_depth("0") == (None, 1, True)
    assert parse_rpcid_parent_and_depth("9") == (None, 1, True)
    assert parse_rpcid_parent_and_depth(" 0 ") == (None, 1, True)
    assert parse_rpcid_parent_and_depth("0.1") == ("0", 2, True)
    assert parse_rpcid_parent_and_depth(" 0.1.2 ") == ("0.1", 3, True)

    for bad in (None, "", "   ", "0..1", ".0", "0.", "0.a", "-1", "0.1.b", "0.1²", "foo"):
        assert parse_rpcid_parent_and_depth(bad) == (None, 0, False)


def test_validate_traces_stripped_rpcids_proxy_roots_multi_roots_sentinels_and_reasons() -> None:
    canonical = [
        # Trace 1: whitespace-padded rpcid + single proxy root "9" -> valid topology & clean
        {
            "traceid": "t_proxy",
            "timestamp_ms": 1000,
            "rpcid": " 9 ",
            "um": "proxy_gw",
            "dm": "auth",
            "rpctype": "http",
        },
        {
            "traceid": "t_proxy",
            "timestamp_ms": 1005,
            "rpcid": "9.1",
            "um": "auth",
            "dm": "db1",
            "rpctype": "db",
        },
        # Trace 2: multiple roots ("0" and "9") -> structurally incomplete + not clean
        {
            "traceid": "t_multi_root",
            "timestamp_ms": 2000,
            "rpcid": "0",
            "um": "gw",
            "dm": "api",
            "rpctype": "http",
        },
        {
            "traceid": "t_multi_root",
            "timestamp_ms": 2010,
            "rpcid": "9",
            "um": "proxy",
            "dm": "api",
            "rpctype": "http",
        },
        # Trace 3: sentinel endpoint (raw dm="") -> structurally complete, NOT clean
        {
            "traceid": "t_sentinel",
            "timestamp_ms": 3000,
            "rpcid": "0",
            "um": "gw",
            "dm": "api",
            "rpctype": "http",
        },
        {
            "traceid": "t_sentinel",
            "timestamp_ms": 3004,
            "rpcid": "0.1",
            "um": "api",
            "dm": "",
            "rpctype": "mc",
        },
        # Trace 4: malformed rpcid "0.bad" must NOT enter by_rpcid as valid parent for "0.bad.1"
        {
            "traceid": "t_malformed",
            "timestamp_ms": 4000,
            "rpcid": "0",
            "um": "gw",
            "dm": "api",
            "rpctype": "http",
        },
        {
            "traceid": "t_malformed",
            "timestamp_ms": 4002,
            "rpcid": "0.bad",
            "um": "api",
            "dm": "svc_x",
            "rpctype": "rpc",
        },
        {
            "traceid": "t_malformed",
            "timestamp_ms": 4004,
            "rpcid": "0.99.1",
            "um": "svc_x",
            "dm": "svc_y",
            "rpctype": "rpc",
        },
        # Trace 5: parent-child endpoint mismatch only (topologically complete, not clean)
        {
            "traceid": "t_mismatch",
            "timestamp_ms": 5000,
            "rpcid": "0",
            "um": "gw",
            "dm": "api",
            "rpctype": "http",
        },
        {
            "traceid": "t_mismatch",
            "timestamp_ms": 5005,
            "rpcid": "0.1",
            "um": "other_caller",
            "dm": "orders",
            "rpctype": "rpc",
        },
    ]
    ambiguous = [{"traceid": "t_amb_only", "rpcid": " 0.1 "}]

    tv = validate_traces(canonical, ambiguous)
    summaries = {s["traceid"]: s for s in tv.trace_summaries}

    # Proxy root trace
    assert summaries["t_proxy"]["has_root"] is True
    assert summaries["t_proxy"]["root_count"] == 1
    assert summaries["t_proxy"]["root_rpcids"] == ["9"]
    assert summaries["t_proxy"]["has_proxy_root"] is True
    assert summaries["t_proxy"]["has_multiple_roots"] is False
    assert summaries["t_proxy"]["is_structurally_complete"] is True
    assert summaries["t_proxy"]["is_clean_trace"] is True
    assert summaries["t_proxy"]["min_timestamp_ms"] == 1000
    assert summaries["t_proxy"]["max_timestamp_ms"] == 1005
    proxy_calls = [c for c in tv.annotated_calls if c["traceid"] == "t_proxy"]
    assert proxy_calls[0]["rpcid"] == "9"
    assert proxy_calls[1]["is_missing_parent"] is False

    # Multiple roots
    assert summaries["t_multi_root"]["root_count"] == 2
    assert summaries["t_multi_root"]["has_multiple_roots"] is True
    assert summaries["t_multi_root"]["is_structurally_complete"] is False
    assert summaries["t_multi_root"]["is_clean_trace"] is False
    assert "multiple_roots" in summaries["t_multi_root"]["quality_reasons"]

    # Sentinel trace
    assert summaries["t_sentinel"]["sentinel_call_count"] == 1
    assert summaries["t_sentinel"]["is_structurally_complete"] is True
    assert summaries["t_sentinel"]["is_clean_trace"] is False
    assert "sentinel_endpoint" in summaries["t_sentinel"]["quality_reasons"]

    # Malformed rpcid not indexed into by_rpcid
    assert summaries["t_malformed"]["malformed_rpcid_count"] == 1
    assert summaries["t_malformed"]["missing_parent_count"] == 1
    assert summaries["t_malformed"]["is_structurally_complete"] is False

    # Endpoint mismatch counted consistently in exclusion_reason_counts
    assert summaries["t_mismatch"]["is_structurally_complete"] is True
    assert summaries["t_mismatch"]["is_clean_trace"] is False
    assert tv.stats["traces_with_endpoint_mismatch"] == 1
    assert tv.stats["exclusion_reason_counts"]["parent_child_endpoint_mismatch"] == 1
    assert tv.stats["exclusion_reason_counts"]["sentinel_endpoint"] == 1
    assert "parent_child_endpoint_mismatch" not in tv.stats["structural_exclusion_reason_counts"]
    assert tv.stats["traces_with_multiple_roots"] == 1
    assert tv.stats["traces_with_proxy_root"] == 2  # t_proxy ("9") and t_multi_root ("0", "9")

    # Ambiguous-only trace
    assert summaries["t_amb_only"]["canonical_call_count"] == 0
    assert summaries["t_amb_only"]["ambiguous_rpcid_count"] == 1
    assert summaries["t_amb_only"]["min_timestamp_ms"] is None
    assert summaries["t_amb_only"]["max_timestamp_ms"] is None
    assert "unresolved_rpcid_ambiguity" in summaries["t_amb_only"]["quality_reasons"]


def test_validate_traces_parquet_partitions_streaming(tmp_path: Path) -> None:
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    import pytest

    from ie212.silver.traces import validate_traces_parquet_partitions

    bronze_dir = tmp_path / "bronze"
    p1 = bronze_dir / "dataset=casper_mscallgraph" / "source_file_stem=partition_id_-1"
    p2 = bronze_dir / "dataset=casper_mscallgraph" / "source_file_stem=partition_id_1"
    p1.mkdir(parents=True)
    p2.mkdir(parents=True)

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
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "traceid": "t1",
                    "timestamp": 1000,
                    "rpcid": "0",
                    "um": "gw",
                    "rpctype": "http",
                    "dm": "api",
                    "interface": "/a",
                    "rt": 10.0,
                },
                {
                    "traceid": "t1",
                    "timestamp": 1001,
                    "rpcid": "0",
                    "um": "gw",
                    "rpctype": "http",
                    "dm": "api",
                    "interface": "/a",
                    "rt": -9.0,
                },
            ],
            schema=schema,
        ),
        p1 / "part-00000.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "traceid": "t2",
                    "timestamp": 2000,
                    "rpcid": "0",
                    "um": "gw",
                    "rpctype": "http",
                    "dm": "api",
                    "interface": "/b",
                    "rt": 12.0,
                },
                {
                    "traceid": "t2",
                    "timestamp": 2005,
                    "rpcid": "0.1",
                    "um": "api",
                    "rpctype": "mc",
                    "dm": "(?)",
                    "interface": "get",
                    "rt": 1.0,
                },
            ],
            schema=schema,
        ),
        p2 / "part-00000.parquet",
    )

    silver_dir = tmp_path / "silver"
    dry = validate_traces_parquet_partitions(bronze_dir, silver_dir, dry_run=True)
    assert dry["status"] == "dry_run"
    assert dry["partition_count"] == 2
    assert not silver_dir.exists()

    res = validate_traces_parquet_partitions(
        bronze_dir, silver_dir, memory_limit="512MB", compression="snappy"
    )
    assert res["status"] == "completed"
    assert res["partition_count"] == 2
    assert res["call_stats"]["canonical_call_count"] == 3
    assert res["call_stats"]["paired_two_sided_count"] == 1
    assert res["trace_stats"]["total_trace_count"] == 2
    assert res["trace_stats"]["clean_trace_count"] == 1
    assert res["trace_stats"]["traces_with_sentinels"] == 1

    con = duckdb.connect()
    try:
        cnt = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{(silver_dir / 'calls_canonical').as_posix()}/**/*.parquet')"
        ).fetchone()[0]
        tr_cnt = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{(silver_dir / 'trace_validation').as_posix()}/**/*.parquet')"
        ).fetchone()[0]
    finally:
        con.close()
    assert cnt == 3
    assert tr_cnt == 2

    with pytest.raises(FileNotFoundError):
        validate_traces_parquet_partitions(tmp_path / "missing_dir", silver_dir)
