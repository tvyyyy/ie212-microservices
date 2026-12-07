"""CLI contract and end-to-end synthetic Parquet tests for run_silver.py and run_gold.py."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ie212.config import DEFAULT_CONFIG_FILES

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIGS_DIR = REPO_ROOT / "configs"
NONEXISTENT_DOTENV = REPO_ROOT / ".env.nonexistent"


def _load_script_module(script_name: str) -> Any:
    script_path = REPO_ROOT / "scripts" / script_name
    spec = importlib.util.spec_from_file_location(f"test_cli_{script_path.stem}", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("script_name", ["run_silver.py", "run_gold.py"])
def test_silver_gold_cli_help(
    script_name: str, capsys: pytest.CaptureFixture[str]
) -> None:
    mod = _load_script_module(script_name)
    with pytest.raises(SystemExit) as exc_info:
        mod.main(["--help"])
    assert exc_info.value.code == 0
    out = capsys.readouterr().out
    assert "--check-config" in out
    assert "--config-dir" in out
    assert "configs/lakehouse.yaml" in out
    assert "planned stub" not in out.lower()


@pytest.mark.parametrize(
    ("script_name", "stage"),
    [("run_silver.py", "silver"), ("run_gold.py", "gold")],
)
def test_silver_gold_cli_check_config_valid_and_invalid(
    script_name: str,
    stage: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mod = _load_script_module(script_name)
    exit_code = mod.main(
        [
            "--check-config",
            "--config",
            str(CONFIGS_DIR / "lakehouse.yaml"),
            "--config-dir",
            str(CONFIGS_DIR),
            "--dotenv",
            str(NONEXISTENT_DOTENV),
        ]
    )
    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["stage"] == stage
    assert payload["status"] == "config_valid"
    assert payload["check_config"] is True
    assert payload["project_configs"] == sorted(DEFAULT_CONFIG_FILES)

    # Empty {} schema -> exit 1 + stage error on stderr
    bad_schema = tmp_path / "empty.yaml"
    bad_schema.write_text("{}\n", encoding="utf-8")
    assert (
        mod.main(
            [
                "--check-config",
                "--config",
                str(bad_schema),
                "--config-dir",
                str(CONFIGS_DIR),
                "--dotenv",
                str(NONEXISTENT_DOTENV),
            ]
        )
        == 1
    )
    assert f"Configuration error in stage '{stage}'" in capsys.readouterr().err

    # Malformed YAML -> exit 1
    malformed = tmp_path / "malformed.yaml"
    malformed.write_text(":\n  - [bad\n", encoding="utf-8")
    assert (
        mod.main(
            [
                "--check-config",
                "--config",
                str(malformed),
                "--config-dir",
                str(CONFIGS_DIR),
                "--dotenv",
                str(NONEXISTENT_DOTENV),
            ]
        )
        == 1
    )
    assert f"Configuration error in stage '{stage}'" in capsys.readouterr().err

    # Missing YAML -> exit 1
    assert (
        mod.main(
            [
                "--check-config",
                "--config",
                str(tmp_path / "missing.yaml"),
                "--config-dir",
                str(CONFIGS_DIR),
                "--dotenv",
                str(NONEXISTENT_DOTENV),
            ]
        )
        == 1
    )
    assert f"Configuration error in stage '{stage}'" in capsys.readouterr().err


def test_silver_cli_requires_input_unless_check_or_synthetic_report(
    capsys: pytest.CaptureFixture[str],
) -> None:
    silver_mod = _load_script_module("run_silver.py")
    rc = silver_mod.main(
        [
            "--config",
            str(CONFIGS_DIR / "lakehouse.yaml"),
            "--config-dir",
            str(CONFIGS_DIR),
            "--dotenv",
            str(NONEXISTENT_DOTENV),
        ]
    )
    assert rc == 2
    assert "provide --input-dir or --input-parquet" in capsys.readouterr().err


def test_silver_to_gold_cli_end_to_end_synthetic_parquet(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    bronze_dir = tmp_path / "bronze"
    part_dir = bronze_dir / "dataset=casper_mscallgraph" / "source_file_stem=partition_id_1"
    part_dir.mkdir(parents=True)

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
                    "traceid": "cli_t1",
                    "timestamp": 10_000,
                    "rpcid": "0",
                    "um": "gw",
                    "rpctype": "http",
                    "dm": "api",
                    "interface": "/home",
                    "rt": 15.0,
                },
                {
                    "traceid": "cli_t1",
                    "timestamp": 10_002,
                    "rpcid": "0.1",
                    "um": "api",
                    "rpctype": "db",
                    "dm": "pg",
                    "interface": "select",
                    "rt": 3.0,
                },
            ],
            schema=schema,
        ),
        part_dir / "part-00000.parquet",
    )

    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    dq_report_path = tmp_path / "dq_v1.md"

    silver_mod = _load_script_module("run_silver.py")
    rc_silver = silver_mod.main(
        [
            "--config",
            str(CONFIGS_DIR / "lakehouse.yaml"),
            "--config-dir",
            str(CONFIGS_DIR),
            "--dotenv",
            str(NONEXISTENT_DOTENV),
            "--input-dir",
            str(bronze_dir),
            "--output-dir",
            str(silver_dir),
            "--quality-report-path",
            str(dq_report_path),
            "--scope-note",
            "synthetic_cli_e2e",
            "--memory-limit",
            "512MB",
            "--compression",
            "snappy",
        ]
    )
    assert rc_silver == 0
    silver_payload = json.loads(capsys.readouterr().out)
    assert silver_payload["stage"] == "silver"
    assert silver_payload["status"] == "completed"
    assert silver_payload["trace_stats"]["clean_trace_count"] == 1
    assert dq_report_path.is_file()
    assert "SYNTHETIC / SAMPLE VALIDATION ONLY" in dq_report_path.read_text(encoding="utf-8")

    gold_mod = _load_script_module("run_gold.py")
    rc_gold = gold_mod.main(
        [
            "--config",
            str(CONFIGS_DIR / "lakehouse.yaml"),
            "--config-dir",
            str(CONFIGS_DIR),
            "--dotenv",
            str(NONEXISTENT_DOTENV),
            "--silver-dir",
            str(silver_dir),
            "--output-dir",
            str(gold_dir),
            "--only-complete-traces",
            "--memory-limit",
            "512MB",
            "--compression",
            "snappy",
        ]
    )
    assert rc_gold == 0
    gold_payload = json.loads(capsys.readouterr().out)
    assert gold_payload["stage"] == "gold"
    assert gold_payload["status"] == "completed"
    assert gold_payload["total_trace_count"] == 1
    assert gold_payload["luo_fig8b_comm_breakdown"]["depth_ge_2_total_calls"] == 1


def test_silver_cli_quality_report_populates_metric_overlap_from_bronze_dir(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    bronze_dir = tmp_path / "bronze"
    calls_dir = bronze_dir / "dataset=casper_mscallgraph" / "source_file_stem=partition_id_1"
    qps_dir = bronze_dir / "dataset=oss_msrtqps" / "source_file_stem=MSRTQps_0"
    calls_dir.mkdir(parents=True)
    qps_dir.mkdir(parents=True)

    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "traceid": "t1",
                    "timestamp": 60_000,
                    "rpcid": "0",
                    "um": "gw",
                    "rpctype": "http",
                    "dm": "api",
                    "interface": "/home",
                    "rt": 12.0,
                }
            ]
        ),
        calls_dir / "part-00000.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"timestamp": 60_000, "msname": "api", "msinstanceid": "api_1", "metric": "providerRPC_MCR", "value": 10.0},
                {"timestamp": 60_000, "msname": "billing", "msinstanceid": "bill_1", "metric": "providerRPC_MCR", "value": 5.0},
            ]
        ),
        qps_dir / "part-00000.parquet",
    )

    silver_dir = tmp_path / "silver"
    dq_report_path = tmp_path / "dq_overlap.md"
    silver_mod = _load_script_module("run_silver.py")
    rc = silver_mod.main(
        [
            "--config", str(CONFIGS_DIR / "lakehouse.yaml"),
            "--config-dir", str(CONFIGS_DIR),
            "--dotenv", str(NONEXISTENT_DOTENV),
            "--mode", "calls",
            "--bronze-dir", str(bronze_dir),
            "--output-dir", str(silver_dir),
            "--quality-report-path", str(dq_report_path),
            "--scope-note", "full_12h_production",
            "--memory-limit", "512MB",
            "--compression", "snappy",
        ]
    )
    assert rc == 0
    capsys.readouterr()
    md = dq_report_path.read_text(encoding="utf-8")
    assert "| Unique Metric Services | 2 |" in md
    assert "| Overlapping Services | 1 |" in md
    assert "`call_vs_metric_services`" in md
    assert "PROVENANCE BANNER — REAL DATASET RUN" in md


def test_verify_silver_cleans_verify_spill_on_success_and_failure(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    verify_mod = _load_script_module("verify_silver.py")
    snapshots = tmp_path / "full12h" / "silver"
    (snapshots / "ms_rt_qps").mkdir(parents=True)
    (snapshots / "ms_rt_qps_quarantine").mkdir(parents=True)

    lineage_type = pa.list_(
        pa.struct(
            [
                pa.field("source_file", pa.string()),
                pa.field("source_row_offset", pa.int64()),
                pa.field("source_sha256", pa.string()),
            ]
        )
    )
    qps_schema = pa.schema(
        [
            pa.field("msname", pa.string()),
            pa.field("msinstanceid", pa.string()),
            pa.field("timestamp", pa.int64()),
            pa.field("metric", pa.string()),
            pa.field("value", pa.float64()),
            pa.field("source_lineage", lineage_type),
        ]
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "msname": "svc_a",
                    "msinstanceid": "a_1",
                    "timestamp": 0,
                    "metric": "providerRPC_MCR",
                    "value": 12.0,
                    "source_lineage": [
                        {"source_file": "MSRTQps_0.csv", "source_row_offset": 0, "source_sha256": "sha_qps"}
                    ],
                },
                {
                    "msname": "svc_a",
                    "msinstanceid": "a_1",
                    "timestamp": 0,
                    "metric": "providerRPC_RT",
                    "value": 5.0,
                    "source_lineage": [
                        {"source_file": "MSRTQps_0.csv", "source_row_offset": 1, "source_sha256": "sha_qps"}
                    ],
                },
            ],
            schema=qps_schema,
        ),
        snapshots / "ms_rt_qps" / "part-00000.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist([], schema=qps_schema),
        snapshots / "ms_rt_qps_quarantine" / "part-00000.parquet",
    )

    report_path = tmp_path / "t10_silver_acceptance.json"
    report_payload = {
        "status": "passed",
        "datasets": {
            "oss_msrtqps": {
                "input_rows": 2,
                "sources": [{"source_file": "MSRTQps_0.csv", "source_sha256": "sha_qps"}],
                "tables": [
                    {"table": "ie212.silver.ms_rt_qps", "rows": 2},
                    {"table": "ie212.silver.ms_rt_qps_quarantine", "rows": 0},
                ],
            }
        },
    }
    report_path.write_text(json.dumps(report_payload), encoding="utf-8")

    spill_dir = snapshots.parent / "verify-spill"
    spill_dir.mkdir(parents=True)
    (spill_dir / "leftover.tmp").write_bytes(b"spill")

    rc = verify_mod.main(["--report", str(report_path), "--silver-dir", str(snapshots)])
    assert rc == 0
    capsys.readouterr()
    assert not spill_dir.exists()
    updated = json.loads(report_path.read_text(encoding="utf-8"))
    assert updated["independent_snapshot_verification"]["status"] == "passed"

    # Force failure and ensure verify-spill is still deleted in finally:
    report_payload["datasets"]["oss_msrtqps"]["input_rows"] = 999
    report_path.write_text(json.dumps(report_payload), encoding="utf-8")
    with pytest.raises(AssertionError):
        verify_mod.main(["--report", str(report_path), "--silver-dir", str(snapshots)])
    assert not spill_dir.exists()


def test_duckdb_temp_directory_respects_tmpdir_and_cleans_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ie212.gold.trace_stats import build_trace_stats_from_parquet
    from ie212.quality.leakage_audit import verify_gold_parquet_dir_sql
    from ie212.silver.traces import validate_traces_parquet_partitions

    custom_tmp = tmp_path / "env_tmpdir"
    custom_tmp.mkdir()
    monkeypatch.setenv("TMPDIR", str(custom_tmp))

    silver_mod = _load_script_module("run_silver.py")
    created_tmp = silver_mod._create_duckdb_temp_dir(tmp_path / "fallback")
    assert created_tmp.parent.resolve() == custom_tmp.resolve()
    created_tmp.rmdir()

    bronze_calls = tmp_path / "bronze_calls"
    bronze_calls.mkdir()
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "traceid": "t_tmp",
                    "timestamp": 60_000,
                    "rpcid": "0",
                    "um": "gw",
                    "rpctype": "http",
                    "dm": "api",
                    "interface": "/ok",
                    "rt": 4.0,
                }
            ]
        ),
        bronze_calls / "part-00000.parquet",
    )

    silver_out = tmp_path / "silver_out"
    gold_out = tmp_path / "gold_out"
    validate_traces_parquet_partitions(bronze_calls, silver_out, memory_limit="256MB", compression="snappy")
    build_trace_stats_from_parquet(silver_out, gold_out, memory_limit="256MB", compression="snappy")
    audit = verify_gold_parquet_dir_sql(gold_out, memory_limit="256MB")
    assert audit["status"] == "PASS"

    # All dedicated DuckDB temp dirs under TMPDIR must be cleaned up in finally:
    assert list(custom_tmp.iterdir()) == []


def test_verify_t13_t18_t19_sample_scripts_filter_sentinels_and_reflect_cli_paths(
    tmp_path: Path,
) -> None:
    t13_mod = _load_script_module("verify_t13_sample.py")
    t18_mod = _load_script_module("verify_t18_sample.py")
    t19_mod = _load_script_module("verify_t19_sample.py")

    shard_dir = tmp_path / "dataset=casper_mscallgraph" / "source_file_stem=partition_id_77"
    shard_dir.mkdir(parents=True)

    protocols = ["db", "http", "mc", "mq", "rpc", "userDefined"]
    rows: list[dict[str, Any]] = []
    offset = 0
    # Inject sentinel traceids that sort lexically before 't_0000'
    for bad_tid in (None, "", "   ", "(?)", "NAN", "NULL"):
        rows.append(
            {
                "traceid": bad_tid,
                "timestamp": 1_000,
                "rpcid": "0",
                "um": "gw",
                "rpctype": "http",
                "dm": "api",
                "interface": "/bad",
                "rt": 1.0,
                "source_file": "partition_id=77.csv.gz",
                "source_row_offset": offset,
                "source_sha256": "sha_77",
            }
        )
        offset += 1

    for idx in range(512):
        proto = protocols[idx % len(protocols)]
        dm_val: str | None = "(?)" if idx == 0 else ("gw" if idx == 1 else f"svc_{idx % 5}")
        rows.append(
            {
                "traceid": f"t_{idx:04d}",
                "timestamp": 60_000 + idx,
                "rpcid": "0",
                "um": "gw",
                "rpctype": proto,
                "dm": dm_val,
                "interface": "/op",
                "rt": 5.0,
                "source_file": "partition_id=77.csv.gz",
                "source_row_offset": offset,
                "source_sha256": "sha_77",
            }
        )
        offset += 1

    pq.write_table(pa.Table.from_pylist(rows), shard_dir / "part-00000.parquet")

    replay_dir = tmp_path / "custom_t13_replay"
    t13_report_path = tmp_path / "reports" / "t13_custom.json"
    assert (
        t13_mod.main(
            [
                "--shard",
                str(shard_dir),
                "--work-dir",
                str(replay_dir),
                "--report",
                str(t13_report_path),
            ]
        )
        == 0
    )
    t13_txt = t13_report_path.read_text(encoding="utf-8")
    assert ":\\" not in t13_txt
    t13_payload = json.loads(t13_txt)
    assert t13_payload["trace_count"] == 512
    assert t13_payload["verified_source_references"] == 512
    assert "source_file_stem=partition_id_77" in t13_payload["scope"]
    assert "CASPER partition -10" not in t13_payload["scope"]
    assert not (replay_dir / ".duckdb_tmp").exists()

    t18_report_path = tmp_path / "reports" / "t18_custom.json"
    assert (
        t18_mod.main(
            [
                "--work-dir",
                str(replay_dir),
                "--report",
                str(t18_report_path),
            ]
        )
        == 0
    )
    t18_txt = t18_report_path.read_text(encoding="utf-8")
    assert ":\\" not in t18_txt
    t18_payload = json.loads(t18_txt)
    assert t18_payload["input_cohort"] == "custom_t13_replay/silver"
    assert t18_payload["excluded_missing_endpoint_calls"] == 1
    assert t18_payload["self_loop_calls"] >= 1
    assert t18_payload["stateful_callee_calls"] >= 1

    # T19 custom Silver telemetry source
    t10_custom = tmp_path / "custom_t10" / "silver"
    (t10_custom / "ms_rt_qps").mkdir(parents=True)
    (t10_custom / "ms_resource_minute").mkdir(parents=True)
    (t10_custom / "node_minute").mkdir(parents=True)

    qps_rows = []
    res_rows = []
    node_rows = []
    for m in range(3):
        ts = m * 60_000
        node_rows.append(
            {
                "nodeid": "n1",
                "minute_bucket": m,
                "timestamp": ts,
                "minute_ts": ts,
                "node_cpu_usage": 0.4,
                "node_memory_usage": 0.5,
                "is_partial_minute": False,
                "is_complete_measurement_window": True,
                "source_lineage": [{"source_file": "n.csv", "source_row_offset": m}],
            }
        )
        for svc in ("svc_1", "svc_2"):
            res_rows.append(
                {
                    "msname": svc,
                    "msinstanceid": f"{svc}_i1",
                    "nodeid": "n1",
                    "minute_bucket": m,
                    "timestamp": ts,
                    "minute_ts": ts,
                    "instance_cpu_usage": 0.2,
                    "instance_memory_usage": 0.3,
                    "is_partial_minute": False,
                    "host_mapping_ambiguous": False,
                    "is_complete_measurement_window": True,
                    "source_lineage": [{"source_file": "r.csv", "source_row_offset": m}],
                }
            )
            qps_rows.append(
                {
                    "msname": svc,
                    "msinstanceid": f"{svc}_i1",
                    "timestamp": ts,
                    "metric": "providerRPC_MCR",
                    "value": 20.0 + m,
                    "http_metric_suspect": False,
                }
            )
            qps_rows.append(
                {
                    "msname": svc,
                    "msinstanceid": f"{svc}_i1",
                    "timestamp": ts,
                    "metric": "providerRPC_RT",
                    "value": 8.0 + m,
                    "http_metric_suspect": False,
                }
            )

    pq.write_table(pa.Table.from_pylist(qps_rows), t10_custom / "ms_rt_qps" / "part-00000.parquet")
    pq.write_table(pa.Table.from_pylist(res_rows), t10_custom / "ms_resource_minute" / "part-00000.parquet")
    pq.write_table(pa.Table.from_pylist(node_rows), t10_custom / "node_minute" / "part-00000.parquet")

    work_parent = tmp_path / "t19_work"
    t19_report_path = tmp_path / "reports" / "t19_custom.json"
    assert (
        t19_mod.main(
            [
                "--silver-source",
                str(t10_custom),
                "--work-parent",
                str(work_parent),
                "--report",
                str(t19_report_path),
            ]
        )
        == 0
    )
    t19_txt = t19_report_path.read_text(encoding="utf-8")
    assert ":\\" not in t19_txt
    t19_payload = json.loads(t19_txt)
    assert t19_payload["input"] == "custom_t10/silver"
    assert t19_payload["services"] == 2
    assert t19_payload["verified_service_minutes"] == 6
    assert list(work_parent.iterdir()) == []


def test_run_full_12h_sh_lf_line_endings_and_hardening_invariants() -> None:
    sh_path = REPO_ROOT / "scripts" / "run_full_12h.sh"
    raw_bytes = sh_path.read_bytes()
    assert b"\r\n" not in raw_bytes, "scripts/run_full_12h.sh must keep pure LF (\\n) line endings"
    text = raw_bytes.decode("utf-8")
    assert 'export TMPDIR="${SPARK_LOCAL_DIRS:-/spark-tmp}"' in text
    assert "--concurrency 1" in text
    assert "artifacts/full12h/silver/silver_12h_acceptance.json" in text
    assert "artifacts/full12h/verify-spill" in text
    assert "artifacts/full12h/models/predictions_test_only.parquet" in text
    assert "COMPRESSION ZSTD" in text
