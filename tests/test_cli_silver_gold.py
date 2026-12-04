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
