"""Opaque-box E2E tests for Feature R1: YAML schemas, seed 1217, and Stage CLI contracts."""

from __future__ import annotations

import importlib
import json
from pathlib import Path
from typing import Any

import pytest

from ie212.config import (
    ConfigError,
    DEFAULT_CONFIG_FILES,
    load_config,
    load_project_configs,
    validate_benchmarks_config,
    validate_data_config,
    validate_features_config,
    validate_lakehouse_config,
    validate_project_configs,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIGS_DIR = REPO_ROOT / "configs"
NONEXISTENT_DOTENV = REPO_ROOT / ".env.e2e.nonexistent"

STAGE_CLIS: list[tuple[str, str, str]] = [
    ("run_silver.py", "silver", "configs/lakehouse.yaml"),
    ("run_gold.py", "gold", "configs/lakehouse.yaml"),
    ("run_graphs.py", "graphs", "configs/features.yaml"),
    ("run_stage_gate_t45a.py", "stage_gate_t45a", "configs/features.yaml"),
    ("run_features.py", "features", "configs/features.yaml"),
    ("run_train.py", "train", "configs/experiments.yaml"),
    ("run_evaluate.py", "evaluate", "configs/experiments.yaml"),
    ("run_benchmark.py", "benchmark", "configs/benchmarks.yaml"),
]


# ---------------------------------------------------------------------------
# Tier 1: Happy-Path Tests (6 test functions)
# ---------------------------------------------------------------------------


def test_r1_t1_project_configs_valid_and_global_seed_1217() -> None:
    configs = load_project_configs(
        CONFIGS_DIR,
        dotenv_path=NONEXISTENT_DOTENV,
        environ={},
    )
    assert set(configs.keys()) == set(DEFAULT_CONFIG_FILES)
    validate_project_configs(configs)

    assert configs["data"]["seed"] == 1217
    assert configs["data"]["datasets"]["casper_mscallgraph"]["sampling"]["seed"] == 1217
    assert configs["features"]["feature_sets"]["B"]["metrics"]["estimate_betweenness"]["seed"] == 1217
    assert configs["experiments"]["run"]["seed"] == 1217
    assert configs["experiments"]["models"]["lightgbm"]["fixed_params"]["random_state"] == 1217
    assert configs["benchmarks"]["seed"] == 1217


def test_r1_t1_additive_lakehouse_and_features_schemas_preserved(
    repo_configs: dict[str, dict[str, Any]],
) -> None:
    lh = repo_configs["lakehouse"]
    assert {"minio", "iceberg", "spark", "duckdb", "tables"}.issubset(lh.keys())
    assert lh["duckdb"]["access_delegation_mode"] == "none"
    assert lh["cadence"]["node_ms"] == 30000
    assert lh["cadence"]["msresource_ms"] == 30000
    assert lh["cadence"]["msrtqps_ms"] == 60000
    assert lh["cadence"]["target_minute_ms"] == 60000
    assert lh["silver_calls"]["timestamp_tolerance_ms"] == 1000
    assert lh["silver_calls"]["allow_unambiguous_endpoint_repair"] is True
    assert {"rpc", "mc", "http", "userDefined", "db", "mq"}.issubset(
        set(lh["silver_calls"]["valid_rpctypes"])
    )
    assert {"calls_canonical", "calls_ambiguous", "trace_validation"}.issubset(
        set(lh["tables"]["silver"].keys())
    )
    assert {"service_minute", "labels"}.issubset(set(lh["tables"]["gold"].keys()))

    feat = repo_configs["features"]
    assert {"target", "temporal_split", "feature_sets"}.issubset(feat.keys())
    assert feat["target"]["weight_metric"] == "providerRPC_MCR"
    assert feat["target"]["expected_window_ms"] == 60000
    assert feat["target"]["forbid_zero_imputation"] is True
    assert feat["temporal_split"]["split_on"] == "target_minute"
    assert feat["temporal_split"]["ratios"] == {"train": 0.70, "validation": 0.15, "test": 0.15}
    assert feat["temporal_split"]["graph_snapshots"] == {
        "descriptive": "descriptive_full_window",
        "predictive": "train_only",
    }
    assert feat["train_only_graph"]["warmup_minutes"] == 180
    assert feat["feature_sets"]["C"]["host_to_service_weighting"] == "container_count_weighted"
    assert "node_cpu_usage - sum(instance_cpu_usage)" in feat["feature_sets"]["C"]["forbidden_expressions"]


def test_r1_t1_dotenv_nested_interpolation_leaves_os_environ_untouched(tmp_path: Path) -> None:
    import os

    before_env = dict(os.environ)
    env_file = tmp_path / ".env"
    env_file.write_text("CUSTOM_HOST=minio-e2e\nINNER_TOKEN=resolved_inner\n", encoding="utf-8")
    cfg_file = tmp_path / "sample.yaml"
    cfg_file.write_text(
        "\n".join(
            [
                "endpoint: 'http://${CUSTOM_HOST}:9000'",
                "nested: '${MISSING_VAR:-${INNER_TOKEN}}'",
                "fallback: '${MISSING_A:-${MISSING_B:-default_ok}}'",
            ]
        ),
        encoding="utf-8",
    )

    loaded = load_config(cfg_file, dotenv_path=env_file, environ={})
    assert loaded == {
        "endpoint": "http://minio-e2e:9000",
        "nested": "resolved_inner",
        "fallback": "default_ok",
    }
    assert dict(os.environ) == before_env


@pytest.mark.parametrize(("script_name", "stage", "default_cfg"), STAGE_CLIS)
def test_r1_t1_stage_clis_check_config_exit_0_and_json_contract(
    cli_runner: Any,
    script_name: str,
    stage: str,
    default_cfg: str,
) -> None:
    res = cli_runner.run(
        script_name,
        [
            "--check-config",
            "--config",
            str(CONFIGS_DIR.parent / default_cfg),
            "--config-dir",
            str(CONFIGS_DIR),
            "--dotenv",
            str(NONEXISTENT_DOTENV),
        ],
    )
    assert res.returncode == 0, f"{script_name} failed: stderr={res.stderr}"
    payload = json.loads(res.stdout)
    assert payload["check_config"] is True
    assert payload["stage"]
    assert payload["project_configs"] == sorted(DEFAULT_CONFIG_FILES)
    assert payload["status"] in {"planned_stub", "config_valid", "ok"}
    if stage != "stage_gate_t45a":
        assert payload["stage"] == stage


@pytest.mark.parametrize(("script_name", "_stage", "_default_cfg"), STAGE_CLIS)
def test_r1_t1_stage_clis_help_advertises_required_flags(
    cli_runner: Any,
    script_name: str,
    _stage: str,
    _default_cfg: str,
) -> None:
    out = cli_runner.help_text(script_name)
    for flag in ("--config", "--config-dir", "--dotenv", "--check-config"):
        assert flag in out, f"{script_name} --help missing {flag}"


def test_r1_t1_venv_optional_ml_viz_dependencies_available() -> None:
    for pkg in (
        "scipy",
        "networkit",
        "matplotlib",
        "seaborn",
        "lightgbm",
        "sklearn",
        "duckdb",
        "pyarrow",
    ):
        mod = importlib.import_module(pkg)
        assert mod is not None


# ---------------------------------------------------------------------------
# Tier 2: Boundary, Corner & Negative Tests (6 test functions)
# ---------------------------------------------------------------------------


def test_r1_t2_rejects_fd3a6ba_incompatible_top_level_keys(
    repo_configs: dict[str, dict[str, Any]],
) -> None:
    bad_lakehouse = {"lakehouse": {"buckets": ["bronze"]}, "silver": {}}
    with pytest.raises(ConfigError):
        validate_lakehouse_config(bad_lakehouse)

    bad_features = {"splits": {"train": 0.7}, "graphs": {"directed": True}}
    with pytest.raises(ConfigError):
        validate_features_config(bad_features)

    # Confirm valid canonical schemas remain unaffected
    validate_lakehouse_config(repo_configs["lakehouse"])
    validate_features_config(repo_configs["features"])


@pytest.mark.parametrize("bad_concurrency", [0, 3, True, False, "2"])
def test_r1_t2_rejects_invalid_concurrency_repetitions_scales_and_bool_confusion(
    repo_configs: dict[str, dict[str, Any]],
    bad_concurrency: Any,
) -> None:
    data_cfg = {k: (dict(v) if isinstance(v, dict) else v) for k, v in repo_configs["data"].items()}
    data_cfg["download"] = dict(data_cfg["download"])
    data_cfg["download"]["max_concurrency"] = bad_concurrency
    with pytest.raises(ConfigError, match="max_concurrency"):
        validate_data_config(data_cfg)

    for bad_reps in (0, -1, True):
        bench_cfg = dict(repo_configs["benchmarks"])
        bench_cfg["repetitions"] = bad_reps
        with pytest.raises(ConfigError, match="repetitions"):
            validate_benchmarks_config(bench_cfg)

    empty_scales_cfg = dict(repo_configs["benchmarks"])
    empty_scales_cfg["scales"] = []
    with pytest.raises(ConfigError, match="scales"):
        validate_benchmarks_config(empty_scales_cfg)

    lh_blank = {k: (dict(v) if isinstance(v, dict) else v) for k, v in repo_configs["lakehouse"].items()}
    lh_blank["duckdb"] = dict(lh_blank["duckdb"])
    lh_blank["duckdb"]["access_delegation_mode"] = "   "
    with pytest.raises(ConfigError, match="access_delegation_mode"):
        validate_lakehouse_config(lh_blank)

    lh_missing_gold = {k: (dict(v) if isinstance(v, dict) else v) for k, v in repo_configs["lakehouse"].items()}
    lh_missing_gold["minio"] = dict(lh_missing_gold["minio"])
    lh_missing_gold["minio"]["buckets"] = ["bronze", "silver"]
    with pytest.raises(ConfigError, match="buckets"):
        validate_lakehouse_config(lh_missing_gold)


@pytest.mark.parametrize(("script_name", "stage", "_default_cfg"), STAGE_CLIS)
def test_r1_t2_stage_clis_reject_empty_malformed_and_missing_config(
    cli_runner: Any,
    tmp_path: Path,
    script_name: str,
    stage: str,
    _default_cfg: str,
) -> None:
    empty_yaml = tmp_path / "empty.yaml"
    empty_yaml.write_text("{}\n", encoding="utf-8")

    malformed_yaml = tmp_path / "malformed.yaml"
    malformed_yaml.write_text(":\n  - [unclosed\n", encoding="utf-8")

    missing_yaml = tmp_path / "does_not_exist.yaml"

    for bad_path in (empty_yaml, malformed_yaml, missing_yaml):
        res = cli_runner.run(
            script_name,
            [
                "--check-config",
                "--config",
                str(bad_path),
                "--config-dir",
                str(CONFIGS_DIR),
                "--dotenv",
                str(NONEXISTENT_DOTENV),
            ],
        )
        assert res.returncode == 1, f"{script_name} should exit 1 on {bad_path.name}"
        if stage != "stage_gate_t45a":
            assert f"Configuration error in stage '{stage}'" in res.stderr
        else:
            assert "Configuration error in stage" in res.stderr


@pytest.mark.parametrize(("script_name", "_stage", "default_cfg"), STAGE_CLIS)
def test_r1_t2_stage_clis_reject_incomplete_config_dir(
    cli_runner: Any,
    tmp_path: Path,
    script_name: str,
    _stage: str,
    default_cfg: str,
) -> None:
    partial_cfg_dir = tmp_path / "configs"
    partial_cfg_dir.mkdir()
    for name in ("data", "lakehouse", "features", "benchmarks"):
        (partial_cfg_dir / f"{name}.yaml").write_text(
            (CONFIGS_DIR / f"{name}.yaml").read_text(encoding="utf-8"),
            encoding="utf-8",
        )
    # Intentionally omit experiments.yaml
    res = cli_runner.run(
        script_name,
        [
            "--check-config",
            "--config",
            str(CONFIGS_DIR.parent / default_cfg),
            "--config-dir",
            str(partial_cfg_dir),
            "--dotenv",
            str(NONEXISTENT_DOTENV),
        ],
    )
    assert res.returncode == 1
    assert "Configuration error in stage" in res.stderr


def test_r1_t2_missing_required_env_var_and_unclosed_placeholder_raise(tmp_path: Path) -> None:
    req_cfg = tmp_path / "req.yaml"
    req_cfg.write_text("secret: '${MUST_EXIST_E2E_VAR}'\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="MUST_EXIST_E2E_VAR"):
        load_config(req_cfg, dotenv_path=NONEXISTENT_DOTENV, environ={})

    unclosed_cfg = tmp_path / "unclosed.yaml"
    unclosed_cfg.write_text("bad: '${UNCLOSED_BRACE'\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="Unclosed environment variable placeholder"):
        load_config(unclosed_cfg, dotenv_path=NONEXISTENT_DOTENV, environ={})


def test_r1_t2_explicit_custom_dotenv_blocks_parent_fallback(tmp_path: Path) -> None:
    project_dir = tmp_path / "project"
    cfg_dir = project_dir / "configs"
    cfg_dir.mkdir(parents=True)
    (project_dir / ".env").write_text("SECRET_TOKEN=parent_leak\n", encoding="utf-8")
    cfg_path = cfg_dir / "cfg.yaml"
    cfg_path.write_text("token: '${SECRET_TOKEN}'\n", encoding="utf-8")

    # Default ".env" resolves parent fallback
    assert load_config(cfg_path, environ={}) == {"token": "parent_leak"}

    # Explicit custom missing dotenv MUST NOT fall back to parent .env
    explicit_missing = tmp_path / "missing_custom.env"
    with pytest.raises(ConfigError, match="SECRET_TOKEN"):
        load_config(cfg_path, dotenv_path=explicit_missing, environ={})
