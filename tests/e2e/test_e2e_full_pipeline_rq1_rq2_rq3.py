"""Full CLI E2E chain test: Silver -> Gold -> T45a -> Graphs -> Features -> Train -> Evaluate (T45b) -> Benchmark."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIGS_DIR = REPO_ROOT / "configs"
NONEXISTENT_DOTENV = REPO_ROOT / ".env.e2e.nonexistent"


def test_full_end_to_end_pipeline_rq1_rq2_rq3_in_tmp_path(
    cli_runner: Any,
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    """Verify full end-to-end Lakehouse & RQ1/RQ2/RQ3 CLI execution isolated in tmp_path."""
    # Preserve clean repository reports/figures and reports/tables before & after test
    rep_figs = sorted(p.name for p in (REPO_ROOT / "reports" / "figures").iterdir())
    rep_tabs = sorted(p.name for p in (REPO_ROOT / "reports" / "tables").iterdir())

    root = tmp_path / "e2e_full"
    bronze_calls = root / "bronze" / "ms_call_graph"
    silver_dir = root / "silver"
    gold_dir = root / "gold"
    graphs_dir = root / "graphs"
    features_dir = root / "features"
    models_dir = root / "models"
    eval_dir = root / "evaluation"
    bench_dir = root / "benchmarks"
    tables_dir = root / "tables"
    figures_dir = root / "figures"

    containers = [
        ("gateway", "gw_1", "n1"),
        ("auth", "auth_1", "n1"),
        ("orders", "ord_1", "n2"),
        ("payments", "pay_1", "n2"),
    ]
    n_minutes = 24
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_ms_call_graph(n_traces=72, n_minutes=n_minutes, include_noise=False),
        "e2e_full/bronze/ms_call_graph/ms_call_graph.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_node_30s(["n1", "n2"], n_minutes),
        "e2e_full/bronze/node.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_msresource_30s(containers, n_minutes),
        "e2e_full/bronze/ms_resource.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_msrtqps_60s(containers, n_minutes),
        "e2e_full/bronze/ms_rt_qps.parquet",
    )

    steps: list[tuple[str, list[str]]] = [
        (
            "run_silver.py",
            [
                "--config", str(CONFIGS_DIR / "lakehouse.yaml"),
                "--config-dir", str(CONFIGS_DIR),
                "--dotenv", str(NONEXISTENT_DOTENV),
                "--input-dir", str(bronze_calls),
                "--output-dir", str(silver_dir),
            ],
        ),
        (
            "run_gold.py",
            [
                "--config", str(CONFIGS_DIR / "lakehouse.yaml"),
                "--config-dir", str(CONFIGS_DIR),
                "--dotenv", str(NONEXISTENT_DOTENV),
                "--silver-dir", str(silver_dir),
                "--bronze-dir", str(root / "bronze"),
                "--output-dir", str(gold_dir),
            ],
        ),
        (
            "run_stage_gate_t45a.py",
            [
                "--config", str(CONFIGS_DIR / "features.yaml"),
                "--config-dir", str(CONFIGS_DIR),
                "--dotenv", str(NONEXISTENT_DOTENV),
                "--input-dir", str(gold_dir),
                "--output", str(eval_dir / "stage_gate_t45a.md"),
                "--scope-note", "e2e_full_synthetic",
            ],
        ),
        (
            "run_graphs.py",
            [
                "--config", str(CONFIGS_DIR / "features.yaml"),
                "--config-dir", str(CONFIGS_DIR),
                "--dotenv", str(NONEXISTENT_DOTENV),
                "--input-dir", str(gold_dir),
                "--output-dir", str(graphs_dir),
                "--tables-dir", str(tables_dir),
                "--figures-dir", str(figures_dir),
                "--scope-note", "e2e_full_synthetic",
            ],
        ),
        (
            "run_features.py",
            [
                "--config", str(CONFIGS_DIR / "features.yaml"),
                "--config-dir", str(CONFIGS_DIR),
                "--dotenv", str(NONEXISTENT_DOTENV),
                "--gold-dir", str(gold_dir),
                "--output-dir", str(features_dir),
                "--graph-mode", "expanding",
            ],
        ),
        (
            "run_train.py",
            [
                "--config", str(CONFIGS_DIR / "experiments.yaml"),
                "--config-dir", str(CONFIGS_DIR),
                "--dotenv", str(NONEXISTENT_DOTENV),
                "--features-dir", str(features_dir),
                "--output-dir", str(models_dir),
                "--max-trials", "2",
                "--n-jobs", "1",
            ],
        ),
        (
            "run_evaluate.py",
            [
                "--config", str(CONFIGS_DIR / "experiments.yaml"),
                "--config-dir", str(CONFIGS_DIR),
                "--dotenv", str(NONEXISTENT_DOTENV),
                "--predictions-dir", str(models_dir),
                "--gold-dir", str(gold_dir),
                "--features-dir", str(features_dir),
                "--output-dir", str(eval_dir),
                "--tables-dir", str(tables_dir),
                "--figures-dir", str(figures_dir),
                "--gate-report-path", str(eval_dir / "stage_gate_t45b.md"),
                "--n-bootstrap", "30",
                "--scope-note", "e2e_full_synthetic",
            ],
        ),
        (
            "run_benchmark.py",
            [
                "--config", str(CONFIGS_DIR / "benchmarks.yaml"),
                "--config-dir", str(CONFIGS_DIR),
                "--dotenv", str(NONEXISTENT_DOTENV),
                "--silver-dir", str(silver_dir),
                "--gold-dir", str(gold_dir),
                "--bronze-dir", str(root / "bronze"),
                "--output-dir", str(bench_dir),
                "--tables-dir", str(tables_dir),
                "--figures-dir", str(figures_dir),
                "--engines", "duckdb", "pandas",
                "--fractions", "0.5", "1.0",
                "--cores", "1",
                "--memory-limit-gb", "4",
                "--scaling-cores", "1",
                "--warmup-runs", "0",
                "--timed-runs", "1",
                "--timeout-sec", "60",
                "--scope-note", "e2e_full_synthetic",
            ],
        ),
    ]

    for script, args in steps:
        res = cli_runner.run(script, args, timeout=180)
        assert res.returncode == 0, f"{script} failed:\nSTDERR:\n{res.stderr}\nSTDOUT:\n{res.stdout}"

    assert (eval_dir / "stage_gate_t45a.md").is_file()
    assert (eval_dir / "stage_gate_t45b.md").is_file()
    assert (graphs_dir / "rq1_summary.json").is_file()
    assert (graphs_dir / "rq1_sensitivity.json").is_file()
    assert (graphs_dir / "rq1_centrality_telemetry.json").is_file()
    assert (tables_dir / "rq1_centrality_telemetry_correlation.csv").is_file()
    assert (tables_dir / "rq1_centrality_tier_telemetry.csv").is_file()
    assert (tables_dir / "rq1_centrality_telemetry.tex").is_file()
    assert (figures_dir / "rq1_centrality_vs_latency_load.png").is_file()
    assert (features_dir / "feature_manifest.json").is_file()
    assert (models_dir / "predictions.parquet").is_file()
    assert (eval_dir / "rq2_evaluation_summary.json").is_file()
    assert (bench_dir / "rq3_summary.json").is_file()

    rq1_tel = json.loads((graphs_dir / "rq1_centrality_telemetry.json").read_text(encoding="utf-8"))
    assert rq1_tel["status"] == "ok"
    assert rq1_tel["matched_service_count"] == 4
    rq2_sum = json.loads((eval_dir / "rq2_evaluation_summary.json").read_text(encoding="utf-8"))
    assert rq2_sum["stage_gate_t45b"]["passed"] is True
    rq3_sum = json.loads((bench_dir / "rq3_summary.json").read_text(encoding="utf-8"))
    assert rq3_sum["equivalence_all_passed"] is True

    # Verify tracked reports/figures and reports/tables stayed completely untouched
    assert sorted(p.name for p in (REPO_ROOT / "reports" / "figures").iterdir()) == rep_figs
    assert sorted(p.name for p in (REPO_ROOT / "reports" / "tables").iterdir()) == rep_tabs


def test_pipeline_seams_hive_discovery_aliases_and_spark_tmp_download(
    cli_runner: Any,
    lakehouse_builder: Any,
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    """Regression coverage for Bronze/Silver/Gold/RQ3 Hive paths, CLI aliases, and download dir."""
    import gzip
    import importlib.util

    # 1. run_bronze.py: SPARK_LOCAL_DIRS default & --include-local-casper
    bronze_path = REPO_ROOT / "scripts" / "run_bronze.py"
    spec_b = importlib.util.spec_from_file_location("test_seam_run_bronze", bronze_path)
    assert spec_b is not None and spec_b.loader is not None
    bronze_mod = importlib.util.module_from_spec(spec_b)
    spec_b.loader.exec_module(bronze_mod)

    spark_tmp = tmp_path / "spark_tmp"
    spark_tmp.mkdir()
    monkeypatch.setenv("SPARK_LOCAL_DIRS", str(spark_tmp))
    assert bronze_mod._resolve_effective_download_dir(None) == str(spark_tmp / "bronze_dl")
    assert bronze_mod._resolve_effective_download_dir(str(tmp_path / "custom")) == str(tmp_path / "custom")

    casper_raw = tmp_path / "raw_casper"
    casper_raw.mkdir()
    with gzip.open(casper_raw / "partition_id=0001.csv.gz", "wt", encoding="utf-8") as gz:
        gz.write("traceid,timestamp,rpcid,um,rpctype,dm,interface,rt\n")
        gz.write("t1,60000,0,svc_a,rpc,svc_b,op,5.0\n")

    recorded_calls: list[dict[str, Any]] = []

    def _fake_ingest_bronze(**kwargs: Any) -> dict[str, Any]:
        recorded_calls.append(kwargs)
        return {"dataset": kwargs["dataset"], "status": "ok", "files_completed": 1}

    monkeypatch.setattr(bronze_mod, "ingest_bronze", _fake_ingest_bronze)
    monkeypatch.setattr(bronze_mod, "resolve_oss_archive_urls", lambda ds, cfg: [f"https://example.test/{ds}.tar.gz"])

    rc_bronze = bronze_mod.main(
        [
            "--config", str(CONFIGS_DIR / "data.yaml"),
            "--lakehouse-config", str(CONFIGS_DIR / "lakehouse.yaml"),
            "--config-dir", str(CONFIGS_DIR),
            "--dotenv", str(NONEXISTENT_DOTENV),
            "--stream-full-oss",
            "--include-local-casper",
            "--casper-dir", str(casper_raw),
            "--output-dir", str(tmp_path / "bronze_out"),
            "--manifest-path", str(tmp_path / "bronze_manifest.json"),
        ]
    )
    assert rc_bronze == 0
    assert [c["dataset"] for c in recorded_calls] == [
        "casper_mscallgraph",
        "oss_node",
        "oss_msresource",
        "oss_msrtqps",
    ]
    assert all(c["download_dir"] == str(spark_tmp / "bronze_dl") for c in recorded_calls)

    # 2. verify_silver.py accepts --silver-dir alias
    vs_path = REPO_ROOT / "scripts" / "verify_silver.py"
    spec_vs = importlib.util.spec_from_file_location("test_seam_verify_silver", vs_path)
    assert spec_vs is not None and spec_vs.loader is not None
    vs_mod = importlib.util.module_from_spec(spec_vs)
    spec_vs.loader.exec_module(vs_mod)
    parsed_vs = vs_mod.build_parser().parse_args(["--silver-dir", str(tmp_path / "silver_s")])
    assert parsed_vs.snapshots == str(tmp_path / "silver_s")

    # 3. Hive Bronze layout -> run_silver --bronze-dir -> run_gold --bronze-dir -> RQ3 30s precedence
    hive_root = tmp_path / "hive_run"
    containers = [("svc_a", "a_1", "n1"), ("svc_b", "b_1", "n2")]
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_ms_call_graph(n_traces=24, n_minutes=12, include_noise=False),
        "hive_run/bronze/dataset=casper_mscallgraph/source_file_stem=p1/part-00000.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_node_30s(["n1", "n2"], 12),
        "hive_run/bronze/dataset=oss_node/source_file_stem=Node_0/part-00000.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_msresource_30s(containers, 12),
        "hive_run/bronze/dataset=oss_msresource/source_file_stem=MSResource_0/part-00000.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_msrtqps_60s(containers, 12),
        "hive_run/bronze/dataset=oss_msrtqps/source_file_stem=MSRTQps_0/part-00000.parquet",
    )

    silver_dir = hive_root / "silver"
    gold_dir = hive_root / "gold"
    rc_s = cli_runner.run(
        "run_silver.py",
        [
            "--config", str(CONFIGS_DIR / "lakehouse.yaml"),
            "--config-dir", str(CONFIGS_DIR),
            "--dotenv", str(NONEXISTENT_DOTENV),
            "--bronze-dir", str(hive_root / "bronze"),
            "--output-dir", str(silver_dir),
        ],
    )
    assert rc_s.returncode == 0, rc_s.stderr
    assert (silver_dir / "calls_canonical").is_dir()

    rc_g = cli_runner.run(
        "run_gold.py",
        [
            "--config", str(CONFIGS_DIR / "lakehouse.yaml"),
            "--config-dir", str(CONFIGS_DIR),
            "--dotenv", str(NONEXISTENT_DOTENV),
            "--silver-dir", str(silver_dir),
            "--bronze-dir", str(hive_root / "bronze"),
            "--output-dir", str(gold_dir),
        ],
    )
    assert rc_g.returncode == 0, rc_g.stderr
    assert (gold_dir / "labels.parquet").is_file()
    assert (gold_dir / "service_minute.parquet").is_file()

    # Check RQ3 prefers native 30s silver tables over *_minute tables
    from ie212.benchmarks.workloads import discover_benchmark_inputs

    lakehouse_builder.write_parquet(
        lakehouse_builder.make_node_30s(["n1"], 4),
        "hive_run/silver/node/part-00000.parquet",
    )
    lakehouse_builder.write_parquet(
        lakehouse_builder.make_node_30s(["n1"], 4),
        "hive_run/silver/node_minute/part-00000.parquet",
    )
    discovered = discover_benchmark_inputs(silver_dir=silver_dir, bronze_dir=hive_root / "bronze")
    assert any("silver/node/" in p for p in discovered["node"])
    assert any("dataset=oss_msresource" in p for p in discovered["ms_resource"])
    assert any("dataset=oss_msrtqps" in p for p in discovered["ms_rt_qps"])
