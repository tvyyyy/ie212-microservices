"""Opaque-box E2E tests for Feature T45a: P2 anti-leakage gate 1 & audit report."""

from __future__ import annotations

import inspect
from pathlib import Path
from typing import Any

import pytest

from ie212.gold.labels import compute_service_minute_labels
from ie212.gold.service_minute import align_30s_to_60s, build_service_minute_index
from ie212.gold.splits import (
    assign_split_and_warmup_flags,
    compute_temporal_split_boundaries,
)
from ie212.silver.calls import process_silver_calls

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIGS_DIR = REPO_ROOT / "configs"
NONEXISTENT_DOTENV = REPO_ROOT / ".env.e2e.nonexistent"
MINUTE_MS = 60_000


def _build_clean_p2_bundle(
    builder: Any,
    n_minutes: int = 12,
) -> dict[str, Any]:
    services = ["gateway", "orders"]
    containers = [("gateway", "gw_1", "n1"), ("orders", "ord_1", "n2")]
    node_30s = builder.make_node_30s(["n1", "n2"], n_minutes)
    res_30s = builder.make_msresource_30s(containers, n_minutes)
    qps_60s = builder.make_msrtqps_60s(containers, n_minutes)

    node_min, node_align_stats = align_30s_to_60s(
        node_30s, ("nodeid",), ("node_cpu_usage", "node_memory_usage")
    )
    res_min, res_align_stats = align_30s_to_60s(
        res_30s,
        ("msname", "msinstanceid"),
        ("instance_cpu_usage", "instance_memory_usage"),
        passthrough_keys=("nodeid",),
    )
    labels = compute_service_minute_labels(qps_60s)
    grid, grid_stats = build_service_minute_index(
        services=services,
        min_minute_ts=0,
        max_minute_ts=(n_minutes - 1) * MINUTE_MS,
        resource_minute_rows=res_min,
        node_minute_rows=node_min,
        label_rows=labels,
    )
    for row in grid:
        row["has_features_a"] = True
        row["has_features_b"] = True
        row["has_features_c"] = True

    boundaries = compute_temporal_split_boundaries(
        [r["target_minute"] for r in grid],
        warmup_minutes=3,
    )
    flagged, _ = assign_split_and_warmup_flags(
        grid, boundaries, train_graph_services=services
    )
    raw_calls = builder.make_ms_call_graph(
        n_traces=n_minutes, n_minutes=n_minutes, services=("gateway", "orders", "mysql")
    )
    call_res = process_silver_calls(raw_calls)
    train_only_calls = [
        c
        for c in call_res.canonical_calls
        if int(c["timestamp_ms"]) < boundaries.graph_warmup_end_minute
    ]
    return {
        "labels": labels,
        "service_minute": flagged,
        "grid_stats": grid_stats,
        "node_align_stats": node_align_stats,
        "resource_align_stats": res_align_stats,
        "canonical_calls": call_res.canonical_calls,
        "train_only_calls": train_only_calls,
        "boundaries": boundaries,
        "feature_columns": [
            "mean_rpc_rt_ms",
            "provider_rpc_mcr",
            "instance_cpu_usage",
            "mean_host_cpu_usage",
            "pagerank",
        ],
    }


def _invoke_leakage_audit(bundle: dict[str, Any], out_md: Path) -> tuple[bool, dict[str, Any], str]:
    import ie212.quality.leakage_audit as la_mod

    audit_fns = [
        getattr(la_mod, name)
        for name in dir(la_mod)
        if not name.startswith("_")
        and callable(getattr(la_mod, name))
        and any(tok in name.lower() for tok in ("audit", "run", "evaluate", "gate", "check"))
    ]
    assert audit_fns, "T45a requires public leakage audit function(s) in ie212.quality.leakage_audit"
    main_fn = next(
        (fn for fn in audit_fns if any(tok in fn.__name__.lower() for tok in ("run", "audit", "evaluate"))),
        audit_fns[0],
    )
    sig = inspect.signature(main_fn)
    kwargs: dict[str, Any] = {}
    for pname in sig.parameters:
        low = pname.lower()
        if "label" in low:
            kwargs[pname] = bundle["labels"]
        elif "train_only" in low or "warmup_call" in low:
            kwargs[pname] = bundle["train_only_calls"]
        elif "call" in low:
            kwargs[pname] = bundle["canonical_calls"]
        elif "bound" in low:
            kwargs[pname] = bundle["boundaries"]
        elif "grid_stats" in low:
            kwargs[pname] = bundle["grid_stats"]
        elif "service_minute" in low or "grid" in low or "split" in low or "rows" in low:
            kwargs[pname] = bundle["service_minute"]
        elif "feature" in low or "col" in low or "expr" in low:
            kwargs[pname] = bundle["feature_columns"]
        elif "out" in low or "path" in low or "report" in low or "md" in low:
            kwargs[pname] = out_md

    res = main_fn(**kwargs)
    if not out_md.exists():
        # Look for separate markdown renderer in leakage_audit module
        render_fns = [
            getattr(la_mod, name)
            for name in dir(la_mod)
            if not name.startswith("_")
            and callable(getattr(la_mod, name))
            and any(tok in name.lower() for tok in ("render", "markdown", "write"))
        ]
        if render_fns:
            rfn = render_fns[0]
            rsig = inspect.signature(rfn)
            rparams = list(rsig.parameters.keys())
            rkwargs: dict[str, Any] = {rparams[0]: res}
            for rp in rparams[1:]:
                if any(tok in rp.lower() for tok in ("path", "file", "out", "md")):
                    rkwargs[rp] = out_md
            r_out = rfn(**rkwargs)
            if not out_md.exists() and isinstance(r_out, str):
                out_md.write_text(r_out, encoding="utf-8")

    md_text = out_md.read_text(encoding="utf-8") if out_md.exists() else ""
    if isinstance(res, dict):
        passed = bool(res.get("passed", res.get("all_passed", res.get("status") == "PASS")))
        return passed, res, md_text
    passed = bool(getattr(res, "passed", getattr(res, "all_passed", False)))
    return passed, {"result": res}, md_text


def _write_bundle_parquet(builder: SyntheticLakehouseBuilder, bundle: dict[str, Any], rel_dir: str) -> Path:
    base = builder.root / rel_dir
    builder.write_parquet(bundle["labels"], f"{rel_dir}/labels.parquet")
    builder.write_parquet(bundle["service_minute"], f"{rel_dir}/service_minute.parquet")
    canon = [{k: v for k, v in r.items() if k != "source_refs"} for r in bundle["canonical_calls"]]
    train_calls = [{k: v for k, v in r.items() if k != "source_refs"} for r in bundle["train_only_calls"]]
    builder.write_parquet(canon, f"{rel_dir}/canonical_calls.parquet")
    builder.write_parquet(train_calls, f"{rel_dir}/train_only_calls.parquet")
    return base


# ---------------------------------------------------------------------------
# Tier 1: Happy-Path Tests (5 test functions)
# ---------------------------------------------------------------------------


def test_t45a_t1_clean_pipeline_passes_all_six_p2_checks(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    passed, payload, md_text = _invoke_leakage_audit(bundle, tmp_path / "stage_gate_t45a.md")
    assert passed is True, f"Expected clean P2 bundle to pass leakage audit: {payload}"
    assert md_text or payload


def test_t45a_t1_properly_nulled_zero_mcr_and_gap_minutes_pass(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    # Inject a properly nulled zero-denominator label row & gap row
    bundle["labels"].append(
        {
            "service_id": "gateway",
            "forecast_origin_minute": 900_000,
            "target_minute": 960_000,
            "mean_rt_ms": None,
            "y_mean_rpc_rt_ms": None,
            "total_provider_rpc_mcr": 0.0,
            "label_status": "zero_denominator",
            "has_valid_target": False,
            "target_missing_reason": "target_zero_denominator",
        }
    )
    passed, payload, _ = _invoke_leakage_audit(bundle, tmp_path / "stage_gate_zero_ok.md")
    assert passed is True, f"Properly nulled zero-MCR target must pass: {payload}"


def test_t45a_t1_generates_stage_gate_t45a_markdown_in_tmp_path(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    md_path = tmp_path / "stage_gate_t45a.md"
    passed, _payload, md_text = _invoke_leakage_audit(bundle, md_path)
    assert passed is True
    assert md_path.exists()
    low = md_text.lower()
    assert "pass" in low
    assert "t45a" in low or "leakage" in low


def test_t45a_t1_run_stage_gate_t45a_cli_passes_on_clean_tmp_path_fixtures(
    cli_runner: Any,
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    help_out = cli_runner.help_text("run_stage_gate_t45a.py")
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    in_dir = _write_bundle_parquet(lakehouse_builder, bundle, "clean_gate_in")
    out_md = tmp_path / "out" / "stage_gate_t45a.md"
    out_md.parent.mkdir(parents=True, exist_ok=True)

    args = [
        "--config",
        str(CONFIGS_DIR / "features.yaml"),
        "--config-dir",
        str(CONFIGS_DIR),
        "--dotenv",
        str(NONEXISTENT_DOTENV),
    ]
    if "--input-dir" in help_out:
        args.extend(["--input-dir", str(in_dir)])
    elif "--gold-dir" in help_out:
        args.extend(["--gold-dir", str(in_dir)])
    if "--output" in help_out:
        args.extend(["--output", str(out_md)])
    elif "--report-path" in help_out:
        args.extend(["--report-path", str(out_md)])
    elif "--output-dir" in help_out:
        args.extend(["--output-dir", str(out_md.parent)])

    res = cli_runner.run("run_stage_gate_t45a.py", args)
    assert res.returncode == 0, f"run_stage_gate_t45a.py failed: stderr={res.stderr}\nstdout={res.stdout}"
    md_files = list(tmp_path.rglob("*.md"))
    assert md_files, "CLI must write stage_gate_t45a.md into tmp_path"


def test_t45a_t1_run_stage_gate_t45a_check_config_exits_zero(
    cli_runner: Any,
) -> None:
    res = cli_runner.run(
        "run_stage_gate_t45a.py",
        [
            "--check-config",
            "--config",
            str(CONFIGS_DIR / "features.yaml"),
            "--config-dir",
            str(CONFIGS_DIR),
            "--dotenv",
            str(NONEXISTENT_DOTENV),
        ],
    )
    assert res.returncode == 0, f"--check-config failed: {res.stderr}"


# ---------------------------------------------------------------------------
# Tier 2: Boundary, Corner & Negative Leakage Violations (8 test functions)
# ---------------------------------------------------------------------------


def test_t45a_t2_rejects_zero_imputed_target(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    bundle["labels"][0]["total_provider_rpc_mcr"] = 0.0
    bundle["labels"][0]["y_mean_rpc_rt_ms"] = 0.0
    bundle["labels"][0]["has_valid_target"] = True
    passed, _payload, _ = _invoke_leakage_audit(bundle, tmp_path / "gate_zero_imp.md")
    assert passed is False


def test_t45a_t2_rejects_gap_lead_1_target_across_missing_minute(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    # Gap lead(1): target_minute - forecast_origin_minute == 120_000 (> 60_000) with valid target
    bundle["labels"][0]["target_minute"] = bundle["labels"][0]["forecast_origin_minute"] + 120_000
    bundle["labels"][0]["has_valid_target"] = True
    bundle["labels"][0]["y_mean_rpc_rt_ms"] = 12.5
    passed, _payload, _ = _invoke_leakage_audit(bundle, tmp_path / "gate_gap_lead.md")
    assert passed is False


def test_t45a_t2_rejects_30s_to_60s_alignment_fan_out_gt_1(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    # Duplicate (service_id, minute_ts) row -> fan-out > 1.0
    bundle["service_minute"].append(dict(bundle["service_minute"][0]))
    bundle["grid_stats"]["row_multiplication_factor"] = 1.05
    passed, _payload, _ = _invoke_leakage_audit(bundle, tmp_path / "gate_fanout.md")
    assert passed is False


def test_t45a_t2_rejects_un_deduped_calls_or_mq_negative_as_callee(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    # Duplicate (traceid, rpcid) in canonical_calls + negative mq misclassified with callee_rt_ms
    dup_call = dict(bundle["canonical_calls"][0])
    bundle["canonical_calls"].append(dup_call)
    bundle["canonical_calls"].append(
        {
            "traceid": "t_bad_mq",
            "rpcid": "0",
            "timestamp_ms": 60_000,
            "rpctype": "mq",
            "raw_rt_ms": -5.0,
            "callee_rt_ms": 5.0,
            "is_invalid_duration": False,
        }
    )
    passed, _payload, _ = _invoke_leakage_audit(bundle, tmp_path / "gate_dedup.md")
    assert passed is False


def test_t45a_t2_rejects_chronological_split_overlap(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    # Contaminate validation row with target_minute <= train_end_minute
    for row in bundle["service_minute"]:
        if row["split"] == "validation":
            row["target_minute"] = bundle["boundaries"].train_end_minute
            row["forecast_origin_minute"] = bundle["boundaries"].train_end_minute - MINUTE_MS
            break
    passed, _payload, _ = _invoke_leakage_audit(bundle, tmp_path / "gate_split_overlap.md")
    assert passed is False


def test_t45a_t2_rejects_train_only_warmup_boundary_violation(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    # Inclusive boundary leak: timestamp_ms == graph_warmup_end_minute inside train_only_calls
    leaked_call = dict(bundle["canonical_calls"][0])
    leaked_call["timestamp_ms"] = bundle["boundaries"].graph_warmup_end_minute
    bundle["train_only_calls"].append(leaked_call)
    passed, _payload, _ = _invoke_leakage_audit(bundle, tmp_path / "gate_warmup_leak.md")
    assert passed is False


def test_t45a_t2_rejects_node_cpu_minus_sum_container_cpu(
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    bundle["feature_columns"].append("node_cpu_usage - sum(instance_cpu_usage)")
    passed, _payload, _ = _invoke_leakage_audit(bundle, tmp_path / "gate_issue119.md")
    assert passed is False


def test_t45a_t2_cli_exits_nonzero_when_any_leakage_gate_fails(
    cli_runner: Any,
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    help_out = cli_runner.help_text("run_stage_gate_t45a.py")
    bundle = _build_clean_p2_bundle(lakehouse_builder)
    # Tamper with label zero-imputation and duplicate service_minute row
    bundle["labels"][0]["total_provider_rpc_mcr"] = 0.0
    bundle["labels"][0]["y_mean_rpc_rt_ms"] = 0.0
    bundle["labels"][0]["has_valid_target"] = True
    bundle["service_minute"].append(dict(bundle["service_minute"][0]))

    in_dir = _write_bundle_parquet(lakehouse_builder, bundle, "bad_gate_in")
    out_md = tmp_path / "bad_out" / "stage_gate_t45a.md"
    out_md.parent.mkdir(parents=True, exist_ok=True)

    args = [
        "--config",
        str(CONFIGS_DIR / "features.yaml"),
        "--config-dir",
        str(CONFIGS_DIR),
        "--dotenv",
        str(NONEXISTENT_DOTENV),
    ]
    if "--input-dir" in help_out:
        args.extend(["--input-dir", str(in_dir)])
    elif "--gold-dir" in help_out:
        args.extend(["--gold-dir", str(in_dir)])
    if "--output" in help_out:
        args.extend(["--output", str(out_md)])
    elif "--report-path" in help_out:
        args.extend(["--report-path", str(out_md)])
    elif "--output-dir" in help_out:
        args.extend(["--output-dir", str(out_md.parent)])

    res = cli_runner.run("run_stage_gate_t45a.py", args)
    assert res.returncode != 0
