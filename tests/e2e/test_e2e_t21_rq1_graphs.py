"""Opaque-box E2E tests for Feature T21: RQ1 discrete MLE, 4-curve Fig. 4, figures/tables & CLI."""

from __future__ import annotations

import inspect
import json
import math
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from scipy import stats

from ie212.graphs.analysis import (
    compute_degree_distribution,
    compute_load_concentration,
    fit_discrete_size_distributions,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIGS_DIR = REPO_ROOT / "configs"
NONEXISTENT_DOTENV = REPO_ROOT / ".env.e2e.nonexistent"


def _exact_discrete_exp_loglik(counts_by_k: dict[int, int], scale: float, cutoff: int) -> float:
    """Authoritative mathematical oracle for discrete Exponential PMF over {1..cutoff}."""
    norm = float(stats.expon.cdf(cutoff + 0.5, scale=scale))
    assert norm > 0.0
    ll = 0.0
    for k, freq in counts_by_k.items():
        low = 0.0 if k <= 1 else (k - 0.5)
        high = k + 0.5
        p_k = max((float(stats.expon.cdf(high, scale=scale)) - float(stats.expon.cdf(low, scale=scale))) / norm, 1e-15)
        ll += freq * math.log(p_k)
    return ll


# ---------------------------------------------------------------------------
# Tier 1: Happy-Path Tests (6 test functions)
# ---------------------------------------------------------------------------


def test_t21_t1_discrete_burr12_mle_fits_synthetic_burr_sample_and_converges(
    e2e_rng: np.random.Generator,
) -> None:
    u = e2e_rng.uniform(0.01, 0.99, size=400)
    # Sample continuous Burr XII (c=3.0, k=0.4, lambda=4.0) and discretize >= 1
    cont = 4.0 * ((1.0 - u) ** (-1.0 / 0.4) - 1.0) ** (1.0 / 3.0)
    sizes = [max(1, int(round(v))) for v in cont]

    res = fit_discrete_size_distributions(sizes, truncate_quantile=0.99)
    assert res["best_by_aic"] in {"burr12", "lognormal", "exponential", "discrete_powerlaw"}
    assert len(res["models"]) == 4

    for m in res["models"]:
        assert all(math.isfinite(float(v)) and float(v) > 0.0 for v in m["params"].values())
        assert math.isfinite(m["log_likelihood"])
        assert math.isfinite(m["aic"])
        assert 0.0 <= m["discrete_ks"] <= 1.0
        assert m["aic"] == pytest.approx(2 * m["n_params"] - 2.0 * m["log_likelihood"], abs=1e-6)
        assert "success" in m or "converged" in m, (
            "T21 requires optimizer convergence flag ('success' / 'converged') in model results"
        )
        conv = m.get("success", m.get("converged"))
        assert isinstance(conv, bool)


def test_t21_t1_degree_distribution_and_4curve_luo_fig4_per_trace_vs_aggregate() -> None:
    import ie212.graphs.analysis as analysis_mod

    # Aggregate edges (excluding self-loops)
    edges = [
        {"caller_service": "gw", "callee_service": "auth", "rpctype": "http", "observed_call_count": 5},
        {"caller_service": "gw", "callee_service": "orders", "rpctype": "rpc", "observed_call_count": 4},
        {"caller_service": "orders", "callee_service": "db", "rpctype": "db", "observed_call_count": 4},
        {"caller_service": "db", "callee_service": "db", "rpctype": "db", "observed_call_count": 9},
    ]
    agg_rows = compute_degree_distribution(edges, exclude_self_loops=True)
    by_svc = {r["service_id"]: r for r in agg_rows}
    assert by_svc["gw"]["out_degree"] == 2
    assert by_svc["gw"]["in_degree"] == 0
    assert by_svc["orders"]["in_degree"] == 1
    assert by_svc["orders"]["out_degree"] == 1
    assert by_svc["db"]["in_degree"] == 1  # self-loop excluded

    # Per-trace call-graph degrees alongside aggregate degrees (4 curves for Luo Fig. 4)
    annotated_calls = [
        {"traceid": "t1", "um": "gw", "dm": "auth", "rpctype": "http", "is_self_loop": False},
        {"traceid": "t1", "um": "auth", "dm": "orders", "rpctype": "rpc", "is_self_loop": False},
        {"traceid": "t2", "um": "gw", "dm": "orders", "rpctype": "rpc", "is_self_loop": False},
        {"traceid": "t2", "um": "orders", "dm": "db", "rpctype": "db", "is_self_loop": False},
    ]
    fig4_candidates = [
        name
        for name in dir(analysis_mod)
        if not name.startswith("_")
        and callable(getattr(analysis_mod, name))
        and any(tok in name.lower() for tok in ("per_trace", "fig4", "four_curve", "4_curve"))
    ]
    assert fig4_candidates, (
        "T21 requires a public 4-curve per-trace + aggregate degree function in ie212.graphs.analysis"
    )
    fn = getattr(analysis_mod, fig4_candidates[0])
    sig = inspect.signature(fn)
    kwargs: dict[str, Any] = {}
    for pname in sig.parameters:
        low = pname.lower()
        if "call" in low:
            kwargs[pname] = annotated_calls
        elif "edge" in low:
            kwargs[pname] = edges
    out = fn(**kwargs)
    serialized = str(out).lower()
    assert "in" in serialized and "out" in serialized
    assert "trace" in serialized


def test_t21_t1_load_concentration_gini_lorenz_and_top_shares(
    e2e_rng: np.random.Generator,
) -> None:
    loads = {f"svc_{i}": float(val) for i, val in enumerate(e2e_rng.pareto(1.5, size=20) + 1.0)}
    conc = compute_load_concentration(loads)
    assert conc["service_count"] == 20
    assert 0.0 <= conc["gini"] <= 1.0
    assert conc["lorenz_x"][0] == 0.0
    assert conc["lorenz_x"][-1] == 1.0
    assert conc["lorenz_y"][0] == 0.0
    assert conc["lorenz_y"][-1] == pytest.approx(1.0)
    assert all(
        conc["lorenz_y"][i] <= conc["lorenz_y"][i + 1] + 1e-12
        for i in range(len(conc["lorenz_y"]) - 1)
    )
    ts = conc["top_shares"]
    assert ts["top_1pct"] <= ts["top_5pct"] <= ts["top_10pct"] <= ts["top_20pct"]


def test_t21_t1_reporting_generates_luo_figures_3a_3b_4_8b_into_tmp_path(
    tmp_path: Path,
) -> None:
    import ie212.graphs.reporting as reporting_mod

    figures_dir = tmp_path / "figures"
    tables_dir = tmp_path / "tables"
    figures_dir.mkdir()
    tables_dir.mkdir()

    # Build minimal synthetic inputs matching RQ1 contracts
    sizes = [1, 2, 2, 3, 3, 4, 5, 6, 8, 10, 12, 15, 20] * 3
    fit_res = fit_discrete_size_distributions(sizes, truncate_quantile=0.99)
    depths = [1, 2, 2, 3, 3, 3, 4, 5] * 4
    comm_8b = [
        {"category": "http (depth=1)", "call_count": 32, "share": 1.0},
        {"category": "rpc", "call_count": 40, "share": 0.40},
        {"category": "IP(S2D)", "call_count": 15, "share": 0.15},
        {"category": "db", "call_count": 10, "share": 0.10},
        {"category": "IP(S2M)", "call_count": 10, "share": 0.10},
        {"category": "IP(S^2)", "call_count": 15, "share": 0.15},
        {"category": "mq", "call_count": 10, "share": 0.10},
    ]
    report_fns = [
        getattr(reporting_mod, name)
        for name in dir(reporting_mod)
        if not name.startswith("_") and callable(getattr(reporting_mod, name))
    ]
    assert report_fns, "T21 requires public figure/table generator functions in ie212.graphs.reporting"

    # Invoke orchestrator/figure functions targeting tmp_path
    fig_gen = next(
        (fn for fn in report_fns if "all" in fn.__name__.lower() or "report" in fn.__name__.lower() or "generate" in fn.__name__.lower()),
        report_fns[0],
    )
    sig = inspect.signature(fig_gen)
    kwargs: dict[str, Any] = {}
    for pname in sig.parameters:
        low = pname.lower()
        if "fig" in low and "dir" in low:
            kwargs[pname] = figures_dir
        elif "tab" in low and "dir" in low:
            kwargs[pname] = tables_dir
        elif "out" in low and "dir" in low:
            kwargs[pname] = tmp_path
        elif "fit" in low or "burr" in low:
            kwargs[pname] = fit_res
        elif "size" in low:
            kwargs[pname] = sizes
        elif "depth" in low:
            kwargs[pname] = depths
        elif "comm" in low or "8b" in low:
            kwargs[pname] = comm_8b
    fig_gen(**kwargs)

    generated_imgs = list(tmp_path.rglob("*.png")) + list(tmp_path.rglob("*.pdf"))
    assert len(generated_imgs) >= 4, (
        f"Expected at least 4 Luo figures (3a, 3b, 4, 8b) in tmp_path, found {generated_imgs}"
    )
    assert all(p.stat().st_size > 100 for p in generated_imgs)


def test_t21_t1_reporting_exports_csv_tex_and_luo_2021_comparison_table_in_tmp_path(
    tmp_path: Path,
) -> None:
    import ie212.graphs.reporting as reporting_mod

    tables_dir = tmp_path / "tables"
    figures_dir = tmp_path / "figures"
    tables_dir.mkdir()
    figures_dir.mkdir()

    sizes = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10] * 4
    fit_res = fit_discrete_size_distributions(sizes, truncate_quantile=0.99)

    export_fns = [
        getattr(reporting_mod, name)
        for name in dir(reporting_mod)
        if not name.startswith("_")
        and callable(getattr(reporting_mod, name))
        and any(tok in name.lower() for tok in ("table", "luo", "comparison", "export", "generate", "report"))
    ]
    assert export_fns, "T21 requires CSV/TeX & Luo 2021 comparison table exporter in ie212.graphs.reporting"

    for fn in export_fns:
        sig = inspect.signature(fn)
        kwargs: dict[str, Any] = {}
        for pname in sig.parameters:
            low = pname.lower()
            if "tab" in low and "dir" in low:
                kwargs[pname] = tables_dir
            elif "fig" in low and "dir" in low:
                kwargs[pname] = figures_dir
            elif "out" in low and "dir" in low:
                kwargs[pname] = tables_dir
            elif "fit" in low:
                kwargs[pname] = fit_res
            elif "size" in low:
                kwargs[pname] = sizes
            elif "synthetic" in low or "label" in low or "scope" in low:
                kwargs[pname] = "synthetic_fixture_validation"
        try:
            fn(**kwargs)
        except TypeError:
            continue

    csv_files = list(tmp_path.rglob("*.csv"))
    tex_files = list(tmp_path.rglob("*.tex"))
    assert csv_files and tex_files, "Expected both CSV and TeX tables exported in tmp_path"
    combined_text = "\n".join(p.read_text(encoding="utf-8") for p in (*csv_files, *tex_files))
    assert "5.95" in combined_text
    assert "4.46" in combined_text
    assert "0.17" in combined_text
    assert "4.27" in combined_text
    assert "3.25" in combined_text
    low_txt = combined_text.lower()
    assert "synthetic" in low_txt or "fixture" in low_txt


def test_t21_t1_run_graphs_cli_end_to_end_in_tmp_path(
    cli_runner: Any,
    lakehouse_builder: Any,
    tmp_path: Path,
) -> None:
    help_out = cli_runner.help_text("run_graphs.py")
    assert "planned stub" not in help_out.lower(), (
        "scripts/run_graphs.py is still a planned_stub; T21 requires promoted CLI execution"
    )

    from ie212.gold.service_edges import build_service_edges
    from ie212.gold.trace_stats import build_trace_stats
    from ie212.silver.calls import process_silver_calls
    from ie212.silver.traces import validate_traces

    raw = lakehouse_builder.make_ms_call_graph(n_traces=24, n_minutes=6, include_noise=False)
    call_res = process_silver_calls(raw)
    trace_res = validate_traces(call_res.canonical_calls, call_res.ambiguous_calls)
    trace_stats = build_trace_stats(trace_res.annotated_calls, trace_res.trace_summaries)
    service_edges = build_service_edges(call_res.canonical_calls)
    annot_rows = [{k: v for k, v in r.items() if k != "source_refs"} for r in trace_res.annotated_calls]

    in_dir = tmp_path / "gold_in"
    lakehouse_builder.write_parquet(trace_stats, "gold_in/trace_stats.parquet")
    lakehouse_builder.write_parquet(service_edges, "gold_in/service_edges.parquet")
    lakehouse_builder.write_parquet(annot_rows, "gold_in/annotated_calls.parquet")
    out_dir = tmp_path / "graphs_out"

    cli_args = [
        "--config",
        str(CONFIGS_DIR / "features.yaml"),
        "--config-dir",
        str(CONFIGS_DIR),
        "--dotenv",
        str(NONEXISTENT_DOTENV),
    ]
    if "--input-dir" in help_out:
        cli_args.extend(["--input-dir", str(in_dir)])
    elif "--gold-dir" in help_out:
        cli_args.extend(["--gold-dir", str(in_dir)])
    if "--output-dir" in help_out:
        cli_args.extend(["--output-dir", str(out_dir)])
    if "--figures-dir" in help_out:
        cli_args.extend(["--figures-dir", str(out_dir / "figures")])
    if "--tables-dir" in help_out:
        cli_args.extend(["--tables-dir", str(out_dir / "tables")])

    res = cli_runner.run("run_graphs.py", cli_args)
    assert res.returncode == 0, f"run_graphs.py failed: stderr={res.stderr}\nstdout={res.stdout}"
    payload = json.loads(res.stdout)
    assert payload.get("stage") == "graphs"
    assert any(out_dir.rglob("*.png")) or any(out_dir.rglob("*.pdf"))
    assert any(out_dir.rglob("*.csv"))


# ---------------------------------------------------------------------------
# Tier 2: Boundary, Negative & Corner-Case Tests (6 test functions)
# ---------------------------------------------------------------------------


def test_t21_t2_discrete_pmf_k1_includes_zero_to_one_point_five_mass() -> None:
    # Contiguous support {1, 2, 3, 4} dominated by k=1 so [0, 0.5) mass difference is huge
    sizes = [1] * 70 + [2] * 15 + [3] * 10 + [4] * 5
    counts = {1: 70, 2: 15, 3: 10, 4: 5}
    res = fit_discrete_size_distributions(sizes, truncate_quantile=None)
    exp_model = next(m for m in res["models"] if m["model"] == "exponential")
    scale = exp_model["params"]["scale"]
    expected_ll = _exact_discrete_exp_loglik(counts, scale=scale, cutoff=4)
    assert exp_model["log_likelihood"] == pytest.approx(expected_ll, abs=1e-4)


def test_t21_t2_sparse_gap_integer_grid_mle_normalizes_over_1_to_cutoff() -> None:
    # Wide unobserved integer gaps {2..9, 11..24} catch the support-only -102.6 AIC bug
    sizes = [1] * 20 + [10] * 10 + [25] * 5
    counts = {1: 20, 10: 10, 25: 5}
    res = fit_discrete_size_distributions(sizes, truncate_quantile=None)
    assert res["cutoff_value"] == 25
    exp_model = next(m for m in res["models"] if m["model"] == "exponential")
    scale = exp_model["params"]["scale"]
    expected_ll = _exact_discrete_exp_loglik(counts, scale=scale, cutoff=25)
    assert exp_model["log_likelihood"] == pytest.approx(expected_ll, abs=1e-4)
    assert exp_model["aic"] == pytest.approx(2 * 1 - 2.0 * expected_ll, abs=1e-4)


def test_t21_t2_fewer_than_10_samples_raises_value_error() -> None:
    with pytest.raises(ValueError, match="10"):
        fit_discrete_size_distributions([1, 2, 3, 4, 5, 6, 7, 8, 9])

    with pytest.raises(ValueError, match="10"):
        fit_discrete_size_distributions([0, -1, 0, -5, 0, 1, 2, 3, 4, 5])


def test_t21_t2_optimizer_bounds_and_res_success_on_degenerate_constant_sizes() -> None:
    for sample in ([2] * 50, [1] * 40 + [100] * 10):
        res = fit_discrete_size_distributions(sample, truncate_quantile=None)
        for m in res["models"]:
            assert all(math.isfinite(float(v)) for v in m["params"].values())
            assert math.isfinite(m["log_likelihood"])
            assert math.isfinite(m["aic"])
            assert "success" in m or "converged" in m


def test_t21_t2_degree_distribution_all_self_loops_or_zero_load_concentration() -> None:
    only_loops = [
        {"caller_service": "svc_a", "callee_service": "svc_a", "observed_call_count": 12},
        {"caller_service": "svc_b", "callee_service": "svc_b", "observed_call_count": 4},
    ]
    assert compute_degree_distribution(only_loops, exclude_self_loops=True) == []

    conc_zero = compute_load_concentration({"a": 0.0, "b": 0.0})
    assert conc_zero["gini"] == 0.0
    assert conc_zero["total_load"] == 0.0
    assert conc_zero["lorenz_x"] == [0.0, 1.0]

    conc_filtered = compute_load_concentration({"a": -1.0, "b": float("nan")})
    assert conc_filtered["service_count"] == 0
    assert conc_filtered["gini"] == 0.0


def test_t21_t2_truncate_quantile_none_uses_raw_max_cutoff() -> None:
    sizes = list(range(1, 11)) * 15 + [500]
    res_none = fit_discrete_size_distributions(sizes, truncate_quantile=None)
    assert res_none["cutoff_value"] == 500
    assert res_none["sample_count"] == len(sizes)

    res_trim = fit_discrete_size_distributions(sizes, truncate_quantile=0.99)
    assert res_trim["cutoff_value"] < 500
    assert res_trim["sample_count"] < len(sizes)
