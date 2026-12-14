"""IE212 Microservice Data Lakehouse Interactive Streamlit Explorer."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import streamlit as st

from ie212.dashboard_data import load_dashboard_bundle, load_predictions_preview


def _render_preliminary_rq1_diagnostics(tables: dict[str, Any]) -> None:
    if tables["rq1_trace_profile"] is not None or tables["rq1_dependencies"] is not None:
        st.subheader("Observed CASPER topology · 12-hour Bronze cohort")
        if tables["rq1_trace_profile"] is not None:
            st.caption("Trace sizes below count source observations before Silver pairs RPC sides.")
            st.dataframe(tables["rq1_trace_profile"], hide_index=True, width="stretch")
        if tables["rq1_dependencies"] is not None:
            st.caption("Directed edges count distinct caller–callee pairs with known endpoints, excluding self-loops.")
            st.dataframe(tables["rq1_dependencies"], hide_index=True, width="stretch")
    if tables["t36_degree_sample"] is not None:
        st.subheader("Degree and telemetry · first 10 minutes")
        st.caption("T36 ranks matched services by total degree. Each median summarizes services in that tier.")
        st.dataframe(tables["t36_degree_sample"], hide_index=True, width="stretch")


def _multi_engine_checks(checks: list[dict] | None) -> Iterator[tuple[tuple[str, float] | int, dict]]:
    for index, check in enumerate(checks or []):
        engines = check.get("engines_compared")
        if engines is not None and len(engines) < 2:
            continue
        if "workload" in check and "fraction" in check:
            yield (str(check["workload"]), round(float(check["fraction"]), 4)), check
        else:
            yield index, check


def _rq3_metrics(summary: pd.DataFrame | None, checks: list[dict] | None) -> dict[str, int | str]:
    statuses = summary["status"].value_counts() if summary is not None and not summary.empty else {}
    results = {}
    for key, check in _multi_engine_checks(checks):
        results[key] = results.get(key, True) and check.get("passed") is True
    return {
        "Configurations": len(summary) if summary is not None else 0,
        "OK": int(statuses.get("ok", 0)),
        "OOM": int(statuses.get("oom", 0)),
        "Equivalence": f"{sum(results.values())}/{len(results)}",
    }


def _filter_rq3(summary: pd.DataFrame | None, mode: str, engine: str) -> pd.DataFrame:
    if summary is None or summary.empty:
        return pd.DataFrame()
    if mode != "All":
        summary = summary[summary["mode"] == mode]
    if engine != "All":
        summary = summary[summary["engine"] == engine]
    return summary


def _rq3_consistency_warning(
    summary: pd.DataFrame | None,
    checks: list[dict[str, Any]] | None,
    rq3_summary: dict[str, Any] | None = None,
) -> str | None:
    observed = {}
    seen = set()
    for key, check in _multi_engine_checks(checks):
        if isinstance(key, int):
            continue
        if key in seen:
            return f"RQ3 artifacts JSON contains duplicate equivalence checks for (workload, fraction) {key}."
        seen.add(key)
        if check.get("engines_compared"):
            observed[key] = frozenset(str(e) for e in check["engines_compared"])
    if summary is None or summary.empty:
        return None
    if isinstance(rq3_summary, dict) and rq3_summary.get("scope_note") and "scope_note" in summary.columns:
        csv_scopes = {str(s) for s in summary["scope_note"].dropna().unique()}
        if csv_scopes and str(rq3_summary["scope_note"]) not in csv_scopes:
            return f"RQ3 scope mismatch between CSV ({sorted(csv_scopes)}) and artifacts JSON ({rq3_summary['scope_note']})."
    if checks and {"mode", "status", "workload", "fraction", "engine"}.issubset(summary.columns):
        ok_size = summary[(summary["mode"] == "size_scaling") & (summary["status"] == "ok")]
        expected = {
            (str(w), round(float(f), 4)): frozenset(str(e) for e in grp["engine"])
            for (w, f), grp in ok_size.groupby(["workload", "fraction"])
            if len(grp) >= 2
        }
        if observed and expected != observed:
            return (
                f"RQ3 reports CSV expects {len(expected)} multi-engine equivalence groups, "
                f"but artifacts JSON matches {len(observed)} with differing engines/pairs; "
                "verify Artifacts and Reports directories match."
            )
    return None


def main() -> None:
    st.set_page_config(
        page_title="IE212 Microservice Data Lakehouse",
        layout="wide",
    )
    st.title("IE212 Alibaba Microservice Data Lakehouse & Empirical Benchmark")

    with st.sidebar:
        st.header("Data Roots")
        artifacts_dir = st.text_input("Artifacts directory", value="artifacts")
        reports_dir = st.text_input("Reports directory", value="reports")

    bundle = load_dashboard_bundle(artifacts_dir=artifacts_dir, reports_dir=reports_dir)
    with st.sidebar:
        st.caption(f"Resolved artifacts root: `{bundle['artifacts_dir']}`")
    scope = bundle["scope_banner"]
    if "12h" in scope or "full" in scope:
        st.success(f"Provenance Scope: {scope}")
    elif scope == "pending_production_run":
        st.warning("Production stage summaries are pending. Each available RQ1 table is labeled with its data scope.")
    else:
        st.info(f"Provenance Scope: {scope}")

    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "1. Overview & Data Quality",
            "2. RQ1 Call-Graph Topology",
            "3. RQ2 Latency Forecasting (A..C)",
            "4. RQ3 Engine Benchmarks",
        ]
    )

    with tab1:
        st.subheader("Audited Sample Data Profiling (T06) & Silver Acceptance (T10)")
        c1, c2 = st.columns(2)
        with c1:
            st.markdown("**T06 Sample Profile (10,532,550 rows)**")
            st.dataframe(pd.DataFrame(bundle["t06_audited"]), width="stretch")
        with c2:
            st.markdown("**T10 Silver Acceptance Gates (0–10m Dev Sample)**")
            st.dataframe(pd.DataFrame(bundle["t10_audited"]), width="stretch")

        st.subheader("Chronological Split Boundaries & Common Cohort Funnel")
        sc1, sc2 = st.columns(2)
        with sc1:
            if bundle["split_boundaries"]:
                st.json(bundle["split_boundaries"])
            else:
                st.caption("`split_boundaries.json` not yet generated.")
        with sc2:
            if bundle["cohort_loss"]:
                st.json(bundle["cohort_loss"])
            else:
                st.caption("`cohort_loss.json` not yet generated.")

        st.subheader("Anti-Leakage Stage Gates (T45a & T45b)")
        g1, g2 = st.columns(2)
        with g1:
            st.markdown("**Stage Gate T45a (Gold / Features)**")
            if bundle["gate_t45a_md"]:
                st.markdown(bundle["gate_t45a_md"])
            else:
                st.caption("`stage_gate_t45a.md` not yet generated.")
        with g2:
            st.markdown("**Stage Gate T45b (Test Cohort Parity)**")
            if bundle["gate_t45b_md"]:
                st.markdown(bundle["gate_t45b_md"])
            else:
                st.caption("`stage_gate_t45b.md` not yet generated.")

    with tab2:
        tables = bundle["tables"]
        has_prelim = any(
            tables[k] is not None
            for k in ("rq1_trace_profile", "rq1_dependencies", "t36_degree_sample")
        )
        if has_prelim:
            if tables["rq1_centrality_tiers"] is not None:
                with st.expander("Preliminary Bronze & 10-minute Sample Diagnostics", expanded=False):
                    _render_preliminary_rq1_diagnostics(tables)
            else:
                _render_preliminary_rq1_diagnostics(tables)

        st.subheader("Gold call-graph topology & Luo et al. (2021) comparison")
        if bundle["tables"]["luo_comparison"] is not None:
            st.dataframe(bundle["tables"]["luo_comparison"], width="stretch")
        if bundle["tables"]["rq1_sensitivity"] is not None:
            st.markdown("**Topology & Trace Completeness Sensitivity**")
            st.dataframe(bundle["tables"]["rq1_sensitivity"], width="stretch")
        cdf = tables["rq1_centrality"]
        if cdf is None or cdf.empty:
            st.caption("Service rankings will appear when the RQ1 graph stage exports its centrality table.")
        else:
            ranking_metrics = ("pagerank", "total_degree", "in_degree", "out_degree", "approx_betweenness", "kcore")
            metrics = [key for key in ranking_metrics if key in cdf]
            if metrics and "service_id" in cdf:
                metric = st.selectbox("Rank services by", metrics)
                query = st.text_input("Filter by service ID").strip()
                matches = cdf[cdf["service_id"].astype(str).str.contains(query, case=False, regex=False)]
                if matches.empty:
                    st.caption("No services match this filter.")
                else:
                    maximum = min(100, len(matches))
                    top_k = st.slider("Services to display", 1, maximum, min(20, maximum)) if maximum > 1 else 1
                    ranked = matches.sort_values([metric, "service_id"], ascending=[False, True])
                    st.dataframe(ranked.head(top_k), hide_index=True, width="stretch")

        if bundle["tables"]["rq1_centrality_tiers"] is not None:
            st.markdown("**Centrality Tiers vs. Telemetry Load / Latency (T36 Non-Causal Association)**")
            st.dataframe(bundle["tables"]["rq1_centrality_tiers"], width="stretch")
        if bundle["tables"]["rq1_centrality_corr"] is not None:
            st.markdown("**Spearman Rank Correlations (Holm-Adjusted)**")
            st.dataframe(bundle["tables"]["rq1_centrality_corr"], width="stretch")

        fig_cols = st.columns(2)
        for idx, fname in enumerate(
            [
                "luo_fig3a_callgraph_size_burr_fit.png",
                "luo_fig3b_callgraph_depth_cdf.png",
                "luo_fig4_degree_4curves.png",
                "luo_fig8b_comm_breakdown.png",
                "rq1_centrality_vs_latency_load.png",
            ]
        ):
            fpath = bundle["figures"].get(fname)
            if fpath:
                fig_cols[idx % 2].image(str(fpath), caption=fname, width="stretch")

    with tab3:
        st.subheader("RQ2 Next-Minute Mean RPC Latency Forecasting (A -> A_id -> B -> B_dynamic -> C)")
        if bundle["tables"]["rq2_metrics"] is not None:
            st.dataframe(bundle["tables"]["rq2_metrics"], width="stretch")
        else:
            st.caption("`rq2_metrics_summary.csv` not yet generated.")

        if bundle["tables"]["rq2_ablation"] is not None:
            st.markdown("**Holm-Bonferroni Paired Wilcoxon & 15-min Moving-Block Bootstrap Contrasts**")
            st.dataframe(bundle["tables"]["rq2_ablation"], width="stretch")

        svcs = bundle["available_test_services"]
        if svcs:
            selected_svc = st.selectbox("Inspect Test Service Forecast Trajectory", svcs)
            _, svc_df = load_predictions_preview(Path(bundle["models_dir"]), service_id=selected_svc)
            if len(svc_df) > 0:
                lgb_sub = svc_df.loc[svc_df["model_name"] == "lightgbm"]
                if len(lgb_sub) > 0:
                    piv = lgb_sub.pivot_table(index="target_minute", columns="feature_set", values="y_pred", aggfunc="mean")
                    yt = lgb_sub.groupby("target_minute")["y_true"].first()
                    piv["y_true"] = yt
                    st.line_chart(piv)

        rq2_figs = st.columns(3)
        for idx, fname in enumerate(
            [
                "rq2_ablation_mae_bar.png",
                "rq2_spike_regime_comparison.png",
                "rq2_feature_importance_top15.png",
            ]
        ):
            fpath = bundle["figures"].get(fname)
            if fpath:
                rq2_figs[idx].image(str(fpath), caption=fname, width="stretch")

        if bundle["rq2_summary"] and isinstance(bundle["rq2_summary"], dict):
            ext = bundle["rq2_summary"].get("super_service_extension")
            if ext:
                st.markdown("**Conditional Super-Service p95 & Hypothetical SLO Alert Extension**")
                st.json(ext)

    with tab4:
        st.subheader("RQ3 Subprocess-Isolated Engine Benchmark (DuckDB 2.0.1 vs Pandas 2.3.3 vs PySpark 4.1.4)")
        summary = bundle["tables"]["rq3_summary"]
        checks = bundle["rq3_equiv"]
        rq3_warn = _rq3_consistency_warning(summary, checks, bundle.get("rq3_summary"))
        if rq3_warn:
            st.warning(rq3_warn)
        kpis = _rq3_metrics(summary, checks)
        for column, (label, value) in zip(st.columns(4), kpis.items()):
            column.metric(label, value)
        if checks:
            with st.expander("Output Equivalence Checksum Audit"):
                st.json(checks)
        if summary is not None and not summary.empty:
            mode_col, engine_col = st.columns(2)
            mode = mode_col.selectbox("Mode", ["All", "size_scaling", "core_scaling"])
            engine = engine_col.selectbox("Engine", ["All", *sorted(summary["engine"].unique())])
            st.dataframe(_filter_rq3(summary, mode, engine), hide_index=True, width="stretch")
        else:
            st.caption("`rq3_benchmark_summary.csv` not yet generated.")

        rq3_figs = st.columns(3)
        for idx, fname in enumerate(
            [
                "rq3_latency_by_fraction.png",
                "rq3_peak_rss_by_fraction.png",
                "rq3_core_scaling_speedup.png",
            ]
        ):
            fpath = bundle["figures"].get(fname)
            if fpath:
                rq3_figs[idx].image(str(fpath), caption=fname, width="stretch")


if __name__ == "__main__":
    main()
