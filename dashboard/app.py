"""IE212 Microservice Data Lakehouse Interactive Streamlit Explorer."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import streamlit as st

from ie212.dashboard_data import load_dashboard_bundle, load_predictions_preview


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
            st.dataframe(pd.DataFrame(bundle["t06_audited"]), use_container_width=True)
        with c2:
            st.markdown("**T10 Silver Acceptance Gates**")
            st.dataframe(pd.DataFrame(bundle["t10_audited"]), use_container_width=True)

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
        if tables["rq1_trace_profile"] is not None or tables["rq1_dependencies"] is not None:
            st.subheader("Observed CASPER topology · 12-hour Bronze cohort")
            if tables["rq1_trace_profile"] is not None:
                st.caption("Trace sizes below count source observations before Silver pairs RPC sides.")
                st.dataframe(tables["rq1_trace_profile"], hide_index=True)
            if tables["rq1_dependencies"] is not None:
                st.caption("Directed edges count distinct caller–callee pairs with known endpoints, excluding self-loops.")
                st.dataframe(tables["rq1_dependencies"], hide_index=True)
        if tables["t36_degree_sample"] is not None:
            st.subheader("Degree and telemetry · first 10 minutes")
            st.caption("T36 ranks matched services by total degree. Each median summarizes services in that tier.")
            st.dataframe(tables["t36_degree_sample"], hide_index=True)

        st.subheader("Gold call-graph topology & Luo et al. (2021) comparison")
        if bundle["tables"]["luo_comparison"] is not None:
            st.dataframe(bundle["tables"]["luo_comparison"], use_container_width=True)
        if bundle["tables"]["rq1_sensitivity"] is not None:
            st.markdown("**Topology & Trace Completeness Sensitivity**")
            st.dataframe(bundle["tables"]["rq1_sensitivity"], use_container_width=True)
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
                    st.dataframe(ranked.head(top_k), hide_index=True)

        if bundle["tables"]["rq1_centrality_tiers"] is not None:
            st.markdown("**Centrality Tiers vs. Telemetry Load / Latency (T36 Non-Causal Association)**")
            st.dataframe(bundle["tables"]["rq1_centrality_tiers"], use_container_width=True)
        if bundle["tables"]["rq1_centrality_corr"] is not None:
            st.markdown("**Spearman Rank Correlations (Holm-Adjusted)**")
            st.dataframe(bundle["tables"]["rq1_centrality_corr"], use_container_width=True)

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
                fig_cols[idx % 2].image(str(fpath), caption=fname, use_container_width=True)

    with tab3:
        st.subheader("RQ2 Next-Minute Mean RPC Latency Forecasting (A -> A_id -> B -> B_dynamic -> C)")
        if bundle["tables"]["rq2_metrics"] is not None:
            st.dataframe(bundle["tables"]["rq2_metrics"], use_container_width=True)
        else:
            st.caption("`rq2_metrics_summary.csv` not yet generated.")

        if bundle["tables"]["rq2_ablation"] is not None:
            st.markdown("**Holm-Bonferroni Paired Wilcoxon & 15-min Moving-Block Bootstrap Contrasts**")
            st.dataframe(bundle["tables"]["rq2_ablation"], use_container_width=True)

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
                rq2_figs[idx].image(str(fpath), caption=fname, use_container_width=True)

        if bundle["rq2_summary"] and isinstance(bundle["rq2_summary"], dict):
            ext = bundle["rq2_summary"].get("super_service_extension")
            if ext:
                st.markdown("**Conditional Super-Service p95 & Hypothetical SLO Alert Extension**")
                st.json(ext)

    with tab4:
        st.subheader("RQ3 Subprocess-Isolated Engine Benchmark (DuckDB 2.0.1 vs Pandas 2.3.3 vs PySpark 4.1.4)")
        if bundle["rq3_equiv"] is not None:
            st.markdown("**Output Equivalence Checksum Audit**")
            st.json(bundle["rq3_equiv"])
        if bundle["tables"]["rq3_summary"] is not None:
            st.dataframe(bundle["tables"]["rq3_summary"], use_container_width=True)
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
                rq3_figs[idx].image(str(fpath), caption=fname, use_container_width=True)


if __name__ == "__main__":
    main()
