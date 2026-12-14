"""Regenerate RQ2 and RQ3 figures and the core scaling table from saved results."""

import argparse
import csv
import json
from pathlib import Path

from ie212.benchmarks.runner import _render_rq3_figures, export_rq3_core_scaling_tex
from ie212.evaluation.metrics import render_rq2_ablation_and_spike_figures


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rq2-metrics-csv", type=Path, required=True)
    parser.add_argument("--rq3-summary-json", type=Path, required=True)
    parser.add_argument("--figures-dir", type=Path, required=True)
    parser.add_argument("--tables-dir", type=Path, required=True)
    parser.add_argument("--scope-note", help="Override the scope recorded in each input")
    args = parser.parse_args(argv)

    with args.rq2_metrics_csv.open(encoding="utf-8-sig", newline="") as fh:
        metrics = list(csv.DictReader(fh))
    summary = json.loads(args.rq3_summary_json.read_text(encoding="utf-8-sig"))
    size = summary["size_scaling_results"]
    core = summary["core_scaling_results"]
    scope = args.scope_note or summary.get("scope_note", "unspecified")
    rq2_scope = args.scope_note or next((r["scope_note"] for r in metrics if r.get("scope_note")), "unspecified")
    render_rq2_ablation_and_spike_figures(metrics, args.figures_dir, rq2_scope)
    _render_rq3_figures(
        size_results=size,
        core_results=core,
        workloads=list(dict.fromkeys(r["workload"] for r in size)),
        cs_workloads=list(dict.fromkeys(r["workload"] for r in core)),
        fig_root=args.figures_dir,
        scope_note=scope,
    )
    export_rq3_core_scaling_tex(core, args.tables_dir, scope)


if __name__ == "__main__":
    main()
