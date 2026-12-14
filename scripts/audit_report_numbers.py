"""Audit published IE212 metrics. Run with Python from any working directory."""
import csv
import json
import math
import re
import subprocess
import sys
from collections import Counter, defaultdict
from statistics import median
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TABLES = ROOT / "reports/tables"
DOCS = ROOT / "docs"
BIB = {"luo2021", "huye2024", "winchester2025", "bakhtin2025"}
WORK = {"Metrics": "aggregate_metrics", "Join": "join_metrics_resources_host",
        "Edges": "aggregate_edges"}
LEGACY = re.compile(
    r"(?<!\d)(?:50[.,]?15[8-9]\d*|50[.,]160*|50160+\s*(?:s\b|giây)|25[.,]?713\d*|25[.,]710*|25710+\s*(?:s\b|giây)|107[.,]68\d*|20[.,]60\d*|"
    r"5[.,]?2260*|5[.,\s]?888|324|1[.,\s]?800\s*(?:s\b|giây)|(?:5(?:[.,]0+)?|5[.,]90*|5[.,]890*)\s*GB\b|"
    r"4\s+skipped|18 bảng|12\s+hình\s+300\s*DPI)(?!\d)|oom_or_failed|"
    r"(?:100%[^\n]{0,20}join[^\n]{0,25}timeout|join[^\n]{0,25}100%[^\n]{0,25}timeout|timeout[^\n]{0,25}join[^\n]{0,25}100%)", re.I)
WIN_PATH = re.compile(r"(?i)(?:\b[a-z]:[\\/]|(?:^|[\s(\"'`{])\\\\[a-z0-9_.-]+\\[a-z0-9_.$ -]+)")
errors = []


def resolve_artifacts_root() -> Path | None:
    direct = ROOT / "artifacts/full12h"
    if direct.is_dir():
        return direct
    try:
        res = subprocess.run(
            ["git", "-C", str(ROOT), "rev-parse", "--git-common-dir"],
            capture_output=True, text=True, check=True,
        )
        common = Path(res.stdout.strip())
        if not common.is_absolute():
            common = (ROOT / common).resolve()
        candidate = common.parent / "artifacts/full12h"
        if candidate.is_dir():
            return candidate
    except (OSError, subprocess.SubprocessError):
        pass
    return None


def check(ok, message):
    if not ok:
        errors.append(message)


def read(path):
    return path.read_text(encoding="utf-8-sig")


def rows(name):
    with (TABLES / f"{name}.csv").open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            if row.get("scope_note", "full_12h_production") != "full_12h_production":
                raise ValueError(f"{name}: unexpected scope")
            yield row


def formatted(row, key, places):
    return f"{float(row[key]):.{places}f}"


def require(label, body, *values):
    for value in values:
        token = str(value)
        pattern = r"(?<!\d)" + re.escape(token) + r"(?!\d|[.,]\d)"
        check(re.search(pattern, body) is not None, f"{label}: missing {token}")


def normalize_doc(filename: str, source: str) -> str:
    check(not WIN_PATH.search(source), f"{filename}: Windows/UNC path")
    body = re.sub(r"(?<!\\)%.*", "", source)
    check(not WIN_PATH.search(body), f"{filename}: Windows/UNC path in body")
    allowed = re.findall(r"\\bibitem\s*(?:\[[^]]*\])?\s*\{([^}]+)\}", body)
    if filename == "main.tex":
        check(sorted(allowed) == sorted(BIB), "main: bibliography")
    else:
        check(not allowed, "slides: extra bibliography")
    for group in re.findall(r"\\(?:no)?cite\w*\s*(?:\[[^\]]*\])*\s*\{([^}]+)\}", body):
        check(set(map(str.strip, group.split(","))) <= BIB, f"unknown citation {group}")
    # Disambiguate Vietnamese thousands and decimal punctuation before stripping TeX.
    if filename == "main.tex":
        body = re.sub(r"(?<=\d)\.(?=\d{3}(?!\d))", "", body).replace("{,}", ".")
    else:
        body = re.sub(r"(?<=\d),(?=\d{3}(?!\d))", "", body)
    body = body.replace(r"\_", "_").replace(r"\%", "%")
    body = re.sub(r"\\(?:,|;|quad|qquad| )", " ", body)
    body = re.sub(r"\\(?:textbf|texttt|mathrm|text|emph|textit)\{", "", body)
    body = re.sub(r"[{}$]", "", body).replace("~", " ")
    body = re.sub(r"[ \t]+", " ", body)
    for n, line in enumerate(body.splitlines(), 1):
        for match in LEGACY.finditer(line):
            errors.append(f"{filename}:{n}: stale {match[0]}")
    require(filename, body, "375 passed / 5 skipped", "T10", "10 phút",
            "8 bảng", "Iceberg REST", "Bronze OSS Parquet", "calls_canonical",
            "200 phân vùng CASPER", "Val-P95", "container_linux_filesystem",
            "host_bind_mount_drvfs", "6 GB", "25 ms", "500 ms", "14400",
            "7066", "1.15", "52/52", "12/12 PASS", "45 ok", "7 oom")
    check(body.count("375 passed / 5 skipped") == 2, f"{filename}: test totals")
    check(re.search(r"4 kiểm thử PySpark.*17.*1 kiểm thử.*POSIX", body),
          f"{filename}: skipped test reasons")
    return body


def document(filename):
    return normalize_doc(filename, read(DOCS / filename))


def _verify_embedded_rq1_rq2_tex(fit, metrics):
    fit_tex = read(TABLES / "rq1_size_distribution_fit.tex")
    fit_rows = {}
    for line in fit_tex.splitlines():
        if " & " not in line or line.startswith("Model &"):
            continue
        parts = line.replace(r"\_", "_").rstrip("\\ ").split(" & ")
        if len(parts) == 6:
            fit_rows[parts[0].strip()] = parts
    check(set(fit_rows) == set(fit), "rq1_size_distribution_fit.tex: model row set")
    for m, r in fit.items():
        if m in fit_rows:
            p = fit_rows[m]
            check(abs(float(p[3]) - float(r["aic"])) <= 0.00055, f"rq1 fit tex AIC {m}")
            check(abs(float(p[4]) - float(r["discrete_ks"])) <= 0.00055, f"rq1 fit tex KS {m}")

    m_tex = read(TABLES / "rq2_metrics_summary.tex")
    m_rows = {}
    for line in m_tex.splitlines():
        if " & " not in line or line.startswith("Model &"):
            continue
        parts = line.replace(r"\_", "_").rstrip("\\ ").split(" & ")
        if len(parts) == 7:
            m_rows[parts[0].strip(), parts[1].strip()] = parts
    check(set(m_rows) == set(metrics), "rq2_metrics_summary.tex: model/feature row set")
    for k, r in metrics.items():
        if k in m_rows:
            p = m_rows[k]
            for idx, col, tol in ((2, "pooled_mae", 0.00055), (3, "pooled_rmse", 0.00055),
                                  (4, "macro_mae", 0.00055), (5, "spike_mae", 0.00055), (6, "pooled_smape", 0.0055)):
                check(abs(float(p[idx]) - float(r[col])) <= tol, f"rq2 metrics tex {k} {col}")


def forecasts(main, slides):
    fit = {r["model"]: r for r in rows("rq1_size_distribution_fit")}
    corr = {(r["centrality_metric"], r["telemetry_metric"]): r
            for r in rows("rq1_centrality_telemetry_correlation")}
    topology = next(r for r in rows("rq1_sensitivity") if r["variant"] == "full_graph")
    gini, share = re.findall(r"=([\d.]+)", topology["tail_or_concentration"])
    edges = sum(int(r["in_degree"]) for r in rows("rq1_service_centrality"))
    split = read(DOCS / "split_cohort.md").replace(",", "")
    cohort, services = re.search(r"C \(Common Cohort\) \| (\d+) \| (\d+)", split).groups()
    quality = read(ROOT / "reports/data_quality/data_quality_v1.md")
    calls = re.search(r"Canonical Calls \| (\d+)", quality)[1]
    metrics = {(r["model_name"], r["feature_set"]): r for r in rows("rq2_metrics_summary")}
    _verify_embedded_rq1_rq2_tex(fit, metrics)
    a, c = metrics["lightgbm", "A"], metrics["lightgbm", "C"]
    check(a["test_rows"] + " test rows" in split, "split vs RQ2")
    check(all((r["test_rows"], r["spike_rows"]) == (a["test_rows"], a["spike_rows"])
              for r in metrics.values()), "RQ2 common test/spike rows")
    spike = 100 * int(a["spike_rows"]) / int(a["test_rows"])
    for label, doc in (("main", main), ("slides", slides)):
        require(label + " RQ1", doc, calls, topology["count_primary"], edges, gini,
                f"{float(share)*100:.2f}", formatted(fit["burr12"], "aic", 2 if label == "main" else 1),
                formatted(corr["pagerank", "mean_mcr"], "spearman_rho", 4),
                formatted(corr["pagerank", "mean_rt_ms"], "spearman_rho", 4))
        for r in fit.values():
            require(label + " KS " + r["model"], doc, formatted(r, "discrete_ks", 4))
        require(label + " RQ2", doc, cohort, services, a["test_rows"], a["spike_rows"],
                f"{spike:.2f}%", formatted(a, "pooled_mae", 4), formatted(c, "pooled_rmse", 4))
        for r in rows("rq2_ablation_tests"):
            pair = r["base_set"], r["extended_set"]
            if r["model_name"] != "lightgbm" or pair == ("A", "C"):
                continue
            if label == "slides" and pair == ("A", "B"):
                continue
            require(label + " ablation " + str(pair), doc, formatted(r, "pooled_delta_mae", 4))
        # Check all Burr XII KS occurrences (including tabular rows) and ablation signs
        burr_ks = formatted(fit["burr12"], "discrete_ks", 4)
        a_mae = formatted(a, "pooled_mae", 4)
        c_rmse = formatted(c, "pooled_rmse", 4)
        burr_ks_hits = re.findall(r"Burr(?:\s+Type)?\s+XII[^\n]{0,120}?KS\s*=\s*([\d.]+)", doc)
        burr_row_hits = re.findall(r"Burr(?:\s+Type)?\s+XII[^\n&]*&\s*\d+\s*&[^\n&]*&[^\n&]*&\s*([\d.]+)\s*&", doc)
        all_burr_ks = burr_ks_hits + burr_row_hits
        check(bool(all_burr_ks) and all(v == burr_ks for v in all_burr_ks),
              f"{label}: Burr XII all KS occurrences must equal {burr_ks}, got {all_burr_ks}")
        if label == "slides":
            check(bool(burr_row_hits) and all(v == burr_ks for v in burr_row_hits),
                  f"slides: Burr XII table KS row must equal {burr_ks}, got {burr_row_hits}")
            burr_aic_1 = formatted(fit["burr12"], "aic", 1)
            burr_aic_hits = (
                re.findall(r"Burr(?:\s+Type)?\s+XII[^\n]{0,80}?AIC\s*=\s*([\d.]+)", doc)
                + re.findall(r"Burr(?:\s+Type)?\s+XII[^\n&]*&\s*\d+\s*&[^\n&]*&\s*([\d.]+)\s*&", doc)
            )
            check(len(burr_aic_hits) >= 2 and all(v == burr_aic_1 for v in burr_aic_hits),
                  f"slides: all Burr XII AIC occurrences must equal {burr_aic_1}, got {burr_aic_hits}")
        check(re.search(rf"LightGBM[^\n]{{0,120}}bậc A[^\n]{{0,120}}{re.escape(a_mae)}", doc) is not None,
              f"{label}: LightGBM A label-bound MAE {a_mae}")
        check(re.search(rf"(?:bậc C|đồng trú C|B_dynamic[^\n]{{0,20}}C)[^\n]{{0,140}}{re.escape(c_rmse)}|{re.escape(c_rmse)}[^\n]{{0,80}}(?:bậc C|đồng trú C)", doc) is not None,
              f"{label}: LightGBM C label-bound RMSE {c_rmse}")
        if label == "main":
            rq2_sec = doc.split(r"\subsectionRQ3: Mở rộng")[0].split(r"\subsectionRQ2: Hiệu năng")[-1]
            check(re.search(rf"LightGBM[^\n]{{0,120}}bậc lịch sử nội tại A[^\n]{{0,140}}{re.escape(a_mae)}", rq2_sec) is not None,
                  f"main RQ2: LightGBM A label-bound MAE {a_mae}")
            main_concl = doc.split(r"\sectionKết luận")[-1]
            check(re.search(rf"Pooled\\?\s*MAE\s*=\s*{re.escape(a_mae)}\s*ms", main_concl) is not None,
                  f"main conclusion: LightGBM A Pooled MAE must equal {a_mae}")
            check(re.search(rf"Pooled\\?\s*RMSE[^\n]{{0,60}}{re.escape(c_rmse)}\s*ms", main_concl) is not None,
                  f"main conclusion: LightGBM C Pooled RMSE must equal {c_rmse}")
            # Verify signed pooled_delta_mae and holm_p in main RQ2 section
            for r in rows("rq2_ablation_tests"):
                if r["model_name"] != "lightgbm" or (r["base_set"], r["extended_set"]) not in {("A", "A_id"), ("B_dynamic", "C")}:
                    continue
                val = float(r["pooled_delta_mae"])
                signed = f"{val:+.4f}" if val > 0 else f"{val:.4f}"
                wrong = f"{-val:+.4f}" if -val > 0 else f"{-val:.4f}"
                check(re.search(rf"{re.escape(signed)}\s*ms", rq2_sec) is not None,
                      f"main RQ2 signed delta {r['base_set']}->{r['extended_set']}: expected {signed}")
                check(re.search(rf"{re.escape(wrong)}\s*ms", rq2_sec) is None,
                      f"main RQ2 inverted sign {r['base_set']}->{r['extended_set']}: unexpected {wrong}")
                if (r["base_set"], r["extended_set"]) == ("B_dynamic", "C"):
                    hp = f"{float(r['holm_p']):.4f}"
                    check(re.search(rf"p_Holm\s*=\s*{re.escape(hp)}", rq2_sec) is not None,
                          f"main RQ2 B_dynamic->C holm_p expected {hp}")
        if label == "slides":
            for r in rows("rq2_ablation_tests"):
                if r["model_name"] != "lightgbm" or (r["base_set"], r["extended_set"]) in {("A", "C"), ("A", "B")}:
                    continue
                val = float(r["pooled_delta_mae"])
                signed = f"{val:+.4f}" if val > 0 else f"{val:.4f}"
                pat = rf"{re.escape(r['base_set'])}\s*\\rightarrow\s*{re.escape(r['extended_set'])}[^\n]*?&\s*{re.escape(signed)}\s*ms"
                check(re.search(pat, doc) is not None,
                      f"slides ablation sign {r['base_set']}->{r['extended_set']}: expected {signed}")
        # A second occurrence outside the detailed tables must agree too.
        overview = doc.split(r"\sectionGiới thiệu")[0] if label == "main" else doc.split(r"\beginframe")[-1]
        require(label + " overview", overview, a_mae, c_rmse, burr_ks,
                formatted(corr["pagerank", "mean_mcr"], "spearman_rho", 4), gini, cohort)
    for (model, level), r in metrics.items():
        if model == "ridge" or model == "moving_average_30m":
            continue
        prefix = {"persistence": "Persistence", "moving_average_5m": "MovingAverage-5m",
                  "moving_average_15m": "MovingAverage-15m"}.get(model, "LightGBM -- " + level)
        line = next(line for line in slides.splitlines()
                    if prefix + " " in line and line.count("&") == 5)
        fields = ("pooled_mae", "pooled_rmse", "pooled_smape", "macro_mae", "spike_mae")
        expected = [formatted(r, k, p) for k, p in zip(fields, (4, 2, 2, 4, 4))]
        check(re.findall(r"\d+\.\d+", line.split("&", 1)[1]) == expected, prefix + " table")


def extension(main, slides, artifacts_root: Path | None = None):
    """Verify T39 metrics directly against rq2_evaluation_summary.json and across both docs."""
    art = artifacts_root or resolve_artifacts_root()
    t39_json = (art / "evaluation/rq2_evaluation_summary.json") if art else None
    if not (t39_json and t39_json.is_file()):
        errors.append("T39 source missing: artifacts/full12h/evaluation/rq2_evaluation_summary.json")
        return
    eval_data = json.loads(t39_json.read_text(encoding="utf-8-sig"))
    check(eval_data.get("scope_note") == "full_12h_production",
          f"RQ2 eval scope_note expected 'full_12h_production', got {eval_data.get('scope_note')}")
    check(eval_data.get("status") == "completed",
          f"RQ2 eval status expected 'completed', got {eval_data.get('status')}")
    check(eval_data.get("spike_threshold_source") == "validation",
          f"RQ2 spike_threshold_source expected 'validation', got {eval_data.get('spike_threshold_source')}")
    ext = eval_data.get("super_service_extension") or {}
    check(ext.get("available") is True, "T39 super_service_extension not available in JSON")
    check(abs(float(ext.get("alert_quantile", -1)) - 0.9) < 1e-6, "T39 alert_quantile expected 0.9")
    check(ext.get("rpctype_filter") == "rpc", "T39 rpctype_filter expected 'rpc'")
    check(ext.get("observation_side_used") == "callee_rt_ms", "T39 observation_side_used expected 'callee_rt_ms'")
    report = main.split("Ở nhánh mở rộng T39")[1].split(r"\subsectionRQ3:")[0]
    frame = slides.split(r"\beginalertblockMở rộng T39")[1].split(r"\endalertblock")[0]
    for label, body in (("main", report), ("slides", frame)):
        require(label + " T39", body, "hypothetical_slo_threshold", "callee_rt_ms", "P95")
        check(re.search(r"không (?:phải|gọi là|đại diện) SLA|cam kết SLA", main) is not None if label == "main" else re.search(r"không (?:phải|gọi là) SLA (?:của )?Alibaba", body) is not None,
              label + " T39 SLA boundary")
    q_pct = int(round(float(ext["alert_quantile"]) * 100))
    check(re.search(rf"phân vị {q_pct}% (?:của tập )?Train", report, re.I) is not None, f"main T39 Train P{q_pct}")
    check(re.search(rf"Train P{q_pct}", frame) is not None, f"slides T39 Train P{q_pct}")
    all_train_p = re.findall(r"Train P(\d+)", slides)
    check(bool(all_train_p) and all(int(p) == q_pct for p in all_train_p),
          f"slides: all Train P-quantile mentions must be Train P{q_pct}, got {all_train_p}")
    expected_t39 = {
        "super_services": (str(int(ext["super_service_count"])), r"(\d+) super-services", r"(\d+) super-services"),
        "train_rows": (str(int(ext["train_rows"])), r"(\d+) dòng (?:huấn luyện|Train)", None),
        "test_rows": (str(int(ext["test_rows"])), r"(\d+) dòng (?:kiểm thử|Test)", r"(\d+) dòng Test"),
        "mean_calls": (f"{float(ext['mean_calls_per_service_minute']):.2f}", r"trung bình ([\d.]+) lời gọi", r"TB ([\d.]+) cuộc gọi"),
        "ci_half": (f"{float(ext['binomial_p95_prob_ci_halfwidth']):.4f}", r"\\pm\s*([\d.]+)", r"\\pm\s*([\d.]+)"),
        "p95_mae": (f"{float(ext['p95_mae_ms']):.4f}", r"MAE = ([\d.]+)", r"MAE = ([\d.]+)"),
        "p95_rmse": (f"{float(ext['p95_rmse_ms']):.4f}", r"RMSE = ([\d.]+)", r"RMSE = ([\d.]+)"),
        "pr_auc": (f"{float(ext['alert_pr_auc']):.4f}", r"PR-AUC = ([\d.]+)", r"PR-AUC = ([\d.]+)"),
        "precision": (f"{float(ext['alert_precision']):.4f}", r"Precision = ([\d.]+)", None),
        "recall": (f"{float(ext['alert_recall']):.4f}", r"Recall = ([\d.]+)", None),
        "f1": (f"{float(ext['alert_f1']):.4f}", r"F1 = (\d+\.\d+)", r"F1 ([\d.]+)"),
        "pos_rate": (f"{float(ext['alert_positive_rate'])*100:.2f}", r"(?:kiểm thử|dương thực tế)[^\d]{0,12}([\d.]+)%", r"dương ([\d.]+)%"),
        "alert_rate": (f"{float(ext['alert_rate'])*100:.2f}", r"(?:ở mức|phát cảnh báo)[^\d]{0,12}([\d.]+)%", r"Alert Rate ([\d.]+)%"),
    }
    for name, (exp_val, main_pat, slide_pat) in expected_t39.items():
        m_hit = re.search(main_pat, report)
        check(m_hit is not None and m_hit[1] == exp_val,
              f"main T39 {name}: expected {exp_val}, got {m_hit[1] if m_hit else None}")
        if slide_pat:
            s_hit = re.search(slide_pat, frame)
            check(s_hit is not None and s_hit[1] == exp_val,
                  f"slides T39 {name}: expected {exp_val}, got {s_hit[1] if s_hit else None}")
    for body in (main, slides):
        counts = re.findall(r"(\d+) super-services", body, re.I)
        check(counts and set(counts) == {str(int(ext["super_service_count"]))}, "T39 service count")
    # Also verify T39 P95 MAE and PR-AUC in main conclusion
    main_concl = main.split(r"\sectionKết luận")[-1]
    exp_p95_mae = f"{float(ext['p95_mae_ms']):.4f}"
    exp_pr_auc = f"{float(ext['alert_pr_auc']):.4f}"
    check(re.search(rf"P95\\?\s*MAE\s*=\s*{re.escape(exp_p95_mae)}", main_concl) is not None,
          f"main conclusion T39 P95 MAE expected {exp_p95_mae}")
    check(re.search(rf"PR-AUC\s*=\s*{re.escape(exp_pr_auc)}", main_concl) is not None,
          f"main conclusion T39 PR-AUC expected {exp_pr_auc}")


def benchmarks(main, slides, artifacts_root: Path | None = None):
    summary = list(rows("rq3_benchmark_summary"))
    art = artifacts_root or resolve_artifacts_root()
    eq_json = (art / "benchmarks/rq3_equivalence_check.json") if art else None
    if eq_json and eq_json.is_file():
        eq_data = json.loads(eq_json.read_text(encoding="utf-8-sig"))
        check(isinstance(eq_data, list) and len(eq_data) == 12 and
              all(c.get("passed") is True and not c.get("mismatches") for c in eq_data),
              "RQ3 rq3_equivalence_check.json: expected 12/12 passed with 0 mismatches")

    def key(r):
        return r["mode"], r["workload"], r["engine"], r["fraction"], r["cores"]

    # The TeX exports round raw measurements directly. CSV precision can
    # put a measurement exactly on a half-step at the displayed precision.
    published = {}
    for mode, name in (("size_scaling", "rq3_benchmark_summary"),
                       ("core_scaling", "rq3_core_scaling_summary")):
        for line in read(TABLES / (name + ".tex")).splitlines():
            if not line.startswith(("duckdb &", "spark &", "pandas &")):
                continue
            parts = line.replace(r"\_", "_").rstrip("\\ ").split(" & ")
            engine, workload = parts[:2]
            if mode == "size_scaling":
                frac, cores = str(float(parts[2])), parts[3]
                values = parts[4:8]
            else:
                frac, cores = "1.0", parts[2]
                values = parts[3:7]
            published[mode, workload, engine, frac, cores] = values, parts[-1], parts[-2]

    index = {key(r): r for r in summary}
    check(len(summary) == len(index) == 52 and
          Counter(r["status"] for r in summary) == {"ok": 45, "oom": 7}, "RQ3 coverage")
    fields = ("t_init_sec", "t_exec_median_sec", "peak_rss_mb", "spill_mb")
    check(index.keys() == published.keys(), "RQ3 TeX coverage")
    for ident, r in index.items():
        values, status, speed = published[ident]
        check(status == r["status"] and (not r["speedup"] or speed == r["speedup"]),
              f"TeX status/speedup {ident}")
        for field, value, tolerance in zip(fields, values, (.00055, .00055, .055, .055)):
            if r[field] in ("", "NA"):
                check(value == (r[field] or "--"), f"missing {field} {ident}")
            else:
                check(abs(float(value) - float(r[field])) <= tolerance + 1e-9,
                      f"TeX {field} {ident}")
    groups = defaultdict(list)
    durations = defaultdict(list)
    for r in rows("rq3_benchmark_raw"):
        if r["status"] == "ok":
            cell = index[key(r)]
            check(cell["status"] == "ok" and cell["row_count"] == r["row_count"],
                  f"raw vs summary {key(r)}")
            groups[r["workload"], r["fraction"]].append(r)
            durations[key(r)].append(float(r["duration_sec"]))
    check(len(groups) == 12 and len(durations) == 45, "raw equivalence coverage")
    for ident, times in durations.items():
        check(abs(median(times) - float(index[ident]["t_exec_median_sec"])) <= .000051,
              f"raw median {ident}")
    for group, samples in groups.items():
        check(len({r["engine"] for r in samples}) >= 2 and
              len({r["row_count"] for r in samples}) == 1 and
              all(math.isclose(float(r["checksum"]), float(samples[0]["checksum"]),
                               rel_tol=1e-6) for r in samples), f"equivalence {group}")
    # RQ3 summary and core_scaling tables are embedded directly in Vietnamese IEEE format in main.tex
    rq3_sec_body = main.split(r"\subsectionRQ3: Mở rộng")[1].split(r"\sectionThảo luận")[0]
    for task, workload in WORK.items():
        for frac in ("0.1", "0.25", "0.5", "1.0"):
            pd = index["size_scaling", workload, "pandas", frac, "1"]
            oom = frac == "1.0" or (task != "Edges" and frac != "0.1")
            check(pd["status"] == ("oom" if oom else "ok"), f"Pandas {task} {frac}")
        for engine in ("DuckDB", "Spark"):
            label = f"{task} & {engine}"
            r = index["size_scaling", workload, engine.lower(), "1.0", "4"]
            nums = published[key(r)][0].copy()
            nums[1] = formatted(r, fields[1], 2)
            require("slide 13", slides, " & ".join([label, *nums]), r["row_count"])
            nums[1] = published[key(r)][0][1]
            require("main " + label, rq3_sec_body, *nums)
            require("main " + label, main, r["row_count"])
            if task == "Metrics":
                continue
            short = formatted(r, fields[1], 2)
            for doc in (main, slides):
                check(doc.count(short) >= 2, f"{label}: summary timing {short}")
            core = [index["core_scaling", workload, engine.lower(), "1.0", str(n)]
                    for n in (1, 2, 4, 8)]
            for cell in core:
                ratio = float(core[0][fields[1]]) / float(cell[fields[1]])
                check(abs(float(cell["speedup"]) - ratio) <= .00051, label + " speedup")
            require("slide 14", slides, " & ".join([label, core[2]["speedup"], core[3]["speedup"]]))
            require(label, main, core[3]["speedup"], formatted(core[0], fields[1], 3))
            require(label + " abstract", main.split(r"\sectionGiới thiệu")[0], core[3]["speedup"], short)
            require(label + " conclusion", main.split(r"\sectionKết luận")[-1], short)
            if task != "Join" or engine != "Spark":
                require(label + " 8 cores", main, published[key(core[3])][0][1])
            if task == "Join" and engine == "Spark":
                for doc in (main, slides):
                    for cell in core[2:]:
                        require("Spark saturation", doc, formatted(cell, fields[1], 2),
                                formatted(cell, fields[2], 1), formatted(cell, fields[3], 1))
    # Label-bound Abstract, RQ3 Join paragraph, Slide 12 frame, and Slide 17 conclusion checks
    abstract = main.split(r"\sectionGiới thiệu")[0]
    d_edge = index["size_scaling", "aggregate_edges", "duckdb", "1.0", "4"]
    s_edge = index["size_scaling", "aggregate_edges", "spark", "1.0", "4"]
    d_join = index["size_scaling", "join_metrics_resources_host", "duckdb", "1.0", "4"]
    s_join = index["size_scaling", "join_metrics_resources_host", "spark", "1.0", "4"]
    d_met = index["size_scaling", "aggregate_metrics", "duckdb", "1.0", "4"]
    d_edge_c8 = index["core_scaling", "aggregate_edges", "duckdb", "1.0", "8"]
    s_edge_c8 = index["core_scaling", "aggregate_edges", "spark", "1.0", "8"]
    d_join_c8 = index["core_scaling", "join_metrics_resources_host", "duckdb", "1.0", "8"]
    s_join_c4 = index["core_scaling", "join_metrics_resources_host", "spark", "1.0", "4"]
    s_join_c8 = index["core_scaling", "join_metrics_resources_host", "spark", "1.0", "8"]
    check(re.search(r"gồm 45 ok và 7 oom", abstract) is not None, "main abstract: 45 ok and 7 oom")
    check(re.search(
        rf"DuckDB 2\.0\.1 tổng hợp cạnh trong {formatted(d_edge, 't_exec_median_sec', 2)} s với RSS {formatted(d_edge, 'peak_rss_mb', 1)} MB, "
        rf"còn PySpark 4\.1\.4 cần {formatted(s_edge, 't_exec_median_sec', 2)} s và {formatted(s_edge, 'peak_rss_mb', 1)} MB",
        abstract,
    ) is not None, "main abstract: DuckDB/Spark edge timing & RSS order")
    check(re.search(
        rf"thời gian ghép đa bảng tương ứng là {formatted(d_join, 't_exec_median_sec', 2)} s và {formatted(s_join, 't_exec_median_sec', 2)} s",
        abstract,
    ) is not None, "main abstract: DuckDB/Spark join timing order")
    check(re.search(
        rf"tốc độ tổng hợp cạnh tăng {re.escape(d_edge_c8['speedup'])}\\times với DuckDB và {re.escape(s_edge_c8['speedup'])}\\times với Spark",
        abstract,
    ) is not None, "main abstract: DuckDB/Spark edge speedup order")
    check(re.search(
        rf"với phép ghép, DuckDB đạt {re.escape(d_join_c8['speedup'])}\\times ở 8 lõi, còn Spark giảm từ {re.escape(s_join_c4['speedup'])}\\times ở 4 lõi xuống {re.escape(s_join_c8['speedup'])}\\times ở 8 lõi",
        abstract,
    ) is not None, "main abstract: DuckDB/Spark join speedup order")
    meth_rq3 = main.split(r"\subsectionRQ3: Giao thức")[1].split(r"\sectionKết quả")[0]
    check(re.search(r"RSS toàn cây tiến trình[^\n]{0,50}25 ms", meth_rq3) is not None,
          "main Method RQ3: RSS 25 ms polling")
    check(re.search(r"Toàn bộ 52/52 cấu hình", rq3_sec_body) is not None, "main RQ3: 52/52 configs")
    check(re.search(r"đạt 12/12 PASS", rq3_sec_body) is not None, "main RQ3: equivalence 12/12 PASS")
    rq3_join = rq3_sec_body.split("Ghép đa bảng metrics--container--host")[1].split("Tổng hợp cạnh đồ thị")[0]
    check(re.search(
        rf"DuckDB khởi tạo trong {published[key(d_join)][0][0]} s và thực thi trong {published[key(d_join)][0][1]} s[^\n]*?"
        rf"PySpark \(t_init = {published[key(s_join)][0][0]} s, t_exec = {published[key(s_join)][0][1]} s",
        rq3_join,
    ) is not None, "main RQ3 join: DuckDB vs Spark timing order")
    frames = slides.split(r"\beginframe")
    slide12 = next((f for f in frames if "Hai phép đo độc lập" in f), "")
    check(bool(slide12), "slides: locate Slide 12 frame")
    check(re.search(rf"Metrics dịch vụ--phút\s*&\s*{re.escape(d_met['row_count'])}\s*dòng", slide12) is not None,
          "slide 12: metrics row_count binding")
    check(re.search(rf"Join sau gom 30 s về 60 s\s*&\s*{re.escape(d_join['row_count'])}\s*dòng", slide12) is not None,
          "slide 12: join row_count binding")
    check(re.search(rf"Cạnh dịch vụ\s*&\s*{re.escape(d_edge['row_count'])}\s*dòng", slide12) is not None,
          "slide 12: edges row_count binding")
    check(re.search(r"Đo RSS cây tiến trình mỗi 25 ms", slide12) is not None, "slide 12: RSS 25 ms polling")
    slide14 = next((f for f in frames if "Tăng số lõi trên toàn bộ dữ liệu" in f), "")
    check(bool(slide14), "slides: locate Slide 14 frame")
    check(re.search(
        rf"{formatted(s_join_c4, 't_exec_median_sec', 2)}[^\n]{{0,25}}{formatted(s_join_c8, 't_exec_median_sec', 2)}",
        slide14,
    ) is not None, "slide 14: Spark join 4c->8c timing")
    slide17 = frames[-1]
    check(re.search(
        rf"cạnh \({formatted(d_edge, 't_exec_median_sec', 2)} so với {formatted(s_edge, 't_exec_median_sec', 2)} s\) và "
        rf"join \({formatted(d_join, 't_exec_median_sec', 2)} so với {formatted(s_join, 't_exec_median_sec', 2)} s\)",
        slide17,
    ) is not None, "slide 17: edges and join DuckDB vs Spark timings")
    require("report storage", main, "5 cấu hình ghép đa bảng của Spark", "39 cấu hình gốc",
            "12 cấu hình Spark", "0 lượt timeout", "0 lỗi không xác định")
    require("slides storage", slides, "5 lượt join Spark", "39 cấu hình gốc",
            "12 cấu hình Spark")
    require("dashboard", slides, "19 bảng", "4 KPI", "Configurations 52", "OK 45",
            "OOM 7", "Equivalence 12/12")


def audit_sources(main_src: str, slides_src: str, artifacts_root: Path | None = None) -> list[str]:
    errors.clear()
    try:
        main = normalize_doc("main.tex", main_src)
        slides = normalize_doc("slides_ie212_final.tex", slides_src)
        forecasts(main, slides)
        extension(main, slides, artifacts_root=artifacts_root)
        benchmarks(main, slides, artifacts_root=artifacts_root)
    except (OSError, ValueError, KeyError, StopIteration, AttributeError, IndexError,
            TypeError, ZeroDivisionError, csv.Error) as exc:
        errors.append(f"Missing or malformed input: {type(exc).__name__} {exc}")
    return list(errors)


def self_test() -> int:
    main_src = read(DOCS / "main.tex")
    slides_src = read(DOCS / "slides_ie212_final.tex")
    base_errs = audit_sources(main_src, slides_src)
    if base_errs:
        print(f"SELF_TEST_BASE_FAIL: {base_errs}", file=sys.stderr)
        return 1
    mutations = [
        ("swap_abstract_duckdb_spark", main_src.replace("17{,}22", "__X__").replace("40{,}93", "17{,}22").replace("__X__", "40{,}93"), slides_src, None),
        ("swap_abstract_edge_speedup", main_src.replace("4{,}042", "__S__").replace("3{,}885", "4{,}042").replace("__S__", "3{,}885"), slides_src, None),
        ("swap_ch6_join_duckdb_spark", main_src.replace("516{,}356", "__J__").replace("1.014{,}953", "516{,}356").replace("__J__", "1.014{,}953"), slides_src, None),
        ("corrupt_abstract_rss", main_src.replace("337{,}1", "999{,}9", 1), slides_src, None),
        ("corrupt_abstract_45_to_44", main_src.replace("gồm $45\\text{ ok}$", "gồm $44\\text{ ok}$", 1), slides_src, None),
        ("flip_ch5_delta_mae_sign", main_src.replace("+0{,}0497", "-0{,}0497", 1), slides_src, None),
        ("stale_5gb_tex_spacing", main_src + "\n% ok\n5\\,\\text{GB}\n", slides_src, None),
        ("stale_50gb_decimal", main_src, slides_src.replace("ngân sách 6 GB", "ngân sách 5.0 GB", 1), None),
        ("stale_590gb_trailing_zero", main_src + "\n5.90 GB\n", slides_src, None),
        ("stale_50160s_trailing_zero", main_src + "\n50.160 s\n", slides_src, None),
        ("stale_25710s_trailing_zero", main_src + "\n25.710 s\n", slides_src, None),
        ("stale_52260x_trailing_zero", main_src + "\n5.2260x\n", slides_src, None),
        ("stale_5888_tex_spacing", main_src + "\n5\\,888 MB\n", slides_src, None),
        ("stale_1800s_tex_spacing", main_src + "\n1\\,800 s\n", slides_src, None),
        ("stale_100pct_join_timeout", main_src + "\n100\\% join timeout\n", slides_src, None),
        ("stale_100pct_colon_join_timeout", main_src + "\n100\\%: join timeout\n", slides_src, None),
        ("unc_share_path", main_src + "\n\\\\fileserver\\share\\Users\\foo\n", slides_src, None),
        ("unc_in_latex_path", main_src + "\n\\path{\\\\fileserver\\share\\data}\n", slides_src, None),
        ("cite_optional_arg", main_src + "\n\\cite[p. 1]{other}\n", slides_src, None),
        ("cite_space_before_brace", main_src + "\n\\cite {other}\n", slides_src, None),
        ("bibitem_space_before_brace", main_src + "\n\\bibitem {other}\n", slides_src, None),
        ("main_ch3_rss_99ms", main_src.replace("PySpark) mỗi $25\\text{ ms}$", "PySpark) mỗi $99\\text{ ms}$", 1), slides_src, None),
        ("main_ch5_holm_p_corrupt", main_src.replace("0{,}0528", "0{,}0028", 1), slides_src, None),
        ("main_ch6_51_of_52", main_src.replace("Toàn bộ $52/52$ cấu hình", "Toàn bộ $51/52$ cấu hình", 1), slides_src, None),
        ("main_ch6_equiv_10_of_12", main_src.replace("đạt $12/12\\text{ PASS}$", "đạt $10/12\\text{ PASS}$", 1), slides_src, None),
        ("main_concl_mae_corrupt", main_src.split(r"\section{Kết luận")[0] + r"\section{Kết luận" + main_src.split(r"\section{Kết luận")[1].replace("4{,}3230", "9{,}3230", 1), slides_src, None),
        ("t39_precision_corrupt", main_src.replace("0{,}0408", "0{,}9999"), slides_src, None),
        ("t39_conclusion_p95_mae_corrupt", main_src.split(r"\section{Kết luận")[0] + r"\section{Kết luận" + main_src.split(r"\section{Kết luận")[1].replace("22{,}9643", "29{,}9999", 1), slides_src, None),
        ("t39_conclusion_pr_auc_corrupt", main_src.split(r"\section{Kết luận")[0] + r"\section{Kết luận" + main_src.split(r"\section{Kết luận")[1].replace("0{,}0791", "0{,}9999", 1), slides_src, None),
        ("t39_missing_artifact", main_src, slides_src, ROOT / "__nonexistent_artifacts__"),
        ("slide_burr_ks_corrupt", main_src, slides_src.replace("0.0255", "0.7777", 1), None),
        ("slide_burr_aic_corrupt", main_src, slides_src.replace("13,015,464.7", "99,999,999.7", 1), None),
        ("slide10_delta_mae_flip_sign", main_src, slides_src.replace("+0.0497 ms", "-0.0497 ms", 1), None),
        ("slide11_train_p90_to_p95", main_src, slides_src.replace("Train P90", "Train P95", 1), None),
        ("slide16_train_p90_to_p99", main_src, slides_src.replace("(Train P90)", "(Train P99)", 1), None),
        ("slide12_swap_metrics_join_rows", main_src, slides_src.replace("843,160", "__R__").replace("841,996", "843,160").replace("__R__", "841,996"), None),
        ("slide12_rss_single_99ms", main_src, slides_src.replace("Đo RSS cây tiến trình mỗi 25 ms", "Đo RSS cây tiến trình mỗi 99 ms", 1), None),
        ("slide14_spark_786_corrupt", main_src, slides_src.replace("786.65", "999.99", 1), None),
        ("slide17_edges_swap", main_src, slides_src.replace("cạnh (17.22 so với 40.93 s)", "cạnh (40.93 so với 17.22 s)", 1), None),
        ("slide17_spark_join_corrupt", main_src, slides_src.replace("1,014.95 s)", "9,014.95 s)"), None),
    ]
    failed = []
    for name, m_s, s_s, art_override in mutations:
        errs = audit_sources(m_s, s_s, artifacts_root=art_override)
        if not errs:
            failed.append(name)
    if failed:
        print(f"SELF_TEST_MUTATION_MISSED: {failed}", file=sys.stderr)
        return 1
    print(f"SELF_TEST_PASS: {len(mutations)}/{len(mutations)} mutations caught")
    return 0


def run():
    errs = audit_sources(read(DOCS / "main.tex"), read(DOCS / "slides_ie212_final.tex"))
    for error in errs:
        print(error, file=sys.stderr)
    print(f"AUDIT_REPORT_NUMBERS: {len(errs)} UNMATCHED")
    return int(bool(errs))


if __name__ == "__main__":
    if "--self-test" in sys.argv:
        sys.exit(self_test())
    sys.exit(run())
