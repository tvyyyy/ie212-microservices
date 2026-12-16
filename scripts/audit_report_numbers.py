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
    # Preserve TeX argument boundaries for the label scan, including block titles.
    label_text = re.sub(r"[{}$~]", " ", body)
    body = re.sub(r"\\(?:,|;|quad|qquad| )", " ", body)
    body = re.sub(r"\\(?:textbf|texttt|mathrm|text|emph|textit)\{", "", body)
    body = re.sub(r"[{}$]", "", body).replace("~", " ")
    body = re.sub(r"[ \t]+", " ", body)
    for n, line in enumerate(body.splitlines(), 1):
        for match in LEGACY.finditer(line):
            errors.append(f"{filename}:{n}: stale {match[0]}")
    if filename == "main.tex":
        require(filename, body, "10 phút", "8 bảng", "Iceberg REST", "Bronze OSS Parquet",
                "tập lời gọi chính tắc", "200 phân vùng CASPER", "P95 trên tập validation",
                "6 GiB", "7066", "1.15", "52/52", "12/12 trường hợp",
                "45 cấu hình thành công", "7 cấu hình hết bộ nhớ")
        return body
    frames = body.split(r"\beginframe")
    check(len(frames) == 18 and body.count(r"\endframe") == 17, "slides: expected 17 frames")
    require("slide 3", frames[3], "mẫu 10 phút", "8 bảng Silver", "Iceberg REST",
            "Bronze OSS Parquet", "tập lời gọi chính tắc", "tập bản ghi mơ hồ",
            "bảng kiểm định trace", "200 phân vùng CASPER")
    require("slide 4", frames[4], "cờ nghi vấn chỉ số HTTP", "tải container đồng trú",
            "Không trừ tổng CPU container khỏi CPU máy chủ")
    require("slide 6", frames[6], "HTTP chiếm 100% ở độ sâu 1",
            r"Hình 8b của Luo chỉ xét độ sâu \ge 2")
    require("slide 11", frames[11], "Ngưỡng đột biến P95 (Val) theo dịch vụ",
            r"vùng đột biến (\ge P95 trên Val theo dịch vụ)")
    require("slide 15", frames[15], "Dashboard Streamlit 4 tab offline",
            "Kiểm tra chống rò rỉ dữ liệu", "Kiểm tra đồng nhất khóa dự báo",
            "Kiểm toán toàn bộ hiện vật")
    internal = re.compile(
        r"\bT(?:06|10|14|16|36|39|45[abc])\b|375 passed|5 skipped|4 kiểm thử PySpark|POSIX|"
        r"run_id|providerRPC_MCR|full_12h_production|data_quality_v1|bronze_manifest|source_row_offset|--upload-s3|"
        r"calls_(?:canonical|ambiguous)|trace_validation|http_metric_suspect|coloc_other_|"
        r"Val-P95|hypothetical_slo_threshold|callee_rt_ms|container_linux_filesystem|host_bind_mount_drvfs|"
        r"\b(?:25|500)\s*ms\b|14400|39 cấu hình gốc|12 cấu hình Spark|Issue\s*\\?#(?:119|120)|"
        r"full_graph|stateless_only|DistributeSinks|mean_mcr|mean_rt_ms|node_cpu|container_cpu|"
        r"expm1|log1p|traceid|rpctype|service_id_code|rt_(?:lag|roll)_|train_service_|window_progress|"
        r"\.(?:parquet|md|json)\b|\b(?:ok|oom)\b", re.I)
    visible = "\n".join(frame.replace("OK 45, OOM 7", "", 1) if i == 15 else frame
                        for i, frame in enumerate(label_text.split(r"\begin frame ")))
    for match in internal.finditer(visible):
        errors.append(f"slides: internal label {match[0]}")
    # These immutable PNGs have implementation labels in their top margin and,
    # for feature importance, on the left axis. Verify the actual clipping options.
    for page, stem, left in ((5, "luo_fig3a_callgraph_size_burr_fit", "0"),
                             (5, "luo_fig3b_callgraph_depth_cdf", "0"),
                             (7, "luo_fig4_degree_4curves", "0"),
                             (11, "rq2_feature_importance_top15", "87.84bp")):
        suffix = f"trim={left} 0 0 19bp,clip]../reports/figures/{stem}.png"
        check(frames[page].count(suffix) == 1 and body.count(stem + ".png") == 1,
              f"slide {page}: check clipping of {stem}")
    check(r"\put(288,100){\color{white}\rule{12\unitlength}{520\unitlength}}" in source,
          "slide 11: feature axis mask")
    expected_slide11_labels = [
        "Độ trễ trung bình", "Trung bình 5 phút", "Mã dịch vụ", "Cực đại 5 phút",
        "Trung bình 30 phút", "Trung vị dịch vụ (Train)", "Độ trễ trước 1 phút",
        "Trung bình 15 phút", "Độ lệch chuẩn 15 phút", "Độ lệch chuẩn 5 phút",
        "Độ trễ trước 2 phút", "Cực đại 15 phút", "Độ trễ trước 5 phút",
        "Độ lệch chuẩn 30 phút", "Vị trí trong cửa sổ",
    ]
    actual_slide11_labels = re.findall(r"\\makebox\(0,0\)\[r\]\{([^}]+)\}", source)
    check(actual_slide11_labels == expected_slide11_labels,
          f"slide 11: feature labels order/text mismatch: {actual_slide11_labels}")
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


def check_printed_results(doc, slide, fit, metrics):
    """Bind reported values to a unique table row, including signs and exponents."""
    label = "slides" if slide else "main"
    table = [line.strip().rstrip("\\ ").split(" & ") for line in doc.splitlines() if " & " in line]

    def find(pattern, count, source=table):
        matches = [cells for cells in source if len(cells) == count and re.search(pattern, cells[0])]
        check(len(matches) == 1, f"{label}: expected one row for {pattern}")
        return matches[0] if len(matches) == 1 else [""] * count

    def compare(tag, cells, expected):
        for cell, (field, value) in zip(cells, expected.items(), strict=True):
            check(cell.replace(",", ".").removesuffix("%") == value,
                  f"{label} {tag} {field}: {cell} vs {value}")

    for model, title in (("burr12", "Burr Type XII"), ("lognormal", "Discretized LogNormal"),
                         ("exponential", "Discretized Exponential"), ("discrete_powerlaw", "Discrete Power-Law")):
        r = fit[model]
        cells = find(title, 6)
        compare(model, cells[1:5], {f: formatted(r, f, n) for f, n in (
            ("n_params", 0), ("log_likelihood", 1 if slide else 2),
            ("aic", 1 if slide else 2), ("discrete_ks", 4))})

    params = dict(item.split("=") for item in fit["burr12"]["params"].split("; "))
    c, k, scale = (params[key] for key in ("c", "k", "lambda"))
    burr = find("Burr Type XII", 6)
    expected_params = (rf"c={c}, k={k}, \lambda={scale}" if slide
                       else rf"c={c}, \lambda={scale}, k={k}")
    check(burr[5].partition(" (Luo:")[0] == expected_params, f"{label}: Burr XII parameters")
    tier_table = table
    if slide:
        frames = doc.split(r"\beginframe")
        require("slide 5", frames[5], expected_params)
        require("slide 6", frames[6], rf"Burr XII (c, \lambda, k) & "
                f"{float(c):.2f}, {float(scale):.2f}, {float(k):.2f} &")
        frame = frames[8]
        tier_table = [line.strip().rstrip("\\ ").split(" & ") for line in frame.splitlines() if " & " in line]
    else:
        require("main Burr", doc, rf"Tham số Burr XII (c, \lambda, k) & {c}; {scale}; {k} &")
    for r in rows("rq1_centrality_tier_telemetry"):
        tier, pct, _ = r["tier"].split("_")
        pct = pct.replace("pct", "%")
        cells = find(tier.title() + " " + pct + " PageRank" if slide else "^Nhóm " + pct, 8, tier_table)
        expected = {f: formatted(r, f, n) for f, n in (
            ("service_count", 0), ("median_pagerank", 6), ("mean_mcr", 2), ("median_mcr", 2),
            ("mean_rt_ms", 2 if slide else 3), ("median_rt_ms", 2 if slide and tier != "middle" else 3),
            ("mean_cpu", 4), ("mean_mem", 4))}
        if slide:
            for field in ("mean_rt_ms", "median_rt_ms"):
                expected[field] += " ms"
        values = cells[1:7] + cells[7].split(" / ")
        check(len(values) == len(expected), f"{label}: {tier} column count")
        if len(values) == len(expected):
            compare(r["tier"], values, expected)

    for (model, level), r in metrics.items():
        if slide and model in {"ridge", "moving_average_30m"}:
            continue  # Only a Ridge range is shown on the slides.
        if model in {"ridge", "lightgbm"}:
            title = "Ridge" if model == "ridge" else "LightGBM"
            if slide:
                cells = find(r"LightGBM -- " + level + r"\b", 6)
            else:
                matches = [c for c in table if len(c) == 7 and title in c[0]
                           and c[1].split(" ")[0] == level]
                check(len(matches) == 1, f"{label} {model} {level}: missing or duplicate row")
                if len(matches) != 1:
                    continue
                cells = matches[0]
        else:
            title = model.replace("moving_average_", "MovingAverage-").replace("persistence", "Persistence")
            cells = find("^" + title + "$", 6 if slide else 7)
        fields = ["pooled_mae", "pooled_rmse", "macro_mae", "spike_mae", "pooled_smape"]
        if slide:
            fields.insert(2, fields.pop())
        digits = (4, 2, 2, 4, 4) if slide else (4, 2, 2, 2, 2) if model == "ridge" else (4, 4, 4, 4, 2)
        compare(f"{model} {level}", cells[-5:], {f: formatted(r, f, n) for f, n in zip(fields, digits)})

    paired_table = table
    if slide:
        paired_table = [line.strip().rstrip("\\ ").split(" & ") for line in frames[10].splitlines()
                        if " & " in line]
    for r in rows("rq2_ablation_tests"):
        pair = r["base_set"], r["extended_set"]
        if r["model_name"] != "lightgbm" or (slide and pair in {("A", "C"), ("A", "B")}):
            continue
        pattern = pair[0] + r" \\(?:to|rightarrow) " + pair[1] + r"\b"
        cells = find(pattern, 5 if slide else 7, paired_table)
        n = r["n_paired_services"]
        if slide:
            require("slide 10", frames[10], f"Cặp Kiểm định (N={n}) &")
        else:
            require("main Wilcoxon", doc, f"Wilcoxon--Holm theo dịch vụ (N_svc = {n})")
        check(cells[4 if slide else 5] == f"{float(r['rank_biserial']):+.4f}",
              f"{label} {pair} rank-biserial")
        delta, low, high = (f"{float(r[f]):+.4f}" for f in
                            ("pooled_delta_mae", "boot_ci95_low", "boot_ci95_high"))
        check(cells[1].removesuffix(" ms") == delta, f"{label} {pair} signed delta MAE")
        check(cells[2] == f"[{low}, {high}]", f"{label} {pair} bootstrap CI")
        for field, cell in [("holm_p", cells[3 if slide else 4])] + (
                [] if slide else [("wilcoxon_p", cells[3])]):
            mantissa, exponent = f"{float(r[field]):.2e}".split("e")
            check(cell == rf"{mantissa}\times 10^{int(exponent)}", f"{label} {pair} {field}")


def check_result_prose(doc, rq2_sec, burr, corr, topology, split_counts):
    abstract = doc.partition(r"\beginabstract")[2].partition(r"\endabstract")[0]
    rq1 = doc.partition(r"\subsectionRQ1: Cấu trúc")[2].partition(r"\subsectionRQ2:")[0]
    for section, body in (("abstract", abstract), ("RQ1", rq1)):
        for metric, field, places in (("AIC", "aic", 2), ("KS", "discrete_ks", 4)):
            matches = re.findall(rf"Burr(?: Type)? XII[^\n&]{{0,300}}?\b{metric} = ([\d.]+)", body)
            count = 2 if section == "RQ1" and metric == "KS" else 1
            check(matches == [formatted(burr, field, places)] * count,
                  f"main {section}: Burr XII {metric}")

    pr_rt = corr["pagerank", "mean_rt_ms"]
    pr_rt_rho = formatted(pr_rt, "spearman_rho", 4)
    pr_rt_p = formatted(pr_rt, "p_holm", 4)
    check(re.search(rf"PageRank \(\\rho = {re.escape(pr_rt_rho)}, p_Holm = {re.escape(pr_rt_p)}\)", rq1) is not None,
          f"main RQ1: PageRank-RT correlation expected rho={pr_rt_rho}, p_Holm={pr_rt_p}")
    check(re.search(rf"đồ thị toàn phần & {re.escape(topology['count_primary'])} & {re.escape(topology['count_secondary'])} &", rq1) is not None,
          f"main RQ1 Table VII: full_graph nodes/edges expected {topology['count_primary']}/{topology['count_secondary']}")

    for split_name, expected_rows in split_counts.items():
        require(f"main RQ2 {split_name} rows", rq2_sec, f"{expected_rows} dòng {split_name}")

    prose = rq2_sec.partition("Vai trò của bậc kiểm soát")[2].splitlines()[0]
    for row in rows("rq2_ablation_tests"):
        base, extended = row["base_set"], row["extended_set"]
        if row["model_name"] != "lightgbm" or (base, extended) == ("A", "C"):
            continue
        if (base, extended) == ("B_dynamic", "C"):
            abs_delta = f"{abs(float(row['pooled_delta_mae'])):.4f}"
            check(re.search(rf"giảm {re.escape(abs_delta)} ms MAE so với B_dynamic", abstract) is not None,
                  f"main abstract: B_dynamic->C delta expected giảm {abs_delta} ms")
        pair = base + r" \to " + extended
        delta = f"{float(row['pooled_delta_mae']):+.4f} ms"
        if (base, extended) == ("A", "B"):
            require("main RQ2 prose", prose, rf"\DeltaMAE({pair}) = {delta}")
            continue
        clause = prose.partition(pair)[2].partition(").")[0].partition(") và ")[0]
        prefix = "cải thiện Pooled MAE thêm " if extended == "C" else r"\DeltaMAE = "
        require("main RQ2 prose " + pair, clause, prefix + delta)
        if extended in ("A_id", "C"):
            hp = float(row["holm_p"])
            if extended == "A_id":
                coefficient, exponent = f"{hp:.2e}".split("e")
                expected = rf"{coefficient}\times 10^{int(exponent)}"
            else:
                expected = f"{hp:.4f}"
            require("main RQ2 prose " + pair, clause, "p_Holm = " + expected)


def forecasts(main, slides):
    fit = {r["model"]: r for r in rows("rq1_size_distribution_fit")}
    corr = {(r["centrality_metric"], r["telemetry_metric"]): r
            for r in rows("rq1_centrality_telemetry_correlation")}
    topology = next(r for r in rows("rq1_sensitivity") if r["variant"] == "full_graph")
    gini, share = re.findall(r"=([\d.]+)", topology["tail_or_concentration"])
    edges = sum(int(r["in_degree"]) for r in rows("rq1_service_centrality"))
    split = read(DOCS / "split_cohort.md").replace(",", "")
    cohort, services = re.search(r"C \(Common Cohort\) \| (\d+) \| (\d+)", split).groups()
    train, val, test = re.search(
        r"Common Cohort contains (\d+) train (\d+) validation and (\d+) test rows", split).groups()
    split_counts = {"train": train, "validation": val, "test": test}
    total, train_min, warmup, val_min, test_min = re.search(
        r"records (\d+) unique target minutes\. Train includes (\d+) minutes "
        r"\((\d+) warm-up\) followed by (\d+) validation and (\d+) test minutes", split).groups()
    frames = slides.split(r"\beginframe")
    require("slide 9", frames[9], f"Phân chia {total} phút", f"({train_min}/{val_min}/{test_min} phút)",
            f"Train {train_min}p (gồm {warmup}p warm-up đồ thị) | Val {val_min}p | Test {test_min}p",
            f"{cohort} mẫu đồng nhất trên {services} dịch vụ ({train} Train / {val} Val / {test} Test)",
            "Sáu phép kiểm tra ghi nhận 0 vi phạm về tính toàn vẹn dữ liệu, thứ tự thời gian "
            "và cách ly giai đoạn khởi động.",
            r"Dùng Val để chọn siêu tham số (30 cấu hình LightGBM, \alpha của Ridge) và ngưỡng P95 theo dịch vụ.")
    convergence = {r["variant"]: r for r in rows("rq1_sensitivity")
                   if r["dimension"] == "partition_convergence"}
    lo, hi = (convergence[f"partitions_{pct}pct"] for pct in (25, 100))
    depths = [f"{float(r['secondary_metric'].removeprefix('depth_mean=')):.3f}" for r in (lo, hi)]
    require("slide 7 convergence", frames[7], r"Hội tụ 25% \rightarrow 100% CASPER & "
            rf"{lo['count_secondary']} \rightarrow {hi['count_secondary']} phân vùng & "
            rf"Size: {formatted(lo, 'mean_metric', 2)}\rightarrow {formatted(hi, 'mean_metric', 2)} & "
            rf"Depth hội tụ: {depths[0]} \rightarrow {depths[1]}")
    for r in rows("rq1_sensitivity"):
        if r["dimension"] == "topology":
            variant = "toàn phần" if r["variant"] == "full_graph" else "phi trạng thái"
            require("slide 7", frames[7], f"Topology: đồ thị {variant} & {r['count_primary']} MS & "
                    f"{r['count_secondary']} cạnh" + (" theo giao thức" if variant == "toàn phần" else "")
                    + f" & Mean deg {formatted(r, 'mean_metric', 2)}")
    quality = read(ROOT / "reports/data_quality/data_quality_v1.md")
    calls = re.search(r"Canonical Calls \| (\d+)", quality)[1]
    metrics = {(r["model_name"], r["feature_set"]): r for r in rows("rq2_metrics_summary")}
    configs = len(metrics)
    predictions = int(test) * configs
    require("main prediction keys", main, rf"{predictions} = {configs} \times {test} dự báo")
    require("slide 9 keys", frames[9], rf"{predictions} dự đoán Test = {test} \times {configs} khớp chỉ mục")
    require("slide 15 keys", frames[15], rf"{configs} cấu hình dùng chung {test} khóa Test "
            rf"({test} \times {configs} dự đoán)", "Các dự đoán đều hữu hạn và không âm")
    _verify_embedded_rq1_rq2_tex(fit, metrics)
    a, c = metrics["lightgbm", "A"], metrics["lightgbm", "C"]
    check(a["test_rows"] + " test rows" in split, "split vs RQ2")
    check(all((r["test_rows"], r["spike_rows"]) == (a["test_rows"], a["spike_rows"])
              for r in metrics.values()), "RQ2 common test/spike rows")
    spike = 100 * int(a["spike_rows"]) / int(a["test_rows"])
    for label, doc in (("main", main), ("slides", slides)):
        check_printed_results(doc, label == "slides", fit, metrics)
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
            check_result_prose(doc, rq2_sec, fit["burr12"], corr, topology, split_counts)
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
                if (r["base_set"], r["extended_set"]) == ("B_dynamic", "C"):
                    slide17_part = doc.split(r"\beginframe")[-1]
                    check(re.search(rf"B_dynamic\\rightarrow C giảm {abs(val):.4f} ms", slide17_part) is not None,
                          f"slides conclusion: B_dynamic->C delta expected giảm {abs(val):.4f} ms")
            incoming = corr["in_degree", "mean_mcr"]
            kcore = corr["kcore", "mean_mcr"]
            outgoing = corr["out_degree", "mean_rt_ms"]
            bound = max(float(row["p_holm"]) for row in (incoming, kcore))
            mantissa, exponent = f"{bound:.1e}".split("e")
            require("slide 8 correlations", frames[8],
                    rf"In-Degree / K-core và lưu lượng trung bình: \rho = +{formatted(incoming, 'spearman_rho', 4)}"
                    rf" / +{formatted(kcore, 'spearman_rho', 4)} (p_holm \le {mantissa}\times 10^{int(exponent)})",
                    rf"Out-Degree \rho = +{formatted(outgoing, 'spearman_rho', 4)}")
            pr_mcr = corr["pagerank", "mean_mcr"]
            require("slide 8 sample", frames[8], f"n={pr_mcr['n_matched']}")
            pr_mcr_m, pr_mcr_e = f"{float(pr_mcr['p_holm']):.2e}".split("e")
            require("slide 8 PageRank", frames[8],
                    rf"PageRank và lưu lượng trung bình: \rho = +{formatted(pr_mcr, 'spearman_rho', 4)} "
                    rf"(p_holm = {pr_mcr_m}\times 10^{int(pr_mcr_e)}, n={pr_mcr['n_matched']})")
            pr_rt = corr["pagerank", "mean_rt_ms"]
            check(re.search(rf"PageRank và độ trễ trung bình: \\rho = {re.escape(formatted(pr_rt, 'spearman_rho', 4))} \(p_holm = {re.escape(formatted(pr_rt, 'p_holm', 4))}\)", frames[8]) is not None,
                  "slides centrality: PageRank và độ trễ trung bình rho & p_holm")
            luo_fig8b = next(r["ie212_observed"] for r in rows("luo_2021_comparison") if "Fig. 8b" in r["metric"])
            mc_pct = re.search(r"IP\(S2M\)=([\d.]+%)", luo_fig8b)[1]
            require("slide 6 MC share", frames[6], f"IP(S2M) = {mc_pct}", f"Memcached ({mc_pct})")
            sc_row = next(r for r in rows("rq1_sensitivity") if r["variant"] == "structurally_complete")
            all_row = next(r for r in rows("rq1_sensitivity") if r["variant"] == "all_traces")
            require("slide 7 trace size", frames[7],
                    f"Size: {formatted(all_row, 'mean_metric', 2)} / {formatted(sc_row, 'mean_metric', 2)}")
            macro_n = str(sum(1 for r in rows("rq2_test_errors_by_service")
                              if r["model_name"] == "lightgbm" and r["feature_set"] == "A" and r["eligible_for_macro"] == "True"))
            require("slide 10 macro services", frames[10], f"N={macro_n} dịch vụ")
            pers = metrics["persistence", "baseline"]
            require("slide 11 spike MAE", frames[11],
                    f"Persistence là {formatted(pers, 'spike_mae', 2)} ms, thấp hơn LightGBM A ({formatted(a, 'spike_mae', 2)} ms)")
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
    report = main.partition("Ở nhánh mở rộng dự báo phân vị P95")[2].partition(r"\subsectionRQ3:")[0]
    frames = slides.split(r"\beginframe")
    frame = frames[11].partition(r"\beginalertblockMở rộng dự báo P95")[2].partition(r"\endalertblock")[0]
    for label, body in (("main", report), ("slides", frame)):
        require(label + " P95", body, "ngưỡng vượt độ trễ giả định",
                "thời lượng lời gọi RPC phía nhận", "P95")
        check(re.search(r"không đại diện cho cam kết SLA vận hành của Alibaba", body) is not None if label == "main" else re.search(r"không (?:phải|gọi là) SLA (?:của )?Alibaba", body) is not None,
              label + " T39 SLA boundary")
    q_pct = int(round(float(ext["alert_quantile"]) * 100))
    check(re.search(rf"phân vị {q_pct}% (?:của tập )?Train", report, re.I) is not None, f"main T39 Train P{q_pct}")
    check(re.search(rf"Train P{q_pct}", frame) is not None, f"slides T39 Train P{q_pct}")
    require("slide 9 threshold", frames[9], f"tham số chuẩn hóa và P{q_pct} trên Train theo dịch vụ.")
    require("main thresholds", main, f"phân vị {q_pct}% tập train riêng cho từng dịch vụ",
            f"phân vị {q_pct}% Train theo từng dịch vụ", "P95 trên tập validation theo dịch vụ")
    thresholds = re.findall(r"phân vị (\d+)% (?:tập |của tập )?train\b", main, re.I)
    check(len(thresholds) >= 2 and all(int(p) == q_pct for p in thresholds),
          f"main: methods and results must use Train P{q_pct}, got {thresholds}")
    all_train_p = re.findall(r"Train P(\d+)", slides)
    check(bool(all_train_p) and all(int(p) == q_pct for p in all_train_p),
          f"slides: all Train P-quantile mentions must be Train P{q_pct}, got {all_train_p}")
    expected_t39 = {
        "super_services": (str(int(ext["super_service_count"])), r"(\d+) super-services", r"(\d+) super-services"),
        "train_rows": (str(int(ext["train_rows"])), r"(\d+) dòng (?:huấn luyện|Train)", None),
        "test_rows": (str(int(ext["test_rows"])), r"(\d+) dòng (?:kiểm thử|Test)", r"(\d+) dòng Test"),
        "mean_calls": (f"{float(ext['mean_calls_per_service_minute']):.2f}", r"Mật độ trung bình đạt ([\d.]+) lời gọi", r"TB ([\d.]+) cuộc gọi"),
        "ci_half": (f"{float(ext['binomial_p95_prob_ci_halfwidth']):.4f}", r"\\pm\s*([\d.]+)", r"\\pm\s*([\d.]+)"),
        "p95_mae": (f"{float(ext['p95_mae_ms']):.4f}", r"MAE = ([\d.]+)", r"MAE = ([\d.]+)"),
        "p95_rmse": (f"{float(ext['p95_rmse_ms']):.4f}", r"RMSE = ([\d.]+)", r"RMSE = ([\d.]+)"),
        "pr_auc": (f"{float(ext['alert_pr_auc']):.4f}", r"PR-AUC = ([\d.]+)", r"PR-AUC = ([\d.]+)"),
        "precision": (f"{float(ext['alert_precision']):.4f}", r"Precision = ([\d.]+)", None),
        "recall": (f"{float(ext['alert_recall']):.4f}", r"Recall = ([\d.]+)", None),
        "f1": (f"{float(ext['alert_f1']):.4f}", r"F1 = (\d+\.\d+)", r"F1 (\d+\.\d+)"),
        "pos_rate": (f"{float(ext['alert_positive_rate'])*100:.2f}", r"(?:kiểm thử|dương thực tế)[^\d]{0,12}([\d.]+)%", r"dương thực tế ([\d.]+)%"),
        "alert_rate": (f"{float(ext['alert_rate'])*100:.2f}", r"(?:ở mức|phát cảnh báo)[^\d]{0,12}([\d.]+)%", r"Tỷ lệ phát cảnh báo ([\d.]+)%"),
    }
    for number in (11, 16):
        require(f"slide {number}", frames[number], f"{expected_t39['super_services'][0]} super-services",
                f"ngưỡng vượt độ trễ giả định (Train P{q_pct} theo dịch vụ), không phải SLA của Alibaba.",
                f"PR-AUC = {expected_t39['pr_auc'][0]} theo Average Precision, "
                f"thấp hơn tỷ lệ dương thực tế {expected_t39['pos_rate'][0]}%")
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


def benchmarks(main, slides, main_src, artifacts_root: Path | None = None):
    summary = list(rows("rq3_benchmark_summary"))
    art = artifacts_root or resolve_artifacts_root()
    eq_json = (art / "benchmarks/rq3_equivalence_check.json") if art else None
    if not (eq_json and eq_json.is_file()):
        errors.append("RQ3 rq3_equivalence_check.json missing")
    else:
        eq_data = json.loads(eq_json.read_text(encoding="utf-8-sig"))
        expected_eq_keys = {(w, f) for w in WORK.values() for f in (0.1, 0.25, 0.5, 1.0)}
        actual_eq_keys = [(c.get("workload"), round(float(c.get("fraction", -1)), 2)) for c in eq_data] if isinstance(eq_data, list) else []
        check(isinstance(eq_data, list) and len(eq_data) == 12 and
              set(actual_eq_keys) == expected_eq_keys and len(set(actual_eq_keys)) == 12 and
              all(c.get("passed") is True and not c.get("mismatches") and len(set(c.get("engines_compared") or [])) >= 2
                  for c in eq_data),
              "RQ3 rq3_equivalence_check.json: expected 12 distinct (workload, fraction) passed with >=2 engines and 0 mismatches")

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
    # Compare each export to the original measurement at its own precision.
    # Keep full precision for subsequent formatting, including two-decimal slides.
    if art is None:
        raise FileNotFoundError("RQ3 full precision measurements unavailable")
    data = json.loads(read(art / "benchmarks/rq3_summary.json"))
    originals = data["size_scaling_results"] + data["core_scaling_results"]
    seen = Counter()
    for raw in originals:
        ident = tuple(map(str, key(raw)))
        seen[ident] += 1
        cell = index[ident]
        check(raw["status"] == cell["status"] and str(raw.get("row_count", "")) == cell["row_count"],
              f"RQ3 status/count {ident}")
        for field in (*fields, "t_exec_iqr_sec", "speedup"):
            value = raw.get("speedup_vs_min_cores" if field == "speedup" else field, "")
            if value in ("", "NA"):
                check(cell[field] == value, f"RQ3 missing {field} {ident}")
                continue
            places = len(cell[field].partition(".")[2])
            check(f"{value:.{places}f}" == cell[field], f"RQ3 CSV {field} {ident}")
            if field in fields:
                precision = 3 if field.startswith("t_") else 1
                check(f"{value:.{precision}f}" == published[ident][0][fields.index(field)],
                      f"RQ3 export {field} {ident}")
            if field != "speedup":
                cell[field] = str(value)
    check(seen == Counter(index.keys()), "RQ3 full precision coverage")
    errors.extend(printed_benchmark_errors(main_src, summary))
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
    frames = slides.split(r"\beginframe")
    require("slide 2", frames[2], r"12/12 khớp về số dòng và checksum (rtol=10^-6)")
    timing_rows = ["Tác vụ & Công cụ & Khởi tạo (s) & Thực thi (s) & RSS (MiB) & Đĩa tạm (MiB)"]
    speedup_rows = ["Tác vụ & Công cụ & 4 lõi & 8 lõi"]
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
            timing_rows.append(" & ".join([label, *nums]))
            require("slide 12", frames[12], r["row_count"])
            nums[1] = formatted(r, fields[1], 3)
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
            speedup_rows.append(" & ".join([label, core[2]["speedup"], core[3]["speedup"]]))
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
    for page, expected in ((13, timing_rows), (14, speedup_rows)):
        table = frames[page].partition(r"\toprule")[2].partition(r"\bottomrule")[0]
        printed = [line.strip().removesuffix(r"\\").strip() for line in table.splitlines() if " & " in line]
        check(printed[:1] == expected[:1], f"slide {page}: RQ3 column order or units")
        for row in expected[1:]:
            check(printed[1:].count(row) == 1, f"slide {page}: expected one row {row}")
        check(len(printed) == len(expected), f"slide {page}: unexpected RQ3 row count")
    # Label-bound Abstract, RQ3 Join paragraph, Slide 12 frame, and Slide 17 conclusion checks
    abstract = main.split(r"\sectionGiới thiệu")[0]
    d_edge = index["size_scaling", "aggregate_edges", "duckdb", "1.0", "4"]
    s_edge = index["size_scaling", "aggregate_edges", "spark", "1.0", "4"]
    d_join = index["size_scaling", "join_metrics_resources_host", "duckdb", "1.0", "4"]
    s_join = index["size_scaling", "join_metrics_resources_host", "spark", "1.0", "4"]
    d_met = index["size_scaling", "aggregate_metrics", "duckdb", "1.0", "4"]
    s_met = index["size_scaling", "aggregate_metrics", "spark", "1.0", "4"]
    d_edge_c8 = index["core_scaling", "aggregate_edges", "duckdb", "1.0", "8"]
    s_edge_c8 = index["core_scaling", "aggregate_edges", "spark", "1.0", "8"]
    d_join_c8 = index["core_scaling", "join_metrics_resources_host", "duckdb", "1.0", "8"]
    s_join_c4 = index["core_scaling", "join_metrics_resources_host", "spark", "1.0", "4"]
    s_join_c8 = index["core_scaling", "join_metrics_resources_host", "spark", "1.0", "8"]
    check(re.search(r"gồm 45 cấu hình thành công và 7 cấu hình hết bộ nhớ thuộc Pandas quanh 7066 MiB", abstract) is not None, "main abstract: 45 ok, 7 oom, 7066 MiB")
    check(re.search(
        rf"DuckDB 2\.0\.1 tổng hợp cạnh trong {formatted(d_edge, 't_exec_median_sec', 2)} s với RSS {formatted(d_edge, 'peak_rss_mb', 1)} MiB, "
        rf"còn PySpark 4\.1\.4 cần {formatted(s_edge, 't_exec_median_sec', 2)} s và {formatted(s_edge, 'peak_rss_mb', 1)} MiB",
        abstract,
    ) is not None, "main abstract: DuckDB/Spark edge timing & RSS order")
    check(re.search(
        rf"thời gian ghép đa bảng tương ứng là {formatted(d_join, 't_exec_median_sec', 2)} s và {formatted(s_join, 't_exec_median_sec', 2)} s, "
        rf"còn trên tổng hợp metrics hai công cụ ngang tốc độ \({formatted(d_met, 't_exec_median_sec', 2)} s so với {formatted(s_met, 't_exec_median_sec', 2)} s\) "
        rf"nhưng PySpark ghi đĩa tạm ít hơn hẳn \({formatted(s_met, 'spill_mb', 1)} MiB so với {formatted(d_met, 'spill_mb', 1)} MiB\)",
        abstract,
    ) is not None, "main abstract: DuckDB/Spark join & metrics timing/spill order")
    check(re.search(
        rf"tốc độ tổng hợp cạnh tăng {re.escape(d_edge_c8['speedup'])}\\times với DuckDB và {re.escape(s_edge_c8['speedup'])}\\times với Spark",
        abstract,
    ) is not None, "main abstract: DuckDB/Spark edge speedup order")
    check(re.search(
        rf"với phép ghép, DuckDB đạt {re.escape(d_join_c8['speedup'])}\\times ở 8 lõi, còn Spark giảm từ {re.escape(s_join_c4['speedup'])}\\times ở 4 lõi xuống {re.escape(s_join_c8['speedup'])}\\times ở 8 lõi",
        abstract,
    ) is not None, "main abstract: DuckDB/Spark join speedup order")
    meth_rq3 = main.split(r"\subsectionRQ3: Giao thức")[1].split(r"\sectionKết quả")[0]
    require("main Method RQ3", meth_rq3, "RSS toàn cây tiến trình", "7066 MiB", "1.15",
            "thí nghiệm theo số lõi CPU", "6 GiB")
    check(re.search(r"Toàn bộ 52/52 cấu hình", rq3_sec_body) is not None, "main RQ3: 52/52 configs")
    check(re.search(r"đạt 12/12 trường hợp", rq3_sec_body) is not None, "main RQ3: equivalence 12/12 PASS")
    require("main RQ3 row counts", rq3_sec_body, d_met["row_count"] + " dòng metrics",
            d_join["row_count"] + " dòng ghép đa bảng", d_edge["row_count"] + " dòng cạnh")
    pandas_text = rq3_sec_body.partition("Giới hạn bộ nhớ của Pandas")[2].partition(r"\enditemize")[0]
    for task, suffix in (("Metrics", "metrics"), ("Join", "join"), ("Edges", "cạnh")):
        row = index["size_scaling", WORK[task], "pandas", "0.1", "1"]
        require("main Pandas 10%", pandas_text, formatted(row, "t_exec_median_sec", 3) + f" s ({suffix})")
    edge_text = rq3_sec_body.partition("Tổng hợp cạnh đồ thị (100%, 4 lõi)")[2].partition(r"\enditemize")[0]
    for row, part in zip((d_edge, s_edge), edge_text.partition("so với PySpark")[::2]):
        init, execution, rss, spill = published[key(row)][0]
        require("main edge " + row["engine"], part,
                f"t_init = {init} s, t_exec = {execution} s, RSS {rss} MiB, đĩa tạm {spill} MiB")
    for fraction in ("0.25", "0.5"):
        edge = index["size_scaling", WORK["Edges"], "pandas", fraction, "1"]
        require("main Pandas edges", pandas_text,
                f"{int(float(fraction)*100)}% ({formatted(edge, 't_exec_median_sec', 3)} s)")
    rq3_join = rq3_sec_body.split("Ghép đa bảng metrics--container--host")[1].split("Tổng hợp cạnh đồ thị")[0]
    check(re.search(
        rf"DuckDB khởi tạo trong {published[key(d_join)][0][0]} s và thực thi trong {published[key(d_join)][0][1]} s[^\n]*?"
        rf"PySpark \(t_init = {published[key(s_join)][0][0]} s, t_exec = {published[key(s_join)][0][1]} s",
        rq3_join,
    ) is not None, "main RQ3 join: DuckDB vs Spark timing order")
    slide12 = frames[12]
    require("slide 12", slide12, "Hai phép đo độc lập")
    check(re.search(rf"Metrics dịch vụ--phút\s*&\s*{re.escape(d_met['row_count'])}\s*dòng", slide12) is not None,
          "slide 12: metrics row_count binding")
    check(re.search(rf"Join sau gom 30 s về 60 s\s*&\s*{re.escape(d_join['row_count'])}\s*dòng", slide12) is not None,
          "slide 12: join row_count binding")
    check(re.search(rf"Cạnh dịch vụ\s*&\s*{re.escape(d_edge['row_count'])}\s*dòng", slide12) is not None,
          "slide 12: edges row_count binding")
    require("slide 12", slide12, "52/52 cấu hình", "45 thành công", "7 hết bộ nhớ (Pandas)",
            "12/12 khớp số dòng và tổng kiểm", "6 GiB (6144 MiB)", "RSS toàn cây tiến trình",
            r"1.15\times ngân sách (\approx 7066 MiB)", "1024^2 byte")
    require("slide 13", frames[13], "RSS (MiB) & Đĩa tạm (MiB)", "7 lượt hết bộ nhớ ở khoảng 7066 MiB")
    check(not re.search(r"\b(?:MB|GB|spill)\b", " ".join(frames[12:15] + [frames[16]]), re.I),
          "slides: RQ3 binary units and disk labels")
    require("slide 14 Spark join", frames[14], "Tăng số lõi trên toàn bộ dữ liệu",
            "Join Spark có dấu hiệu bão hòa",
            f"Join Spark ở phép quét quy mô mất {formatted(s_join, 't_exec_median_sec', 2)} s. "
            f"Tốc độ tăng được tính từ thời gian trong phép quét số lõi ({formatted(s_join_c4, 't_exec_median_sec', 2)} s).",
            f"Từ {s_join_c4['cores']} lên {s_join_c8['cores']} lõi, thời gian tăng từ "
            f"{formatted(s_join_c4, 't_exec_median_sec', 2)} lên {formatted(s_join_c8, 't_exec_median_sec', 2)} s, "
            f"đĩa tạm từ {formatted(s_join_c4, 'spill_mb', 1)} lên {formatted(s_join_c8, 'spill_mb', 1)} MiB "
            f"và RSS từ {formatted(s_join_c4, 'peak_rss_mb', 1)} lên {formatted(s_join_c8, 'peak_rss_mb', 1)} MiB")
    slide17 = frames[-1]
    check(re.search(
        rf"cạnh \({formatted(d_edge, 't_exec_median_sec', 2)} so với {formatted(s_edge, 't_exec_median_sec', 2)} s\) và "
        rf"join \({formatted(d_join, 't_exec_median_sec', 2)} so với {formatted(s_join, 't_exec_median_sec', 2)} s\)",
        slide17,
    ) is not None, "slide 17: edges and join DuckDB vs Spark timings")
    require("report storage", main, "5 cấu hình ghép đa bảng của Spark",
            "0 lượt quá thời gian", "0 lỗi không xác định")
    require("slides storage", frames[16], "5 lượt join Spark toàn phần dùng hệ thống tệp cục bộ",
            "gắn thư mục mặc định", "6 GiB")
    require("dashboard", frames[15], "19 bảng", "4 KPI", "Configurations 52", "OK 45",
            "OOM 7", "Equivalence 12/12")


def audit_sources(main_src: str, slides_src: str, artifacts_root: Path | None = None) -> list[str]:
    errors.clear()
    try:
        main = normalize_doc("main.tex", main_src)
        slides = normalize_doc("slides_ie212_final.tex", slides_src)
        forecasts(main, slides)
        extension(main, slides, artifacts_root=artifacts_root)
        benchmarks(main, slides, main_src, artifacts_root=artifacts_root)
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
        ("corrupt_abstract_45_to_44", main_src.replace("gồm $45$ cấu hình thành công", "gồm $44$ cấu hình thành công", 1), slides_src, None),
        ("flip_ch5_delta_mae_sign", main_src.replace("+0{,}0497", "-0{,}0497", 1), slides_src, None),
        ("stale_5gb_tex_spacing", main_src + "\n% ok\n5\\,\\text{GB}\n", slides_src, None),
        ("stale_50gb_decimal", main_src, slides_src + "\n5.0 GB\n", None),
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
        ("main_memory_limit", main_src.replace("7.066", "7.999", 1), slides_src, None),
        ("main_p95_recall", main_src.replace("0{,}0183", "0{,}0189"), slides_src, None),
        ("main_p95_f1", main_src.replace("0{,}0252", "0{,}0259"), slides_src, None),
        ("main_p95_rmse", main_src.replace("61{,}2633", "61{,}2639"), slides_src, None),
        ("main_p95_sla", main_src.replace("không đại diện cho cam kết SLA", "đại diện cho cam kết SLA"), slides_src, None),
        ("main_ch5_holm_p_corrupt", main_src.replace("0{,}0528", "0{,}0028", 1), slides_src, None),
        ("main_ch6_51_of_52", main_src.replace("Toàn bộ $52/52$ cấu hình", "Toàn bộ $51/52$ cấu hình", 1), slides_src, None),
        ("main_ch6_equiv_10_of_12", main_src.replace("đạt $12/12$ trường hợp", "đạt $10/12$ trường hợp", 1), slides_src, None),
        ("main_concl_mae_corrupt", main_src.split(r"\section{Kết luận")[0] + r"\section{Kết luận" + main_src.split(r"\section{Kết luận")[1].replace("4{,}3230", "9{,}3230", 1), slides_src, None),
        ("t39_precision_corrupt", main_src.replace("0{,}0408", "0{,}9999"), slides_src, None),
        ("t39_conclusion_p95_mae_corrupt", main_src.split(r"\section{Kết luận")[0] + r"\section{Kết luận" + main_src.split(r"\section{Kết luận")[1].replace("22{,}9643", "29{,}9999", 1), slides_src, None),
        ("t39_conclusion_pr_auc_corrupt", main_src.split(r"\section{Kết luận")[0] + r"\section{Kết luận" + main_src.split(r"\section{Kết luận")[1].replace("0{,}0791", "0{,}9999", 1), slides_src, None),
        ("t39_missing_artifact", main_src, slides_src, ROOT / "__nonexistent_artifacts__"),
        ("slide_burr_ks_corrupt", main_src, slides_src.replace("0.0255", "0.7777", 1), None),
        ("slide_burr_aic_corrupt", main_src, slides_src.replace("13,015,464.7", "99,999,999.7", 1), None),
        ("slide10_delta_mae_flip_sign", main_src, slides_src.replace("+0.0497 ms", "-0.0497 ms", 1), None),
        ("slide11_train_p90_to_p95", main_src, slides_src.replace("Train P90", "Train P95", 1), None),
        ("slide16_train_p90_to_p99", main_src, "Train P99".join(slides_src.rsplit("Train P90", 1)), None),
        ("slide16_ap_corrupt", main_src, "PR-AUC = 0.0792".join(slides_src.rsplit("PR-AUC = 0.0791", 1)), None),
        ("slide16_global_p90", main_src, "Train P90 toàn cục".join(slides_src.rsplit("Train P90 theo dịch vụ", 1)), None),
        ("slide12_swap_metrics_join_rows", main_src, slides_src.replace("843,160", "__R__").replace("841,996", "843,160").replace("__R__", "841,996"), None),
        ("slide14_spark_786_corrupt", main_src, slides_src.replace("786.65", "999.99", 1), None),
        ("slide17_edges_swap", main_src, slides_src.replace("cạnh (17.22 so với 40.93 s)", "cạnh (40.93 so với 17.22 s)", 1), None),
        ("slide17_spark_join_corrupt", main_src, slides_src.replace("1,014.95 s)", "9,014.95 s)"), None),
    ]
    for name, before, after in (
        ("abstract_aic", "13.015.464{,}72", "13.015.464{,}79"),
        ("prose_delta_id_b", r"= -0{,}0190\text", r"= +0{,}0190\text"),
        ("prose_holm", r"Holm}} = 2{,}41\times 10^{-17}", r"Holm}} = 2{,}41\times 10^{-12}"),
        ("prose_edge_init", r"12{,}564\text", r"12{,}565\text"),
        ("prose_edge_exec", r"17{,}219\text", r"17{,}220\text"),
        ("prose_pandas", "102{,}479", "102{,}480"),
        ("spark_join", "52,853 &", "52,852 &"),
        ("spark_metrics_rss", "4.253,7 &", "4.253,6 &"),
        ("duck_join_rss", "6.143,0 &", "6.143,1 &"),
        ("burr_aic_cell", "13.015.464,72", "13.015.464,73"),
        ("powerlaw_ll", "7.407.202{,}30", "7.407.202{,}29"),
        ("tier_rt", "31,794 &", "31,790 &"),
        ("ridge_rmse_c", "1.305.665,12", "1.305.665,13"),
        ("delta_cell", r"& $-0{,}0190$", r"& $+0{,}0190$"),
        ("holm_exponent", r"& $3{,}30\times 10^{-6}", r"& $3{,}30\times 10^{-5}"),
        ("method_p90", r"90\%$ tập train", r"80\%$ tập train"),
        ("main_row_count", "843.160$ dòng metrics", "843.161$ dòng metrics"),
        ("pandas_edge_time", "40{,}687", "40{,}688"),
        ("init", "0,180 & 20,946", "0,181 & 20,946"),
        ("exec", "20,946 &", "20,947 &"),
        ("iqr", "178,12 &", "178,13 &"),
        ("rss", "4.649,2 &", "4.649,3 &"),
        ("oom_range", "7.067,7--", "7.067,8--"),
        ("spill", "463,3 &", "463,4 &"),
        ("speedup", "1,261 &", "1,262 &"),
        ("main_rq1_pr_rt_sign", r"PageRank ($\rho = -0{,}0926$", r"PageRank ($\rho = +0{,}0926$"),
        ("main_rq1_pr_rt_pholm", r"p_{\text{Holm}} = 0{,}0378$", r"p_{\text{Holm}} = 0{,}9378$"),
        ("main_rq1_sens_edges", "đồ thị toàn phần & 12.647 & 34.864 &", "đồ thị toàn phần & 12.647 & 34.865 &"),
        ("main_rq2_train_rows", "378.492$ dòng train", "378.499$ dòng train"),
        ("main_abstract_delta_mae", "giảm $0{,}0497\\text{ ms}$ MAE", "giảm $0{,}0499\\text{ ms}$ MAE"),
        ("main_abstract_metrics_duckdb", "($463{,}98\\text{ s}$ so với", "($469{,}98\\text{ s}$ so với"),
    ):
        mutations.append((name, main_src.replace(before, after, 1), slides_src, None))
    for token in ("full_12h_production", "calls_ambiguous", "--upload-s3", "traceid",
                  "service_id_code", "rt_roll_mean_5m", "Issue #119", "Issue #120"):
        mutations.append(("slide_internal_" + token, main_src,
                          slides_src.replace("Vị trí trong cửa sổ", token.replace("_", r"\_"), 1), None))
    for name, before, after in (
        ("slide5_title", "trim=0 0 0 19bp,clip", "trim=0 0 0 0bp,clip"),
        ("slide11_mask", r"\put(288,100)", r"\put(288,0)"),
        ("slide11_axis", "trim=87.84bp", "trim=0bp"),
        ("slide7_edges", "34,864", "34,865"),
        ("slide8_load", "42,939.34", "92,939.34"),
        ("slide8_in_degree", "0.3794", "0.3594"),
        ("slide8_kcore", "0.2971", "0.2972"),
        ("slide8_out_degree", "0.1209", "0.1208"),
        ("slide9_threshold", "P90 trên Train", "P90 trên Test"),
        ("slide9_minutes", "Train 505p", "Train 555p"),
        ("slide9_rows", "378,492", "378,493"),
        ("slide9_keys", "1,730,764", "1,730,765"),
        ("slide15_keys", "123,626 khóa Test", "123,625 khóa Test"),
        ("slide15_configs", "14 cấu hình dùng chung", "13 cấu hình dùng chung"),
        ("slide14_cores", "Từ 4 lên 8 lõi", "Từ 8 lên 4 lõi"),
        ("slide14_swap", "1,138.2 lên 2,159.3 MiB và RSS từ 4,984.2 lên 5,765.8 MiB",
                         "4,984.2 lên 5,765.8 MiB và RSS từ 1,138.2 lên 2,159.3 MiB"),
        ("slide14_disk_unit", "2,159.3 MiB", "2,159.3 GiB"),
        ("slide14_rss_unit", "5,765.8 MiB", "5,765.8 GiB"),
        ("slide8_median", "12.955 ms", "12.950 ms"),
        ("slide1_task_title", "Kiểm toán thực nghiệm", "T45a"),
        ("slide11_run_id", "Cảnh báo.", r"Cảnh báo. run\_id"),
        ("slide11_weight_id", "Cảnh báo.", r"Cảnh báo. providerRPC\_MCR"),
        ("slide2_equivalence", "12/12 khớp về", "10/12 khớp về"),
        ("slide5_burr_c", "c=3.9388", "c=8.9388"),
        ("slide5_burr_k", "k=0.2782", "k=0.2783"),
        ("slide5_burr_scale", r"\lambda=3.7908", r"\lambda=3.7909"),
        ("slide7_depth", "6.797", "9.797"),
        ("slide8_exponent_suffix", r"7.07\times 10^{-36}", r"7.07\times 10^{-360}"),
        ("slide9_val", "Dùng Val để chọn", "Dùng Test để chọn"),
        ("slide10_n", "N=1,187", "N=9,187"),
        ("slide10_rank", "+0.0955", "+0.9955"),
        ("slide11_caption", "P95 trên Val", "P95 trên Test"),
        ("slide11_global_p90", "Train P90 theo dịch vụ", "Train P90 toàn cục"),
        ("slide13_headers", "Khởi tạo (s) & Thực thi (s)", "Thực thi (s) & Khởi tạo (s)"),
        ("slide14_headers", "4 lõi & 8 lõi", "8 lõi & 4 lõi"),
        ("slide14_size_time", "mất 1,014.95 s", "mất 9,014.95 s"),
        ("slide14_core_time", "(786.65 s)", "(986.65 s)"),
        ("slide12_memory", "7,066$ MiB", "7,099$ MiB"),
        ("slide12_budget", "6,144 MiB", "6,145 MiB"),
        ("slide13_disk_unit", "Đĩa tạm (MiB)", "Đĩa tạm (MB)"),
        ("slide11_positive_rate", "9.81\\%", "9.82\\%"),
        ("slide11_average_precision", "Average Precision", "Precision"),
        ("slide15_equivalence", "Equivalence 12/12", "Equivalence 11/12"),
        ("slide_delta_cell", "& $-0.0190$", "& $+0.0190$"),
        ("slide_holm_exponent", r"& $3.30\times 10^{-6}", r"& $3.30\times 10^{-7}"),
        ("slide_centrality_pholm_mcr", r"7.07\times 10^{-36}", r"7.07\times 10^{-16}"),
        ("slide_centrality_pholm_rt", "0.0378$)", "0.9378$)"),
        ("slide17_delta_mae", r"giảm $0.0497$ ms", r"giảm $0.0499$ ms"),
        ("slide6_mc_share", "Memcached (\\textbf{61.87\\%})", "Memcached (\\textbf{60.87\\%})"),
        ("slide7_complete_size", "Size: 11.69 / 6.71", "Size: 11.69 / 6.72"),
        ("slide10_macro_n", "N=1,171", "N=1,172"),
        ("slide11_lgb_spike", "LightGBM A (11.10 ms)", "LightGBM A (10.10 ms)"),
        ("slide11_label_order", "{Độ trễ trung bình}", "{Lưu lượng trung bình}"),
    ):
        mutations.append((name, main_src, slides_src.replace(before, after, 1), None))
    failed = []
    for name, m_s, s_s, art_override in mutations:
        if (m_s, s_s) == (main_src, slides_src) and art_override is None:
            failed.append(name + " (unchanged)")
            continue
        errs = audit_sources(m_s, s_s, artifacts_root=art_override)
        if not errs:
            failed.append(name)
    if failed:
        print(f"SELF_TEST_MUTATION_MISSED: {failed}", file=sys.stderr)
        return 1
    print(f"SELF_TEST_PASS: {len(mutations)}/{len(mutations)} mutations caught")
    return 0


def printed_benchmark_errors(source: str, summary) -> list[str]:
    """Check the hand-typeset tables separately from the generated TeX exports."""
    issues = []
    seen = Counter()
    names = {"Tổng hợp metrics": WORK["Metrics"], "Ghép 3 bảng": WORK["Join"],
             "Tổng hợp cạnh": WORK["Edges"]}
    engines = {"DuckDB": "duckdb", "PySpark": "spark", "Pandas": "pandas"}
    for mode, label in (("size_scaling", "rq3_summary"), ("core_scaling", "rq3_core")):
        size = mode == "size_scaling"
        table = source.partition(r"\label{tab:" + label + "}")[2].partition(r"\bottomrule")[0]
        task = engine = None
        for line in table.splitlines():
            if " & " not in line or line.startswith(r"\textbf"):
                continue
            cells = re.sub(r"\\textbf\{([^{}]*)\}", r"\1", line).rstrip("\\ ").split(" & ")
            if len(cells) != (9 if size else 8):
                issues.append(f"{label}: malformed row {line}")
                continue
            task = next((v for k, v in names.items() if k in cells[0]), task)
            engine = next((v for k, v in engines.items() if k in cells[2 if size else 1]), engine)
            scale = cells[1 if size else 2].removesuffix(r"\%")
            bounds = [int(v) for v in scale.split("--")]
            group = []
            for r in summary:
                if (r["mode"], r["workload"], r["engine"]) != (mode, task, engine):
                    continue
                value = round(float(r["fraction"]) * 100) if size else int(r["cores"])
                if bounds[0] <= value <= bounds[-1]:
                    group.append(r)
            tag = f"{mode} {task} {engine} {scale}"
            if not group:
                issues.append(f"{tag}: no matching configuration")
                continue
            seen.update((r["mode"], r["workload"], r["engine"], r["fraction"], r["cores"])
                        for r in group)
            oom = size and cells[-1].startswith("OOM")
            if (size and not oom and cells[-1] != "Đạt") or any(
                    r["status"] != ("oom" if oom else "ok") for r in group):
                issues.append(f"{tag}: status")
            fields = ("t_init_sec", "t_exec_median_sec", "t_exec_iqr_sec" if size else "speedup",
                      "peak_rss_mb", "spill_mb")
            for field, cell, places in zip(fields, cells[3:8], (3, 3, 2 if size else 3, 1, 1)):
                values = sorted(float(r[field]) for r in group if r[field] not in ("", "NA"))
                if not values:
                    if cell != "---":
                        issues.append(f"{tag} {field}: expected dash")
                    continue
                expected = [values[0], values[-1]] if len(values) > 1 else values
                printed = "--".join(f"{v:,.{places}f}" for v in expected)
                printed = printed.translate(str.maketrans(".,", ",."))
                if cell != printed:
                    issues.append(f"{tag} {field}: {cell} vs measurement {printed}")
    if len(seen) != len(summary) or any(n != 1 for n in seen.values()):
        issues.append("RQ3 printed tables: incomplete or duplicate configurations")
    return issues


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
