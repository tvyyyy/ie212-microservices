# Microservice Dependency Analysis and Latency Prediction with a Data Lakehouse

**IE212 — Big Data Technologies**

**Authors:**
- Nguyen Thuy Vy - 24522071
- Tran Ngoc Gia Huy - 24520703

**Final presentation:** 17 December 2026

## Overview

This project investigates microservice dependencies, structural service importance, and short-horizon latency prediction using the Alibaba `cluster-trace-microservices-v2021` dataset. A batch-oriented data lakehouse is proposed to integrate call records, service metrics, container resources, and host measurements into reproducible analytical datasets.

The study combines descriptive graph analysis, next-minute mean RPC response-time prediction, and comparative processing benchmarks. Structural centrality is interpreted as an indicator of architectural importance; associations with resource utilization or latency do not establish causal bottlenecks.

## Implementation Status

**14 December 2026** — `full_12h_production` completed with T45a, T45b and T45c PASS. The full test suite verified **375 passed and 5 skipped** on Windows/Java 8 (4 tests require Java >= 17 for local PySpark in `tests/test_silver_metrics.py`, and 1 test requires POSIX process groups in `tests/test_benchmarks.py`). [RQ3](reports/tables/rq3_benchmark_summary.csv) recorded **52/52 configurations** (45 `ok`, 7 Pandas `oom`) and **12/12 checksum equivalence checks PASS**. See the [RQ2 metrics](reports/tables/rq2_metrics_summary.csv) and [benchmark design](docs/benchmark_design.md).

**Storage boundary.** T10 verified eight Silver telemetry tables through Iceberg REST on the 10-minute sample. [Full 12h Gold SQL and RQ3](reports/data_quality/data_quality_v1.md#L93) read telemetry directly from Bronze OSS Parquet and Silver `calls_canonical` ZSTD Parquet snapshots from all 200 CASPER partitions.

## Final Deliverables

Official course submission artifacts (`IE212.R12`, audited `0 UNMATCHED` against the 12-hour production tables and artifacts):

| Deliverable | File | Summary |
| --- | --- | --- |
| **Final Report (Word)** | [`docs/IE212_Bao_cao_do_an.docx`](docs/IE212_Bao_cao_do_an.docx) | 51-page UIT report (7 chapters, 8 numbered equations, 29 tables, 15 figures, 20 references, Appendices A–B; audited `6,017 checks, 0 UNMATCHED`). |
| **Final Report (PDF)** | [`docs/IE212_Bao_cao_do_an.pdf`](docs/IE212_Bao_cao_do_an.pdf) | Direct Microsoft Word COM export matching the `.docx` layout and pagination. |
| **Defense Slides (PPTX)** | [`docs/IE212_Slide_Trinh_Bay.pptx`](docs/IE212_Slide_Trinh_Bay.pptx) | 23-slide 16:9 presentation ordered across all 7 required defense topics (`64 mutations detected, 0 UNMATCHED`). |
| **Defense Slides (PDF)** | [`docs/IE212_Slide_Trinh_Bay.pdf`](docs/IE212_Slide_Trinh_Bay.pdf) | Direct Microsoft PowerPoint COM export of all 23 slides. |
| **Video & Demo Script** | [`docs/IE212_Kich_ban_Thuyet_trinh_Video.md`](docs/IE212_Kich_ban_Thuyet_trinh_Video.md) | 16-minute two-speaker script (`480 + 480 s`), live 4-tab Streamlit demo cues, and 6 defense Q&A responses. |
| **Offline Dashboard** | [`dashboard/app.py`](dashboard/app.py) | 4-tab Streamlit (`1.67.0`) explorer reading pre-computed 12-hour summaries and test predictions (`streamlit run dashboard/app.py --theme.base light`). |

*(Earlier LaTeX paper/slide drafts are retained in `docs/main.{tex,pdf}` and `docs/slides_ie212_final.*` for reference.)*

## Research Questions

| Question | Objective | Evidence |
| --- | --- | --- |
| **RQ1 — Dependency structure and service importance** | Characterize trace-level call graphs and service dependency networks; examine relationships between structural importance, load, resources, and latency. | Trace size and depth; communication types by depth; degree distributions; load concentration and load inequality; centrality rankings (`Degree`, `PageRank`, `Approximate Betweenness`, `K-core`); candidate **Burr** distribution fitting (accounting for discreteness and Luo et al.'s 99th-percentile tail truncation) and qualitative comparison with prior studies. |
| **RQ2 — Predictive value of graph and co-location features** | Determine whether graph structure and co-located resource activity improve next-minute mean RPC latency prediction beyond service history. | Persistence and Moving Average baselines; Ridge Regression and Global LightGBM; A/B/C ablation on a common cohort with effect size and paired Wilcoxon signed-rank + Holm correction where applicable; pooled and per-service MAE and RMSE. Conditional extensions: P95 from individual observed calls and threshold/hypothetical SLO alerts (`PR-AUC`, precision, recall, F1, alert rate). |
| **RQ3 — Data processing performance** | Compare Spark, DuckDB, and Pandas on equivalent workloads as input size increases under controlled resource limits. | Runtime, peak memory, measurable spill (or `NA`), result-equivalence checks, repeated measurements (≥3 runs), 1/2/4/8-core scaling on a representative parallelizable workload, and explicit OOM/timeout/unsupported records. |

## Pipeline

```mermaid
flowchart TB
    subgraph sources["Alibaba microservices v2021"]
        node["Node<br/>Host resources"]
        resource["MSResource<br/>Container resources and mappings"]
        metrics["MSRTQps<br/>Response time and traffic"]
        calls["MSCallGraph<br/>Sampled call records"]
    end

    ingest["Acquisition and provenance<br/>Source version, manifest, checksums<br/>Configured sampling and resource limits"]
    node --> ingest
    resource --> ingest
    metrics --> ingest
    calls --> ingest

    bronze["Bronze — Parquet<br/>Immutable raw inputs<br/>Partitioned Parquet and file lineage"]
    silver["Silver — Iceberg REST (T10 sample) & Python/PyArrow ZSTD Parquet (calls/traces)<br/>DuckDB traceid scan/sort; 6-rpctype normalization & quality flags<br/>Caller/callee separation, deduplication, and trace-tree validation<br/>30s-to-60s time alignment and entity joins"]
    gold["Gold — Out-of-core DuckDB SQL Parquet<br/>Trace statistics and service edges<br/>Service-minute metrics and next-minute labels"]
    ingest --> bronze
    bronze -->|"PySpark / DuckDB + PyArrow"| silver
    bronze -->|"12h OSS telemetry"| gold
    silver -->|"CASPER calls"| gold

    fullgraph["Descriptive graph<br/>Full observation window"]
    traingraph["Predictive graph<br/>Training data only"]
    features["Feature and label dataset<br/>A: service history<br/>B: A + graph structure<br/>C: B + co-location activity"]
    gold --> fullgraph
    gold --> traingraph
    gold --> features
    traingraph -->|"Available at forecast origin"| features

    rq1["RQ1 — Structural analysis<br/>Trace statistics, centrality, load inequality<br/>Burr candidate fitting and prior-study comparison"]
    rq2["RQ2 — Latency prediction<br/>Temporal split, warm-up train graph, common A/B/C cohort<br/>Baselines, Ridge, LightGBM, and ablation"]
    ext["Conditional extensions (if criteria met)<br/>Observed-call P95 and latency-threshold alerts<br/>PR-AUC, precision, recall, F1, alert rate"]
    benchinput["Fixed benchmark inputs<br/>Metrics aggregation; resource joins<br/>Service-edge aggregation"]
    rq3["RQ3 — Engine comparison<br/>Spark / DuckDB / Pandas (10/25/50/100%)<br/>Equivalent outputs, ≥3 runs, 1/2/4/8 cores"]
    fullgraph --> rq1
    gold --> rq1
    features --> rq2
    rq2 -.-> ext
    bronze --> benchinput
    silver -->|"CASPER calls"| benchinput
    benchinput --> rq3

    outputs["Research outputs<br/>Quality reports, tables, figures, models, and predictions<br/>Streamlit dashboard, XeLaTeX report, reproducibility docs"]
    rq1 --> outputs
    rq2 --> outputs
    ext -.-> outputs
    rq3 --> outputs
    style ext stroke-dasharray: 5 5
```

MinIO hosts the T10 Iceberg warehouse. T08 verified DuckDB catalog access separately. In production, DuckDB scans CASPER partitions by `traceid`, Python/PyArrow pairs and validates calls, and DuckDB runs out-of-core Gold SQL. RQ3 measures local Parquet processing on a single host. The [benchmark design](docs/benchmark_design.md) documents the filesystem exception for five full-size Spark joins.

## Data and Experimental Methodology

### Data preparation

The four input groups differ in entity coverage and measurement characteristics. Acquisition will record source versions, file sizes, checksums, row counts, and observation intervals. Validation will address missing and sentinel values, duplicates, conflicting keys, measurement units, and sampling intervals.

When sampling `MSCallGraph`, the project will use the trace-partitioned **CASPER Shuffled v2021** release (`doi:10.7910/DVN/RXIC9Z`, Huye et al., ACM/SPEC ICPE 2024) so sampled hash partitions preserve complete `traceid` records without cross-file fragmentation, and will stream the full 12-hour `Node`, `MSResource`, and `MSRTQps` archives from Alibaba OSS directly into Bronze Parquet with checksum manifests. Live inspection verified 30-second cadences for **both** `Node` and `MSResource` (requiring 30s→60s alignment before joining 60-second `MSRTQps`), six `rpctype` values (`rpc`, `mc`, `http`, `userDefined`, `db`, `mq`), negative `mq` latencies, and non-comparable `Node` vs. container utilization denominators. Planned call processing will distinguish caller-side and callee-side observations before deduplication or response-time normalization. Quality reports will disclose exclusions, incomplete traces, join coverage, and unexpected row multiplication.

### Latency prediction

A prediction sample represents a service at forecast-origin minute `t`; its target is mean incoming RPC response time in minute `t + 1`. Container-level `providerRPC_RT` values will be aggregated using `providerRPC_MCR` weights only after measurement-window compatibility has been verified. Missing targets and zero-traffic denominators will remain explicitly unavailable.

| Configuration | Information available at the forecast origin |
| --- | --- |
| **A — Service history** | Historical latency, traffic, service resources, causal `RANGE` ms lags, and rolling statistics (`5/15/30` min). |
| **A_id — Identity control** | All features in A plus Train-only `service_id_code` (`-1` for unseen services) and Train-only historical summary statistics. |
| **B — Graph structure** | All features in `A_id`, supplemented by pre-`t` NetworKit structural descriptors (expanding every 60 min after warmup and capped by `train_end_minute`, or static `train_only` warmup). |
| **B_dynamic — 1-hop dynamic graph** | All features in B plus 1-hop upstream caller traffic and downstream callee latency/z-score states computed over the pre-`t` causal graph. |
| **C — Co-location activity** | All features in `B_dynamic`, supplemented by container-weighted host load and true neighbor container contention (`coloc_other_*`, excluding host-minus-container math per Issue #119). |

Train, Validation, and Test will be separated chronologically by target timestamp, with an initial proposed ratio of **70/15/15**. Preprocessing will be fitted on Train, model selection will use Validation, and Test will be reserved for final evaluation. A/B/C comparisons will use the same services and timestamps. To prevent intra-train leakage, the training-only graph snapshot uses a dedicated **warm-up window** at the start of Train so graph descriptors are strictly available at every forecast origin. Paired Wilcoxon signed-rank tests with Holm correction and effect sizes serve as supplementary analysis when statistical assumptions hold.

The full-window graph used for descriptive RQ1 analysis will be maintained separately from the training-only graph used for RQ2. Persistence and Moving Average will provide reference forecasts before Ridge Regression and Global LightGBM are evaluated. RQ1 centrality measures comprise Degree, PageRank, Approximate Betweenness, and K-core, with algorithm settings and graph conventions documented.

### Processing benchmarks

The 36 size-scaling configurations cover service-minute aggregation, resource joins and service-edge aggregation at 10%, 25%, 50% and 100% of the declared input. The 16 core-scaling configurations cover full-size joins and edges on Spark and DuckDB at 1/2/4/8 cores. Speedups use the one-core baseline from the same sweep.

### Scope and limitations

The study concerns retrospective batch analysis within the observed dataset. Streaming systems, deployment optimization, intervention-based causal analysis, and deep learning models are outside the current scope. Generalization beyond the observed period or system requires additional evidence.

P95 prediction and latency-threshold alerts are conditional extensions. P95 would be derived from individual observed calls, subject to sample-count, coverage, and stability criteria; it will not be inferred from container-level mean response times. Alert thresholds will be described as experimental thresholds or hypothetical SLOs.

## Repository Structure

```text
ie212-microservices/
├── README.md
├── pyproject.toml
├── .gitignore
├── .env.example
├── docker-compose.yml
├── requirements.txt
├── configs/
│   ├── data.yaml
│   ├── lakehouse.yaml
│   ├── features.yaml
│   ├── experiments.yaml
│   └── benchmarks.yaml
├── src/ie212/
│   ├── ingestion/
│   ├── quality/
│   ├── silver/
│   ├── gold/
│   ├── graphs/
│   ├── features/
│   ├── models/
│   ├── evaluation/
│   └── benchmarks/
├── scripts/
├── tests/
├── notebooks/
├── dashboard/
├── artifacts/
│   ├── manifest/
│   ├── models/
│   ├── predictions/
│   └── benchmarks/
├── reports/
│   ├── data_quality/
│   ├── figures/
│   └── tables/
├── docs/
│   ├── data_dictionary.md
│   ├── decisions.md
│   ├── resources.md
│   ├── sampling_plan.md
│   ├── split_cohort.md
│   └── benchmark_design.md
└── data/
    ├── README.md
    ├── raw/
    └── sample/
```

Reusable implementation belongs in `src/ie212/`, stage entrypoints in `scripts/`, and exploratory work in `notebooks/`. Configuration files define paths, sampling, resource limits, feature definitions, and experimental parameters. Generated artifacts will be associated with run identifiers. Empty directories are retained with `.gitkeep` files, and Python packages contain `__init__.py` files.

## Documentation and Reproducibility

The authoritative project specification (`metadata.txt`), implementation guide (`agents_ie212.md`), and planning/structure workbooks (`IE212_ke_hoach.xlsx`, `IE212_cau_truc_thu_muc_cap_nhat.xlsx`) are maintained **outside the repository** in each contributor's local workspace context directory (excluded via `.gitignore`). Contributors must consult these documents before implementation; no machine-specific absolute paths or copies of those workbooks should be committed to Git.

Technical documentation is maintained in a flat `docs/` directory (`docs/main.tex` compiled with **XeLaTeX**). Analytical figures and tables belong in `reports/figures/` and `reports/tables/`, referenced through `../reports/figures/` and `../reports/tables/`. The interactive 4-tab explorer is implemented in `dashboard/app.py` using **Streamlit**.

Regenerate the RQ2/RQ3 figures and [core scaling table](reports/tables/rq3_core_scaling_summary.tex) from saved results without rerunning training or benchmarks.

```bash
python scripts/regenerate_rq2_rq3_assets.py \
  --rq2-metrics-csv reports/tables/rq2_metrics_summary.csv \
  --rq3-summary-json artifacts/full12h/benchmarks/rq3_summary.json \
  --figures-dir reports/figures --tables-dir reports/tables
```

## References

1. Luo et al. (ACM SoCC 2021), *Characterizing Microservice Dependency and Performance: Alibaba Trace Analysis*, DOI: `10.1145/3472883.3487003`.
2. Winchester, Parisis, Xu & Berthouze (2025), *Complexity at Scale: A Quantitative Analysis of an Alibaba Microservice Deployment*, `arXiv:2504.13141` (Alibaba v2022 qualitative comparison).
3. Bakhtin, Esposito, Lenarduzzi & Taibi (ICSA 2025), *Network Centrality as a New Perspective on Microservice Architecture*, `arXiv:2501.13520`.
4. Huye, Liu & Sambasivan (ACM/SPEC ICPE 2024), *Systemizing and Mitigating Topological Inconsistencies in Alibaba's Microservice Call-Graph Datasets (Casper)*, DOI: `10.1145/3629526.3645043` (Shuffled v2021 dataset: `doi:10.7910/DVN/RXIC9Z`).

## Collaboration

Development takes place in a shared repository using `feature/<task>` branches. Each change is submitted through a pull request and reviewed by the other team member before merging. Raw data, credentials, and large generated artifacts must remain outside version control. Weekly planning and repository-structure workbooks are maintained in the external workspace context directory.


---

## Architecture Upgrade & Full Implementation Status (December 2026)

All six Medallion/RQ pipeline stages and unit/E2E test suites have been implemented beyond the initial Week 1–2 scaffold:

- **Bronze -> Silver (`scripts/run_bronze.py`, `scripts/run_silver.py`)**: Added `--stream-full-oss` full 12h streaming ingestion, configurable Spark shuffle partitions (`max(32, threads * 32)` with AQE), multi-file SHA-256 lineage verification in `scripts/verify_silver.py`, DuckDB SQL 30s/60s boundary alignment verifier (`ie212.quality.window_alignment`), and strict `calls.py`/`traces.py` pairing + connected-topology validation.
- **Out-of-Core Gold SQL (`src/ie212/gold/sql_pipeline.py`, `scripts/run_gold.py`)**: Replaced row-by-row Python `.to_pylist()` loops with out-of-core DuckDB SQL (`COPY ... TO ... PARQUET`), added `is_stateful_callee` (`db`/`mc`), `container_coverage_ratio` (`--min-container-coverage`), and true co-located neighbor contention (`coloc_other_cpu_sum`, `coloc_other_mem_sum`, `coloc_other_container_count`, `coloc_other_service_count`) avoiding Alibaba Issue #119.
- **Stage Gate T45a (`scripts/run_stage_gate_t45a.py`, `ie212.quality.leakage_audit.verify_gold_parquet_dir_sql`)**: SQL-backed verification preserving valid zero-MCR recovery transitions while blocking zero-imputed targets, gap jumps, duplicate keys, split overlaps, warmup leakage, and Issue #119 expressions.
- **RQ1 Graph & Sensitivity (`scripts/run_graphs.py`, `src/ie212/graphs/`)**: Normalized discrete truncated Burr XII / LogNormal / Exponential / Power-Law MLE over `{1..cutoff}`, multi-start `L-BFGS-B`, NetworKit `SinkHandling.DistributeSinks` PageRank, out-of-core SQL 4-curve degree computation, `in_call_count` load concentration, and `rq1_sensitivity.json` (`full_graph` vs `stateless_only`, trace completeness cohorts, partition convergence).
- **RQ2 Causal Forecasting & Evaluation (`scripts/run_features.py`, `scripts/run_train.py`, `scripts/run_evaluate.py`)**: Causal millisecond `RANGE` windows, expanding pre-`t` (60-min cadence) / warmup-only graphs, 5-level ablation ladder (`A -> A_id -> B -> B_dynamic -> C`), `Persistence`, `MovingAverage`, `Ridge`, deterministic `GlobalLightGBM` (`seed=1217`, `log1p`, identical trial budget), Stage Gate T45b common-cohort parity check, Holm-Wilcoxon + 15-min moving-block bootstrap CIs, and conditional super-service `p95` + hypothetical SLO alerts.
- **RQ3 Isolated Benchmarks (`scripts/run_benchmark.py`, `src/ie212/benchmarks/`)**: Separate subprocess workers per `(engine, workload, fraction, cores)` cell with atomic JSON IPC, 25 ms process-tree RSS sampling, [spill polling](docs/benchmark_design.md#resources-and-measurement) every 25 ms for the 39 retained baseline cells and every 500 ms for the 12 Spark recovery cells carrying recovery metadata (the recovered 1-core DuckDB join cell does not record runner-version metadata in `rq3_summary.json`), sargable Parquet pushdown, Java < 17 graceful skip (`skipped_java_lt_17`), and checksum equivalence audit.
- **Dashboard & Academic Report**: 4-tab Explorer (`dashboard/app.py`), 300 DPI architecture diagram (`reports/figures/pipeline.png`), and XeLaTeX report (`docs/main.tex` with `\IfFileExists` guards for full 12h tables/figures).

---

## Full 12h Production Execution Runbook

### 1. Configure Docker Desktop and WSL2

Place the repository and volumes on storage with enough free space for Parquet and shuffle files. Example user-level `.wslconfig` settings

```ini
[wsl2]
memory=10GB
processors=8
swap=4GB
```
Restart WSL2 with `wsl --shutdown` in PowerShell. Configure `.env` from `.env.example` at the repository root.

```env
MINIO_ROOT_USER=ie212admin
MINIO_ROOT_PASSWORD=<strong-password>
IE212_DOCKER_DATA_DIR=./.docker-volumes
SPARK_DRIVER_MEMORY=6g
SPARK_EXECUTOR_MEMORY=2g
```
Start the Lakehouse stack:
```powershell
docker compose up -d --build
```

### 2. End-to-End 12h Execution Commands (Inside App Container / Linux OpenJDK 17)
The general orchestrator (`bash scripts/run_full_12h.sh`) also runs Silver telemetry ETL. To use the verified storage boundary with an existing T10 sample report, run these steps inside `ie212-spark`. Step 9 runs a fresh sweep without staging. To reproduce the verified five full-size Spark joins from the saved baseline, use [staged recovery](#rq3-staged-recovery) instead.

```bash
# 0. Acquire all 200 CASPER partitions into data/raw/mscallgraph/ if not already present
if [ "$(ls -1 data/raw/mscallgraph/partition_id=*.csv.gz 2>/dev/null | wc -l)" -lt 200 ]; then
  python scripts/download_data.py --mode dev
fi

# 1. Bronze streaming ingestion (full 12h OSS + local CASPER shards, temp downloads in /spark-tmp)
python scripts/run_bronze.py \
  --stream-full-oss \
  --include-local-casper \
  --download-dir /spark-tmp/bronze_dl \
  --output-dir artifacts/full12h/bronze

# 2. Silver calls and traces from CASPER, retaining the existing T10 sample report
python scripts/run_silver.py \
  --mode calls \
  --bronze-dir artifacts/full12h/bronze \
  --output-dir artifacts/full12h/silver \
  --quality-report-path reports/data_quality/data_quality_v1.md \
  --threads 4 \
  --memory-limit 6GB \
  --scope-note full_12h_production

# 3. Gold out-of-core SQL aggregation (require >= 80% valid container coverage)
python scripts/run_gold.py \
  --silver-dir artifacts/full12h/silver \
  --bronze-dir artifacts/full12h/bronze \
  --output-dir artifacts/full12h/gold \
  --min-container-coverage 0.80 \
  --memory-limit 6GB

# 4. Stage Gate T45a anti-leakage audit (must PASS before ML/Graphs)
python scripts/run_stage_gate_t45a.py \
  --input-dir artifacts/full12h/gold \
  --output reports/data_quality/stage_gate_t45a.md \
  --scope-note full_12h_production

# 5. RQ1 service topology, NetworKit centrality, Burr XII MLE, Luo sensitivity & T36 telemetry association
python scripts/run_graphs.py \
  --input-dir artifacts/full12h/gold \
  --output-dir artifacts/full12h/graphs \
  --figures-dir reports/figures \
  --tables-dir reports/tables \
  --memory-limit 6GB \
  --scope-note full_12h_production

# 6. RQ2 causal feature ladder (A -> A_id -> B -> B_dynamic -> C)
python scripts/run_features.py \
  --gold-dir artifacts/full12h/gold \
  --output-dir artifacts/full12h/features \
  --graph-mode expanding \
  --memory-limit 6GB

# 7. RQ2 model training (Persistence, MA, Ridge, Global LightGBM)
python scripts/run_train.py \
  --features-dir artifacts/full12h/features \
  --output-dir artifacts/full12h/models \
  --n-jobs 4

# 8. RQ2 evaluation, Holm-Wilcoxon, 15m block bootstrap & Stage Gate T45b
python scripts/run_evaluate.py \
  --predictions-dir artifacts/full12h/models \
  --gold-dir artifacts/full12h/gold \
  --features-dir artifacts/full12h/features \
  --output-dir artifacts/full12h/evaluation \
  --tables-dir reports/tables \
  --figures-dir reports/figures \
  --gate-report-path reports/data_quality/stage_gate_t45b.md \
  --scope-note full_12h_production

# 9. RQ3 subprocess-isolated benchmarks (DuckDB vs Pandas vs PySpark on OpenJDK 17; 6GB worker cap, 14400s timeout inside 9GB container)
python scripts/run_benchmark.py \
  --silver-dir artifacts/full12h/silver \
  --gold-dir artifacts/full12h/gold \
  --bronze-dir artifacts/full12h/bronze \
  --output-dir artifacts/full12h/benchmarks \
  --tables-dir reports/tables \
  --figures-dir reports/figures \
  --fractions 0.1 0.25 0.5 1.0 \
  --scaling-cores 1 2 4 8 \
  --memory-limit-gb 6 \
  --timeout-sec 14400 \
  --scope-note full_12h_production

# 10. Launch 4-tab Streamlit Explorer
streamlit run dashboard/app.py --server.port 8501 --server.address 0.0.0.0
```

### RQ3 staged recovery

Allow 14,400 s per worker. The one-core Spark join took 8064.792 s including warmup and timed runs (`rq3_summary.json`, `elapsed_sec`).

Recovery requires the companion workspace's `handover/rq3_fix_may_vy/HUONG_DAN_CHAY_LAI_RQ3_CHO_VY.md`, the original baseline and checkpoint under `artifacts/rq3-resume-14400/`, and the pre-materialized telemetry subset cache under `artifacts/rq3-resume-14400/_subsets_resume_cache/` (containing the 10%, 25% and 50% telemetry Parquet subsets required by `checkpoint_runner.py` before smoke testing). Follow sections 0–1 to check disk space, copy the launcher, verify that `_subsets_resume_cache/` is present, and set `$launch`, `$disk` and `$conf` in PowerShell. Use Tier 2 for [Linux input and shuffle staging](docs/benchmark_design.md#storage-and-comparability). Run the cache check, plan and smoke test in the same shell.

```powershell
if (!(Test-Path 'artifacts\rq3-resume-14400\_subsets_resume_cache')) { throw 'Missing _subsets_resume_cache (10%/25%/50% telemetry Parquet subsets).' }
$stage = @{ BoundedScratchGb = 50; StageNativeInputs = $true }
& $launch -Plan -StageNativeInputs -VhdxDrive $disk -SparkExtraConf $conf
& $launch @stage -SmokeTest -VhdxDrive $disk -SparkExtraConf $conf
```

After confirming native storage, resume the 13 recovery cells alongside the 39 retained cells. Check the published run ID before opening the dashboard.

```powershell
$resumeId = $null
& $launch @stage -RerunAgg01Native -VhdxDrive $disk -MinFreeGb 10 -SparkExtraConf $conf -PublishedRunId ([ref]$resumeId)
if (!$resumeId) { throw 'Recovery pending. Check the plan before resuming.' }
```
