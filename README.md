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

As of **2 December 2026**, the Docker Linux stack, Spark/DuckDB Iceberg smoke test, source/sample data audits (`T02`, `T06`, `T07`, `T10` on 10,532,550 sample rows), and all Medallion/RQ pipeline stages (`Bronze -> Silver -> Gold SQL -> RQ1/RQ2/RQ3 -> Streamlit Dashboard`) have been implemented and verified via automated tests (`tmp_path` unit and E2E suites). Full 12-hour OSS + 200-partition CASPER production execution on the primary Docker host (Vy's `D:` drive) remains the next runtime milestone. See [task evidence](reports/data_quality/t06_sample_profile.md), [sampling scope](docs/sampling_plan.md), and [Silver runbook](docs/silver_metrics_runbook.md).

## Research Questions

| Question | Objective | Planned evidence |
| --- | --- | --- |
| **RQ1 — Dependency structure and service importance** | Characterize trace-level call graphs and service dependency networks; examine relationships between structural importance, load, resources, and latency. | Trace size and depth; communication types by depth; degree distributions; load concentration and load inequality; centrality rankings (`Degree`, `PageRank`, `Approximate Betweenness`, `K-core`); candidate **Burr** distribution fitting (accounting for discreteness and Luo et al.'s 99th-percentile tail truncation) and qualitative comparison with prior studies. |
| **RQ2 — Predictive value of graph and co-location features** | Determine whether graph structure and co-located resource activity improve next-minute mean RPC latency prediction beyond service history. | Persistence and Moving Average baselines; Ridge Regression and Global LightGBM; A/B/C ablation on a common cohort with effect size and paired Wilcoxon signed-rank + Holm correction where applicable; pooled and per-service MAE and RMSE. Conditional extensions: P95 from individual observed calls and threshold/hypothetical SLO alerts (`PR-AUC`, precision, recall, F1, alert rate). |
| **RQ3 — Data processing performance** | Compare Spark, DuckDB, and Pandas on equivalent workloads as input size increases under controlled resource limits. | Runtime, peak memory, measurable spill (or `NA`), result-equivalence checks, repeated measurements (≥3 runs), 1/2/4/8-core scaling on a representative parallelizable workload, and explicit OOM/timeout/unsupported records. |

## Proposed Pipeline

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

    bronze["Bronze — MinIO<br/>Immutable raw inputs<br/>Partitioned Parquet and file lineage"]
    silver["Silver — Iceberg REST (metrics) & Python/PyArrow ZSTD Parquet (calls/traces)<br/>DuckDB traceid scan/sort; 6-rpctype normalization & quality flags<br/>Caller/callee separation, deduplication, and trace-tree validation<br/>30s-to-60s time alignment and entity joins"]
    gold["Gold — Out-of-core DuckDB SQL Parquet<br/>Trace statistics and service edges<br/>Service-minute metrics and next-minute labels"]
    ingest --> bronze
    bronze -->|"PySpark / DuckDB + PyArrow"| silver
    silver -->|"DuckDB SQL"| gold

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
    silver --> benchinput
    benchinput --> rq3

    outputs["Research outputs<br/>Quality reports, tables, figures, models, and predictions<br/>Streamlit dashboard, XeLaTeX report, reproducibility docs"]
    rq1 --> outputs
    rq2 --> outputs
    ext -.-> outputs
    rq3 --> outputs
    style ext stroke-dasharray: 5 5
```

MinIO provides object storage (`9000`/`9001`), Parquet provides the columnar file representation, and Apache Iceberg manages the 8 Silver telemetry tables (`node`, `ms_resource`, `ms_rt_qps`, their quarantine tables, and minute projections) through an **Iceberg REST Catalog** (`8181`, backed by `s3://silver/warehouse`) deployed on Docker Linux on the primary execution host. **PySpark 4.1.4** (`iceberg-spark-runtime-4.1_2.13:1.11.0`) executes Silver telemetry ETL (exporting local ZSTD Parquet snapshots alongside Iceberg tables) and Spark RQ3 workloads, while **DuckDB 2.0.1** scans and sorts CASPER partitions by `traceid` for **Python/PyArrow** (`silver/calls.py`, `silver/traces.py`) to normalize all 6 `rpctype`s and validate connected trace trees into Silver ZSTD Parquet snapshots (`T13/T14`), and executes out-of-core Gold SQL aggregation (`T17–T20, T24`) and causal feature engineering (`T25–T26`) directly on ZSTD Parquet snapshots, and **NetworKit 11.3** computes all four centrality measures (`Degree`, `PageRank`, `EstimateBetweenness`, `CoreDecomposition`) on Python 3.12. The Spark deployment operates locally; distributed multi-node scalability claims require separate empirical evidence.

RQ3 evaluates transformations on fixed, documented ZSTD Parquet snapshots from Bronze/Silver (`artifacts/full12h/`). Native DuckDB `iceberg_scan('s3://...')` via REST catalog `ATTACH` was validated in `T08`; because Gold tables and Silver calls are persisted directly as Parquet snapshots rather than Iceberg tables in `s3://gold`, RQ3 compares DuckDB, Pandas, and PySpark directly over the shared Parquet snapshots so no separate catalog-export step confounds engine timings.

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

The workloads comprise service-minute metric aggregation, joins between metrics and container/host resources, and service-edge aggregation. Each engine will process **10%, 25%, 50%, and 100% of the declared benchmark input**, subject to feasible resource limits. These percentages do not imply coverage of the entire Alibaba dataset.

Output equivalence will be checked before performance comparisons. Each configuration will be executed at least three times, with resource limits, cache policy, materialization, and measurement boundaries documented. Runtime, peak memory, and measurable spill will be retained alongside out-of-memory, timeout, and unsupported-operation outcomes. A separate experiment will consider 1/2/4/8 cores where hardware and engine capabilities permit meaningful parallel execution.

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

Reproducibility records will include data manifests, seeds, sampling scope, environment versions, resource budgets, split boundaries, model parameters, graph snapshots, and benchmark conditions. Results will be reported as measured, including cases where additional features do not improve prediction or a single-machine engine outperforms Spark.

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
- **RQ3 Isolated Benchmarks (`scripts/run_benchmark.py`, `src/ie212/benchmarks/`)**: Separate subprocess workers per `(engine, workload, fraction, cores)` cell with atomic JSON IPC, 25ms recursive process-tree RSS and temporary spill (`spill_mb`) polling (Linux `/proc` + JVM / Windows `psapi` / `psutil`), sargable Parquet pushdown, Java < 17 graceful skip (`skipped_java_lt_17`), and checksum equivalence audit.
- **Dashboard & Academic Report**: 4-tab Explorer (`dashboard/app.py`), 300 DPI architecture diagram (`reports/figures/pipeline.png`), and XeLaTeX report (`docs/main.tex` with `\IfFileExists` guards for full 12h tables/figures).

---

## Full 12h Production Execution Runbook on Vy's Host (`D:` Drive)

Vy's Windows 11 + Docker Desktop (WSL2) machine has ~154 GB free on `D:` and ~21.8 GB free on `C:`. **Do NOT store MinIO/Iceberg/Spark volumes or Parquet artifacts on `C:`.**

### 1. Cap WSL2 Memory & Place Repo/Volumes on `D:`
Create or update `C:\Users\<VyUser>\.wslconfig`:
```ini
[wsl2]
memory=10GB
processors=8
swap=4GB
```
Restart WSL2 once (`wsl --shutdown` in PowerShell), then clone/pull onto `D:\ie212-microservices` (or `<REPO_ON_D_DRIVE>`), create `D:\ie212_data\docker_volumes\{minio,iceberg-rest,spark-tmp}`, and configure `.env`:
```env
MINIO_ROOT_USER=ie212admin
MINIO_ROOT_PASSWORD=<strong-password>
IE212_DOCKER_DATA_DIR=D:/ie212_data/docker_volumes
SPARK_DRIVER_MEMORY=6g
SPARK_EXECUTOR_MEMORY=2g
```
Start the Lakehouse stack:
```powershell
cd D:\ie212-microservices
docker compose up -d --build
```

### 2. End-to-End 12h Execution Commands (Inside App Container / Linux OpenJDK 17)
Or run the unified orchestrator inside `ie212-spark` (`bash scripts/run_full_12h.sh`), or execute step-by-step:
```bash
# 0. Acquire 200 CASPER partitions into data/raw/mscallgraph/ if not already downloaded
if ! ls data/raw/mscallgraph/partition_id=*.csv.gz >/dev/null 2>&1; then
  python scripts/download_data.py --mode dev
fi

# 1. Bronze streaming ingestion (full 12h OSS + local CASPER shards, temp downloads in /spark-tmp on D:)
python scripts/run_bronze.py \
  --stream-full-oss \
  --include-local-casper \
  --download-dir /spark-tmp/bronze_dl \
  --output-dir artifacts/full12h/bronze

# 2. Silver metrics (PySpark 4.1.4 + Iceberg REST) + Silver calls & traces (DuckDB traceid scan/sort + Python/PyArrow 6-rpctype normalization & trace-tree validation)
python scripts/run_silver.py \
  --mode all \
  --bronze-dir artifacts/full12h/bronze \
  --output-dir artifacts/full12h/silver \
  --report reports/data_quality/t10_silver_acceptance.json \
  --quality-report-path reports/data_quality/data_quality_v1.md \
  --threads 4 \
  --shuffle-partitions 64 \
  --memory-limit 6GB \
  --scope-note full_12h_production

python scripts/verify_silver.py \
  --report reports/data_quality/t10_silver_acceptance.json \
  --silver-dir artifacts/full12h/silver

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

# 9. RQ3 subprocess-isolated benchmarks (DuckDB vs Pandas vs PySpark on OpenJDK 17; 6GB worker cap, 7200s timeout inside 9GB container)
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
  --timeout-sec 7200 \
  --scope-note full_12h_production

# 10. Launch 4-tab Streamlit Explorer
streamlit run dashboard/app.py --server.port 8501 --server.address 0.0.0.0
```
