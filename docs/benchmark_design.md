# Benchmark Design

## Verified design and execution — 14 December 2026

The [production CSV](../reports/tables/rq3_benchmark_summary.csv) covers **52/52** configurations in `full_12h_production`. Of these, 45 finished with `ok` and seven Pandas workers reached `oom`. All 12 workload/fraction checks passed row-count and checksum equivalence across successful engines (`rq3_equivalence_check.json`).

- **36 size_scaling cells** compare PySpark, DuckDB and Pandas at 10%, 25%, 50% and 100% of the benchmark input. Workloads aggregate service-minute metrics, join metrics to container and host resources after 30s-to-60s alignment, and aggregate service edges. Spark and DuckDB use four cores, Pandas one.
- **16 core_scaling cells** measure Spark and DuckDB on the full join and edge workloads at 1, 2, 4 and 8 cores. The [core table](../reports/tables/rq3_core_scaling_summary.tex) reports speedup as median execution time at one core divided by that at the target core count, always within the same engine, workload and `core_scaling` mode. The one-core DuckDB join was recovered separately. Its median became the baseline for recalculating the retained 2-, 4- and 8-core speedups.

### Resources and measurement

Each worker uses `memory_limit_gb=6`. The Pandas RSS guard stops the worker at 1.15× the budget (6 × 1024 × 1.15 ≈ 7,066 MB). Both runner versions sample process-tree RSS every 25 ms. Temporary storage polling was 25 ms in the 39 retained baseline cells (`9552a87`) and 500 ms in the 12 Spark [recovery cells](../README.md#rq3-staged-recovery) whose recovery metadata is recorded in `rq3_summary.json`; the recovered 1-core DuckDB join cell was merged from checkpoint without runner-version polling metadata in the published JSON. The longer 500 ms interval can miss short spill peaks. `spill_mb` records peak observed disk usage for successful Spark and DuckDB cells. Pandas reports `NA`. Compare `t_exec_median_sec` with its IQR separately from `t_init_sec`.

### Storage and comparability

[Full 12h inputs](../reports/data_quality/data_quality_v1.md#L93) are Bronze OSS Parquet for telemetry and Silver `calls_canonical` ZSTD Parquet from 200 CASPER partitions for edges. In `rq3_summary.json`, `spark_input_storage` is recorded directly for six 100% Spark telemetry cells: five `join_metrics_resources_host` cells (one size run and four core runs) staged both input and shuffle on `container_linux_filesystem` because WSL2 9p hit `order:4` page-allocation limits, while `aggregate_metrics` at 100% recorded `host_bind_mount_drvfs`. The remaining telemetry cells do not emit `spark_input_storage` in the published JSON and read through the default container bind-mount paths per the execution configuration. Storage can therefore affect cross-engine timing comparisons.

At (fraction 1.0, 4 cores), Spark join medians were 1014.9528 s in `size_scaling` and 786.6484 s in `core_scaling`, both yielding 841996 rows. The two four-core measurements ran in separate sessions with potentially different cache state and host I/O contention. These are independent observations. Mixing them in a speedup ratio would confound core count with session variance.

### Implementation Notes (1 December 2026)
- Benchmark suite executes each `(engine, workload, fraction, cores)` cell in an isolated `subprocess.Popen` worker (`python -m ie212.benchmarks.worker`) polling recursive process-tree RSS every 25ms (`psutil` when available -> Linux `/proc` VmRSS including JVM child processes -> Windows `psapi` `WorkingSetSize`).
- `join_metrics_resources_host` (aliased to `join_hybrid_features`), `aggregate_metrics`, and `aggregate_edges` enforce deterministic row-count and relative `1e-6` checksum equivalence prior to reporting timings; hosts without Java >= 17 record `skipped_java_lt_17` cleanly.
