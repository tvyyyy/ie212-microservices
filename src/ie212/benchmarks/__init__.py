"""RQ3 isolated comparative benchmark package (DuckDB vs Pandas vs PySpark)."""

from ie212.benchmarks.runner import (
    run_benchmark_suite,
    sample_process_tree_rss_mb,
    sample_spill_dir_mb,
)
from ie212.benchmarks.workloads import (
    RESULT_PREFIX,
    SUPPORTED_ENGINES,
    SUPPORTED_WORKLOADS,
    canonical_workload_name,
    detect_java_major_version,
    discover_benchmark_inputs,
    execute_workload,
)

__all__ = [
    "RESULT_PREFIX",
    "SUPPORTED_ENGINES",
    "SUPPORTED_WORKLOADS",
    "canonical_workload_name",
    "detect_java_major_version",
    "discover_benchmark_inputs",
    "execute_workload",
    "run_benchmark_suite",
    "sample_process_tree_rss_mb",
    "sample_spill_dir_mb",
]
