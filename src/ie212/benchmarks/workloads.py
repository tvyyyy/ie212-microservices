"""Equivalent RQ3 benchmark workloads across DuckDB, Pandas, and PySpark."""

from __future__ import annotations

import gc
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
from typing import Any, Mapping, Sequence

import duckdb
import numpy as np
import pandas as pd

RESULT_PREFIX = "IE212_BENCH_RESULT:"

_SENTINEL_SET: frozenset[str] = frozenset({"", "(?)", "NAN", "NULL", "null", "None"})
_SENTINELS_SQL = "('', '(?)', 'NAN', 'NULL', 'null', 'None')"
_JAVA_VERSION_RE = re.compile(r'version\s+"(\d+)(?:\.(\d+))?')

SUPPORTED_ENGINES: tuple[str, ...] = ("duckdb", "pandas", "spark")
SUPPORTED_WORKLOADS: tuple[str, ...] = (
    "aggregate_metrics",
    "join_metrics_resources_host",
    "aggregate_edges",
)

WORKLOAD_ALIASES: dict[str, str] = {
    "join_hybrid_features": "join_metrics_resources_host",
}

_DUCKDB_TMP_DIRS: dict[int, Path] = {}
_SPARK_TMP_DIRS: dict[int, tuple[Path, str | None]] = {}

_DUCKDB_INT_TYPES: frozenset[str] = frozenset(
    {
        "TINYINT",
        "SMALLINT",
        "INTEGER",
        "BIGINT",
        "HUGEINT",
        "UTINYINT",
        "USMALLINT",
        "UINTEGER",
        "UBIGINT",
        "UHUGEINT",
        "INT",
        "INT1",
        "INT2",
        "INT4",
        "INT8",
    }
)
_DUCKDB_FLOAT_TYPES: frozenset[str] = frozenset({"FLOAT", "REAL", "DOUBLE", "FLOAT4", "FLOAT8"})
_SPARK_INT_TYPES: frozenset[str] = frozenset({"bigint", "int", "smallint", "tinyint", "long", "short", "byte"})
_SPARK_FLOAT_TYPES: frozenset[str] = frozenset({"double", "float"})


def _is_duckdb_int_type(dtype_upper: str) -> bool:
    return dtype_upper.upper().strip() in _DUCKDB_INT_TYPES


def _is_duckdb_float_type(dtype_upper: str) -> bool:
    return dtype_upper.upper().strip() in _DUCKDB_FLOAT_TYPES


def _is_duckdb_varchar_type(dtype_upper: str) -> bool:
    t = dtype_upper.upper().strip()
    return t.startswith("VARCHAR") or t in ("TEXT", "STRING", "CHAR")


def _is_duckdb_bool_type(dtype_upper: str) -> bool:
    return dtype_upper.upper().strip() in ("BOOLEAN", "BOOL")


def canonical_workload_name(name: str) -> str:
    return WORKLOAD_ALIASES.get(str(name), str(name))


def detect_java_major_version() -> tuple[int | None, str]:
    """Return `(major_version, raw_output)` for the active JVM, or `(None, reason)` if missing."""
    try:
        proc = subprocess.run(
            ["java", "-version"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (FileNotFoundError, OSError, subprocess.SubprocessError) as exc:
        return None, f"java unavailable: {exc}"
    combined = (proc.stderr or "") + "\n" + (proc.stdout or "")
    match = _JAVA_VERSION_RE.search(combined)
    if not match:
        return None, combined.strip()[:120] or "unparsed java -version"
    first = int(match.group(1))
    second = int(match.group(2)) if match.group(2) else 0
    major = second if first == 1 else first
    return major, combined.splitlines()[0].strip() if combined.splitlines() else str(major)


def resolve_parquet_files(candidates: Sequence[Path]) -> list[str]:
    for cand in candidates:
        files: list[Path] = []
        if cand.is_file():
            files = [cand]
        elif cand.is_dir():
            files = sorted(cand.rglob("*.parquet"))
        if files:
            return [f.resolve().as_posix() for f in files]
    return []


def discover_benchmark_inputs(
    *,
    silver_dir: str | Path,
    gold_dir: str | Path | None = None,
    bronze_dir: str | Path | None = None,
) -> dict[str, list[str]]:
    """Discover Parquet inputs for the three RQ3 workloads without touching repo fallbacks."""
    s_root = Path(silver_dir)
    roots = [s_root]
    if gold_dir is not None:
        roots.append(Path(gold_dir))
    if bronze_dir is not None:
        roots.append(Path(bronze_dir))
    if (s_root.parent / "bronze").is_dir():
        roots.append(s_root.parent / "bronze")

    calls = resolve_parquet_files(
        [
            p
            for r in roots
            for p in (
                r / "calls_canonical",
                r / "calls_canonical.parquet",
                r / "canonical_calls.parquet",
                r / "annotated_calls.parquet",
                r / "dataset=casper_mscallgraph",
                r / "dataset=ms_call_graph",
            )
        ]
    )
    qps = resolve_parquet_files(
        [
            p
            for r in roots
            for p in (
                r / "ms_rt_qps",
                r / "dataset=oss_msrtqps",
                r / "metrics_minute",
                r / "ms_rt_qps.parquet",
            )
        ]
    )
    res = resolve_parquet_files(
        [
            p
            for r in roots
            for p in (
                r / "ms_resource",
                r / "dataset=oss_msresource",
                r / "ms_resource.parquet",
                r / "ms_resource_minute",
                r / "resource_minute",
            )
        ]
    )
    node = resolve_parquet_files(
        [
            p
            for r in roots
            for p in (
                r / "node",
                r / "dataset=oss_node",
                r / "node.parquet",
                r / "node_minute",
            )
        ]
    )
    return {
        "calls_canonical": calls,
        "ms_rt_qps": qps,
        "ms_resource": res,
        "node": node,
    }


def _sql_list(paths: Sequence[str]) -> str:
    return "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in paths) + "]"


def _describe_parquet_types(con: duckdb.DuckDBPyConnection, paths: Sequence[str]) -> dict[str, str]:
    rows = con.execute(
        f"DESCRIBE SELECT * FROM read_parquet({_sql_list(paths)}, union_by_name=true)"
    ).fetchall()
    return {str(r[0]): str(r[1]).upper() for r in rows}


def _minute_expr(cols: set[str], col_types: Mapping[str, str] | None = None) -> str:
    types = col_types or {}
    if "minute_ts" in cols:
        if _is_duckdb_int_type(types.get("minute_ts", "")):
            return "CAST(minute_ts AS BIGINT)" if types.get("minute_ts") != "BIGINT" else "minute_ts"
        return "TRY_CAST(minute_ts AS BIGINT)"
    if "timestamp" in cols:
        if _is_duckdb_int_type(types.get("timestamp", "")):
            ts_c = "CAST(timestamp AS BIGINT)" if types.get("timestamp") != "BIGINT" else "timestamp"
            return f"({ts_c} // 60000) * 60000"
        return "(TRY_CAST(timestamp AS BIGINT) // 60000) * 60000"
    return ""


def _sargable_telemetry_cutoff_where(col_types: Mapping[str, str], tel_cutoff: int) -> str:
    """Build sargable Parquet predicate equivalent to `minute_bucket >= 0 AND minute_bucket <= tel_cutoff`."""
    if "minute_ts" in col_types:
        if _is_duckdb_int_type(col_types["minute_ts"]):
            return f"minute_ts IS NOT NULL AND minute_ts >= 0 AND minute_ts <= {int(tel_cutoff)}"
        return (
            "TRY_CAST(minute_ts AS BIGINT) IS NOT NULL "
            "AND TRY_CAST(minute_ts AS BIGINT) >= 0 "
            f"AND TRY_CAST(minute_ts AS BIGINT) <= {int(tel_cutoff)}"
        )
    if "timestamp" in col_types:
        ts_upper = ((int(tel_cutoff) // 60000) + 1) * 60000
        if _is_duckdb_int_type(col_types["timestamp"]):
            return f"timestamp IS NOT NULL AND timestamp >= 0 AND timestamp < {ts_upper}"
        return (
            "TRY_CAST(timestamp AS BIGINT) IS NOT NULL "
            "AND TRY_CAST(timestamp AS BIGINT) >= 0 "
            f"AND (TRY_CAST(timestamp AS BIGINT) // 60000) * 60000 <= {int(tel_cutoff)}"
        )
    return ""


def _copy_sql(con: duckdb.DuckDBPyConnection, select_sql: str, dst: Path) -> None:
    target = dst.as_posix().replace("'", "''")
    con.execute(f"COPY ({select_sql}) TO '{target}' (FORMAT PARQUET, COMPRESSION 'ZSTD')")


def _resolve_duckdb_temp_dir(fallback_parent: Path | None = None) -> Path:
    for env_key in ("IE212_BENCH_SPILL_DIR", "IE212_BENCH_WORKER_TMP", "TMPDIR", "SPARK_LOCAL_DIRS"):
        raw_val = os.environ.get(env_key, "").strip()
        if not raw_val:
            continue
        first_val = raw_val.split(",")[0].strip()
        if first_val:
            try:
                base = Path(first_val)
                base.mkdir(parents=True, exist_ok=True)
                return Path(tempfile.mkdtemp(prefix="ie212_duckdb_", dir=str(base)))
            except OSError:
                continue
    if fallback_parent is not None:
        try:
            fallback_parent.mkdir(parents=True, exist_ok=True)
            return Path(tempfile.mkdtemp(prefix=".duckdb_tmp_", dir=str(fallback_parent)))
        except OSError:
            pass
    if Path("/spark-tmp").is_dir():
        try:
            return Path(tempfile.mkdtemp(prefix="ie212_duckdb_", dir="/spark-tmp"))
        except OSError:
            pass
    return Path(tempfile.mkdtemp(prefix="ie212_duckdb_"))


def materialize_nested_subsets(
    inputs: Mapping[str, Sequence[str]],
    *,
    subsets_dir: str | Path,
    fractions: Sequence[float],
    memory_limit_gb: int = 4,
) -> dict[float, dict[str, list[str]]]:
    """Create nested deterministic subsets for fractions < 1.0; reuse originals for 1.0.

    Uses synchronized chronological minute windows for telemetry (`ms_rt_qps`, `ms_resource`, `node`)
    so metric blocks and 30s/60s joins stay aligned, and deterministic partition prefixes for
    sharded `calls_canonical` (or chronological minute windows when stored as a single file).
    """
    base_dir = Path(subsets_dir)
    base_dir.mkdir(parents=True, exist_ok=True)
    sorted_fracs = sorted({round(float(f), 4) for f in fractions if 0.0 < float(f) <= 1.0})
    out: dict[float, dict[str, list[str]]] = {}

    fracs_lt_1 = [f for f in sorted_fracs if f < 0.9999]
    if 1.0 in sorted_fracs or any(f >= 0.9999 for f in sorted_fracs):
        out[1.0] = {k: list(v) for k, v in inputs.items()}

    if not fracs_lt_1:
        return out

    tmp_dir = _resolve_duckdb_temp_dir(base_dir).resolve()
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET enable_progress_bar = false")
        con.execute(f"SET memory_limit = '{max(1, int(memory_limit_gb))}GB'")
        con.execute(f"SET threads = {max(1, min(4, os.cpu_count() or 2))}")
        con.execute(f"SET temp_directory = '{tmp_dir.as_posix().replace(chr(39), chr(39)*2)}'")

        table_cols: dict[str, set[str]] = {}
        table_col_types: dict[str, dict[str, str]] = {}
        table_counts: dict[str, int] = {}
        for tbl_name, files in inputs.items():
            if not files:
                table_cols[tbl_name] = set()
                table_col_types[tbl_name] = {}
                table_counts[tbl_name] = 0
                continue
            view_name = f"v_sub_{tbl_name}"
            con.execute(
                f"CREATE OR REPLACE TEMP VIEW {view_name} AS SELECT * FROM read_parquet({_sql_list(files)}, union_by_name=true)"
            )
            ctypes = {str(r[0]): str(r[1]).upper() for r in con.execute(f"DESCRIBE {view_name}").fetchall()}
            table_col_types[tbl_name] = ctypes
            table_cols[tbl_name] = set(ctypes.keys())
            table_counts[tbl_name] = int(con.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()[0])

        # Synchronized chronological minute support across telemetry tables
        unique_minutes: list[int] = []
        qps_cols = table_cols.get("ms_rt_qps", set())
        qps_types = table_col_types.get("ms_rt_qps", {})
        if inputs.get("ms_rt_qps") and _minute_expr(qps_cols, qps_types):
            q_expr = _minute_expr(qps_cols, qps_types)
            q_src_col = "minute_ts" if "minute_ts" in qps_cols else "timestamp"
            if _is_duckdb_int_type(qps_types.get(q_src_col, "")):
                q_where = f"{q_src_col} IS NOT NULL AND {q_src_col} >= 0"
            else:
                q_where = f"({q_expr}) IS NOT NULL AND ({q_expr}) >= 0"
            unique_minutes = [
                int(r[0])
                for r in con.execute(
                    f"SELECT DISTINCT ({q_expr}) AS m FROM v_sub_ms_rt_qps WHERE {q_where} ORDER BY 1"
                ).fetchall()
            ]
        if not unique_minutes:
            tel_queries: list[str] = []
            for tbl_name in ("ms_rt_qps", "ms_resource", "node"):
                t_cols = table_cols.get(tbl_name, set())
                t_types = table_col_types.get(tbl_name, {})
                expr = _minute_expr(t_cols, t_types)
                if inputs.get(tbl_name) and expr:
                    src_col = "minute_ts" if "minute_ts" in t_cols else "timestamp"
                    if _is_duckdb_int_type(t_types.get(src_col, "")):
                        t_where = f"{src_col} IS NOT NULL AND {src_col} >= 0"
                    else:
                        t_where = f"({expr}) IS NOT NULL AND ({expr}) >= 0"
                    tel_queries.append(
                        f"SELECT DISTINCT ({expr}) AS m FROM v_sub_{tbl_name} WHERE {t_where}"
                    )
            if tel_queries:
                unique_minutes = [
                    int(r[0])
                    for r in con.execute(
                        f"SELECT DISTINCT m FROM ({' UNION '.join(tel_queries)}) ORDER BY 1"
                    ).fetchall()
                ]

        # Call minute support (when calls_canonical has fewer than 4 partition files)
        call_files = list(inputs.get("calls_canonical", ()))
        call_cols = table_cols.get("calls_canonical", set())
        call_types = table_col_types.get("calls_canonical", {})
        call_ts_col = "timestamp_ms" if "timestamp_ms" in call_cols else ("timestamp" if "timestamp" in call_cols else None)
        call_ts_is_int = bool(call_ts_col and _is_duckdb_int_type(call_types.get(call_ts_col, "")))
        call_minutes: list[int] = []
        if 0 < len(call_files) < 4 and call_ts_col is not None:
            if call_ts_is_int:
                c_cast = f"CAST({call_ts_col} AS BIGINT)" if call_types[call_ts_col] != "BIGINT" else call_ts_col
                call_minutes = [
                    int(r[0])
                    for r in con.execute(
                        f"""
                        SELECT DISTINCT ({c_cast} // 60000) * 60000 AS m
                        FROM v_sub_calls_canonical
                        WHERE {call_ts_col} IS NOT NULL AND {call_ts_col} >= 0
                        ORDER BY 1
                        """
                    ).fetchall()
                ]
            else:
                call_minutes = [
                    int(r[0])
                    for r in con.execute(
                        f"""
                        SELECT DISTINCT (TRY_CAST({call_ts_col} AS BIGINT) // 60000) * 60000 AS m
                        FROM v_sub_calls_canonical
                        WHERE TRY_CAST({call_ts_col} AS BIGINT) IS NOT NULL
                          AND TRY_CAST({call_ts_col} AS BIGINT) >= 0
                        ORDER BY 1
                        """
                    ).fetchall()
                ]

        for frac in fracs_lt_1:
            tag = f"frac_{int(round(frac * 1000)):04d}"
            fdir = base_dir / tag
            fdir.mkdir(parents=True, exist_ok=True)
            frac_map: dict[str, list[str]] = {}

            tel_cutoff: int | None = None
            if len(unique_minutes) >= 2:
                k = max(1, int(math.ceil(frac * len(unique_minutes))))
                tel_cutoff = unique_minutes[min(k - 1, len(unique_minutes) - 1)]

            for tbl_name, files in inputs.items():
                if not files:
                    frac_map[tbl_name] = []
                    continue

                if tbl_name == "calls_canonical" and len(files) >= 4:
                    k_files = max(1, int(math.ceil(frac * len(files))))
                    frac_map[tbl_name] = list(files[:k_files])
                    continue

                dst = (fdir / f"{tbl_name}.parquet").resolve()
                if not dst.is_file():
                    if tbl_name == "calls_canonical" and len(call_minutes) >= 2 and call_ts_col is not None:
                        ck = max(1, int(math.ceil(frac * len(call_minutes))))
                        c_cutoff = call_minutes[min(ck - 1, len(call_minutes) - 1)]
                        if call_ts_is_int:
                            c_upper = ((int(c_cutoff) // 60000) + 1) * 60000
                            _copy_sql(
                                con,
                                f"""
                                SELECT * FROM v_sub_calls_canonical
                                WHERE {call_ts_col} IS NOT NULL
                                  AND {call_ts_col} >= 0
                                  AND {call_ts_col} < {c_upper}
                                """,
                                dst,
                            )
                        else:
                            _copy_sql(
                                con,
                                f"""
                                SELECT * FROM v_sub_calls_canonical
                                WHERE TRY_CAST({call_ts_col} AS BIGINT) IS NOT NULL
                                  AND TRY_CAST({call_ts_col} AS BIGINT) >= 0
                                  AND (TRY_CAST({call_ts_col} AS BIGINT) // 60000) * 60000 <= {c_cutoff}
                                """,
                                dst,
                            )
                    elif tbl_name in ("ms_rt_qps", "ms_resource", "node") and tel_cutoff is not None:
                        t_where = _sargable_telemetry_cutoff_where(table_col_types.get(tbl_name, {}), tel_cutoff)
                        if t_where:
                            _copy_sql(
                                con,
                                f"SELECT * FROM v_sub_{tbl_name} WHERE {t_where}",
                                dst,
                            )
                        else:
                            total_rows = table_counts[tbl_name]
                            target_rows = max(1, int(math.ceil(frac * total_rows))) if total_rows > 0 else 0
                            _copy_sql(con, f"SELECT * FROM v_sub_{tbl_name} LIMIT {target_rows}", dst)
                    else:
                        total_rows = table_counts[tbl_name]
                        target_rows = max(1, int(math.ceil(frac * total_rows))) if total_rows > 0 else 0
                        _copy_sql(con, f"SELECT * FROM v_sub_{tbl_name} LIMIT {target_rows}", dst)
                frac_map[tbl_name] = [dst.as_posix()]
            out[frac] = frac_map
    finally:
        try:
            con.close()
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            shutil.rmtree(base_dir / ".duckdb_tmp", ignore_errors=True)
    return out


# ---------------------------------------------------------------------------
# Engine Initializers & Workload Runners
# ---------------------------------------------------------------------------


def init_engine(engine: str, *, cores: int, memory_limit_gb: int) -> Any:
    """Initialize engine session/handle so cold-start cost is measured separately."""
    if engine == "duckdb":
        con = duckdb.connect(":memory:")
        con.execute("SET enable_progress_bar = false")
        con.execute(f"SET memory_limit = '{max(1, int(memory_limit_gb))}GB'")
        con.execute(f"SET threads = {max(1, int(cores))}")
        duck_tmp = _resolve_duckdb_temp_dir()
        con.execute(f"SET temp_directory = '{duck_tmp.resolve().as_posix().replace(chr(39), chr(39)*2)}'")
        _DUCKDB_TMP_DIRS[id(con)] = duck_tmp
        return con
    if engine == "pandas":
        return {"cores": 1, "memory_limit_gb": int(memory_limit_gb)}
    if engine == "spark":
        java_major, msg = detect_java_major_version()
        if java_major is None or java_major < 17:
            raise RuntimeError(f"SKIP_JAVA_LT_17:{msg}")
        from pyspark.sql import SparkSession

        spark_base_raw = (
            os.environ.get("IE212_BENCH_SPILL_DIR")
            or os.environ.get("IE212_BENCH_WORKER_TMP")
            or os.environ.get("TMPDIR")
            or os.environ.get("SPARK_LOCAL_DIRS")
            or ""
        ).strip()
        first_spark_base = spark_base_raw.split(",")[0].strip() if spark_base_raw else ""
        spark_local_dir: Path | None = None
        prev_spark_env = os.environ.get("SPARK_LOCAL_DIRS")

        builder = (
            SparkSession.builder.appName(f"ie212-bench-c{cores}")
            .master(f"local[{max(1, int(cores))}]")
            .config("spark.driver.memory", f"{max(1, int(memory_limit_gb))}g")
            .config("spark.sql.shuffle.partitions", "128")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.ui.enabled", "false")
            .config("spark.cleaner.referenceTracking", "true")
            .config("spark.cleaner.referenceTracking.blocking", "true")
            .config("spark.cleaner.referenceTracking.blocking.shuffle", "true")
            .config("spark.cleaner.periodicGC.interval", "2min")
            .config("spark.shuffle.checksum.enabled", "true")
            .config("spark.shuffle.detectCorrupt", "true")
            .config("spark.ui.retainedJobs", "1")
            .config("spark.ui.retainedStages", "1")
            .config("spark.sql.ui.retainedExecutions", "1")
        )
        if first_spark_base:
            base_p = Path(first_spark_base)
            base_p.mkdir(parents=True, exist_ok=True)
            if os.environ.get("IE212_BENCH_SPILL_DIR") or os.environ.get("IE212_BENCH_WORKER_TMP"):
                spark_local_dir = (base_p / "spark_local").resolve()
                spark_local_dir.mkdir(parents=True, exist_ok=True)
            else:
                spark_local_dir = Path(tempfile.mkdtemp(prefix="spark_local_", dir=str(base_p))).resolve()
            builder = builder.config("spark.local.dir", str(spark_local_dir))
            os.environ["SPARK_LOCAL_DIRS"] = str(spark_local_dir)
        try:
            spark = builder.getOrCreate()
        except Exception:
            if spark_local_dir is not None:
                if prev_spark_env is None:
                    os.environ.pop("SPARK_LOCAL_DIRS", None)
                else:
                    os.environ["SPARK_LOCAL_DIRS"] = prev_spark_env
                shutil.rmtree(spark_local_dir, ignore_errors=True)
            raise
        if spark_local_dir is not None:
            _SPARK_TMP_DIRS[id(spark)] = (spark_local_dir, prev_spark_env)
        spark.sparkContext.setLogLevel("ERROR")
        return spark
    raise ValueError(f"Unsupported benchmark engine: {engine!r}")


def close_engine(engine: str, handle: Any) -> None:
    if handle is None:
        return
    if engine == "duckdb":
        tmp_dir = _DUCKDB_TMP_DIRS.pop(id(handle), None)
        try:
            handle.close()
        finally:
            if tmp_dir is not None:
                shutil.rmtree(tmp_dir, ignore_errors=True)
    elif engine == "spark":
        spark_meta = _SPARK_TMP_DIRS.pop(id(handle), None)
        try:
            handle.stop()
        finally:
            if spark_meta is not None:
                spark_local_dir, prev_spark_env = spark_meta
                if prev_spark_env is None:
                    os.environ.pop("SPARK_LOCAL_DIRS", None)
                else:
                    os.environ["SPARK_LOCAL_DIRS"] = prev_spark_env
                shutil.rmtree(spark_local_dir, ignore_errors=True)


def _read_parquet_projected_pandas(
    files: Sequence[str],
    wanted: Sequence[str],
    *,
    metric_pushdown: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Read Parquet files in Pandas with column projection and optional string-typed Arrow metric pushdown."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    if not files:
        return pd.DataFrame()
    frames: list[pd.DataFrame] = []
    for p in files:
        schema = pq.read_schema(p)
        schema_names = set(schema.names)
        cols = [c for c in wanted if c in schema_names]
        arrow_filters: list[tuple[str, str, list[str]]] | None = None
        if metric_pushdown is not None and "metric" in schema_names:
            mtype = schema.field("metric").type
            if (
                pa.types.is_string(mtype)
                or pa.types.is_large_string(mtype)
                or (
                    pa.types.is_dictionary(mtype)
                    and (pa.types.is_string(mtype.value_type) or pa.types.is_large_string(mtype.value_type))
                )
            ):
                arrow_filters = [("metric", "in", list(metric_pushdown))]
        if arrow_filters is not None:
            frames.append(pd.read_parquet(p, columns=cols if cols else None, filters=arrow_filters))
        else:
            frames.append(pd.read_parquet(p, columns=cols if cols else None))
    if len(frames) == 1:
        return frames[0]
    non_empty = [f for f in frames if len(f) > 0]
    if not non_empty:
        return frames[0]
    if len(non_empty) == 1:
        return non_empty[0]
    return pd.concat(non_empty, ignore_index=True, copy=False)


def _duckdb_qps_sql_parts(col_types: Mapping[str, str]) -> dict[str, str]:
    ms_is_str = _is_duckdb_varchar_type(col_types.get("msname", ""))
    inst_is_str = _is_duckdb_varchar_type(col_types.get("msinstanceid", ""))
    met_is_str = _is_duckdb_varchar_type(col_types.get("metric", ""))
    ts_t = col_types.get("timestamp", "")
    val_t = col_types.get("value", "")

    ms_sel = "TRIM(msname)" if ms_is_str else "TRIM(CAST(msname AS VARCHAR))"
    ms_where = (
        f"msname IS NOT NULL AND msname NOT IN {_SENTINELS_SQL} AND TRIM(msname) NOT IN {_SENTINELS_SQL}"
        if ms_is_str
        else f"msname IS NOT NULL AND TRIM(CAST(msname AS VARCHAR)) NOT IN {_SENTINELS_SQL}"
    )

    inst_sel = "TRIM(msinstanceid)" if inst_is_str else "TRIM(CAST(msinstanceid AS VARCHAR))"
    inst_where = (
        f"msinstanceid IS NOT NULL AND msinstanceid NOT IN {_SENTINELS_SQL} AND TRIM(msinstanceid) NOT IN {_SENTINELS_SQL}"
        if inst_is_str
        else f"msinstanceid IS NOT NULL AND TRIM(CAST(msinstanceid AS VARCHAR)) NOT IN {_SENTINELS_SQL}"
    )

    if _is_duckdb_int_type(ts_t):
        ts_sel = "timestamp" if ts_t == "BIGINT" else "CAST(timestamp AS BIGINT)"
        ts_where = "timestamp IS NOT NULL AND timestamp >= 0 AND timestamp % 60000 = 0"
    else:
        ts_sel = "TRY_CAST(timestamp AS BIGINT)"
        ts_where = (
            "TRY_CAST(timestamp AS BIGINT) IS NOT NULL "
            "AND TRY_CAST(timestamp AS BIGINT) >= 0 "
            "AND TRY_CAST(timestamp AS BIGINT) % 60000 = 0"
        )

    if _is_duckdb_float_type(val_t):
        val_sel = "value" if val_t == "DOUBLE" else "CAST(value AS DOUBLE)"
        val_where = "value IS NOT NULL AND isfinite(value) AND value >= 0.0"
    elif _is_duckdb_int_type(val_t):
        val_sel = "CAST(value AS DOUBLE)"
        val_where = "value IS NOT NULL AND value >= 0"
    else:
        val_sel = "TRY_CAST(value AS DOUBLE)"
        val_where = (
            "TRY_CAST(value AS DOUBLE) IS NOT NULL "
            "AND isfinite(TRY_CAST(value AS DOUBLE)) "
            "AND TRY_CAST(value AS DOUBLE) >= 0.0"
        )

    if met_is_str:
        met_where = "metric IN ('providerRPC_RT', 'providerRPC_MCR')"
        rt_case = f"CASE WHEN metric = 'providerRPC_RT' THEN {val_sel} END"
        mcr_case = f"CASE WHEN metric = 'providerRPC_MCR' THEN {val_sel} END"
    else:
        met_where = "TRIM(CAST(metric AS VARCHAR)) IN ('providerRPC_RT', 'providerRPC_MCR')"
        rt_case = f"CASE WHEN TRIM(CAST(metric AS VARCHAR)) = 'providerRPC_RT' THEN {val_sel} END"
        mcr_case = f"CASE WHEN TRIM(CAST(metric AS VARCHAR)) = 'providerRPC_MCR' THEN {val_sel} END"

    if "http_metric_suspect" in col_types:
        susp_t = col_types["http_metric_suspect"]
        if _is_duckdb_bool_type(susp_t):
            susp = "AND (http_metric_suspect IS NULL OR NOT http_metric_suspect)"
        elif _is_duckdb_int_type(susp_t):
            susp = "AND (http_metric_suspect IS NULL OR http_metric_suspect = 0)"
        elif _is_duckdb_float_type(susp_t):
            susp = "AND (http_metric_suspect IS NULL OR isnan(http_metric_suspect) OR http_metric_suspect = 0.0)"
        else:
            susp = "AND NOT COALESCE(TRY_CAST(http_metric_suspect AS BOOLEAN), FALSE)"
    else:
        susp = ""

    return {
        "ms_sel": ms_sel,
        "ms_where": ms_where,
        "inst_sel": inst_sel,
        "inst_where": inst_where,
        "ts_sel": ts_sel,
        "ts_where": ts_where,
        "val_where": val_where,
        "met_where": met_where,
        "rt_case": rt_case,
        "mcr_case": mcr_case,
        "susp": susp,
    }


def _aggregate_metrics_duckdb(
    con: duckdb.DuckDBPyConnection, inputs: Mapping[str, Sequence[str]]
) -> tuple[int, float, float]:
    qps_files = list(inputs.get("ms_rt_qps", ()))
    if not qps_files:
        raise FileNotFoundError("Missing ms_rt_qps inputs for aggregate_metrics")
    col_types = _describe_parquet_types(con, qps_files)
    wanted = [
        c
        for c in ("msname", "msinstanceid", "timestamp", "metric", "value", "http_metric_suspect")
        if c in col_types
    ]
    proj = ", ".join(wanted) if wanted else "*"
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW v_bqps AS SELECT {proj} FROM read_parquet({_sql_list(qps_files)}, union_by_name=true)"
    )
    qp = _duckdb_qps_sql_parts(col_types)
    row = con.execute(
        f"""
        WITH containers AS (
            SELECT
                {qp['ms_sel']} AS msname,
                {qp['inst_sel']} AS msinstanceid,
                {qp['ts_sel']} AS minute_ts,
                MAX({qp['rt_case']}) AS rt,
                MAX({qp['mcr_case']}) AS mcr
            FROM v_bqps
            WHERE {qp['met_where']}
              AND {qp['ts_where']}
              AND {qp['val_where']}
              AND {qp['ms_where']}
              AND {qp['inst_where']}
              {qp['susp']}
            GROUP BY 1, 2, 3
        ),
        svc_min AS (
            SELECT
                msname,
                minute_ts,
                SUM(mcr * rt) / SUM(mcr) AS mean_rt_ms,
                SUM(mcr) AS total_mcr
            FROM containers
            WHERE rt IS NOT NULL AND mcr IS NOT NULL AND mcr > 0.0
            GROUP BY 1, 2
        )
        SELECT COUNT(*), COALESCE(SUM(mean_rt_ms), 0.0), COALESCE(SUM(total_mcr), 0.0) FROM svc_min
        """
    ).fetchone()
    return int(row[0] or 0), float(row[1] or 0.0), float(row[2] or 0.0)


def _filter_qps_pandas(qps_files: Sequence[str]) -> pd.DataFrame:
    df = _read_parquet_projected_pandas(
        qps_files,
        ("msname", "msinstanceid", "timestamp", "metric", "value", "http_metric_suspect"),
        metric_pushdown=("providerRPC_RT", "providerRPC_MCR"),
    )
    if len(df) == 0:
        return df

    if "http_metric_suspect" in df.columns:
        susp_col = df["http_metric_suspect"]
        if pd.api.types.is_bool_dtype(susp_col):
            df = df.loc[~susp_col.fillna(False).astype(bool)]
        elif pd.api.types.is_numeric_dtype(susp_col):
            df = df.loc[~(susp_col.fillna(0) != 0).astype(bool)]
        else:
            susp_true = (
                susp_col.where(susp_col.notna(), "")
                .astype(str)
                .str.strip()
                .str.lower()
                .isin({"true", "t", "1", "yes", "y"})
            )
            df = df.loc[~susp_true]
        if len(df) == 0:
            return df

    is_pure_str_metric = pd.api.types.is_string_dtype(df["metric"]) or (
        df["metric"].dtype == object and pd.api.types.infer_dtype(df["metric"], skipna=True) in ("string", "empty")
    )
    if is_pure_str_metric:
        df = df.loc[df["metric"].isin(["providerRPC_RT", "providerRPC_MCR"])]
        metric_needs_strip = False
    else:
        met_s = (
            df["metric"]
            .map(
                lambda v: v.decode("utf-8", errors="replace")
                if isinstance(v, (bytes, bytearray, memoryview))
                else ("" if pd.isna(v) else str(v))
            )
            .str.strip()
        )
        keep_met = met_s.isin(["providerRPC_RT", "providerRPC_MCR"])
        df = df.loc[keep_met].copy()
        df["metric"] = met_s.loc[df.index]
        metric_needs_strip = True
    if len(df) == 0:
        return df

    ts_s = (
        df["timestamp"]
        if (pd.api.types.is_integer_dtype(df["timestamp"]) or pd.api.types.is_float_dtype(df["timestamp"]))
        else pd.to_numeric(df["timestamp"], errors="coerce")
    )
    val_s = (
        df["value"]
        if (pd.api.types.is_float_dtype(df["value"]) or pd.api.types.is_integer_dtype(df["value"]))
        else pd.to_numeric(df["value"], errors="coerce")
    )
    val_arr = val_s.to_numpy(dtype=np.float64, na_value=np.nan)
    mask = (
        df["msname"].notna()
        & df["msinstanceid"].notna()
        & (~df["msname"].isin(_SENTINEL_SET))
        & (~df["msinstanceid"].isin(_SENTINEL_SET))
        & ts_s.notna()
        & (ts_s >= 0)
        & ((ts_s % 60000) == 0)
        & val_s.notna()
        & np.isfinite(val_arr)
        & (val_s >= 0.0)
    )
    df = df.loc[mask].copy()
    if len(df) == 0:
        return df

    df["minute_ts"] = ts_s.loc[df.index].astype(np.int64)
    df["value"] = val_s.loc[df.index].astype(np.float64)
    df["msname"] = df["msname"].astype(str).str.strip()
    df["msinstanceid"] = df["msinstanceid"].astype(str).str.strip()
    if not metric_needs_strip:
        df["metric"] = df["metric"].astype(str).str.strip()
    df = df.loc[(~df["msname"].isin(_SENTINEL_SET)) & (~df["msinstanceid"].isin(_SENTINEL_SET))]
    return df


def _aggregate_metrics_pandas(inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    qps_files = list(inputs.get("ms_rt_qps", ()))
    if not qps_files:
        raise FileNotFoundError("Missing ms_rt_qps inputs for aggregate_metrics")
    df = _filter_qps_pandas(qps_files)
    if len(df) == 0:
        return 0, 0.0, 0.0
    rt_df = (
        df.loc[df["metric"] == "providerRPC_RT"]
        .groupby(["msname", "msinstanceid", "minute_ts"], as_index=False)["value"]
        .max()
        .rename(columns={"value": "rt"})
    )
    mcr_df = (
        df.loc[df["metric"] == "providerRPC_MCR"]
        .groupby(["msname", "msinstanceid", "minute_ts"], as_index=False)["value"]
        .max()
        .rename(columns={"value": "mcr"})
    )
    del df
    merged = rt_df.merge(mcr_df, on=["msname", "msinstanceid", "minute_ts"], how="inner")
    del rt_df, mcr_df
    merged = merged.loc[merged["mcr"] > 0.0].copy()
    if len(merged) == 0:
        return 0, 0.0, 0.0
    merged["w_rt"] = merged["mcr"] * merged["rt"]
    agg = merged.groupby(["msname", "minute_ts"], as_index=False)[["w_rt", "mcr"]].sum()
    del merged
    gc.collect()
    agg["mean_rt_ms"] = agg["w_rt"] / agg["mcr"]
    return int(len(agg)), float(agg["mean_rt_ms"].sum()), float(agg["mcr"].sum())


def _filter_qps_spark(spark: Any, qps_files: Sequence[str]) -> Any:
    from pyspark.sql import functions as F

    df = spark.read.parquet(*qps_files)
    wanted = [
        c
        for c in ("msname", "msinstanceid", "timestamp", "metric", "value", "http_metric_suspect")
        if c in df.columns
    ]
    df = df.select(*wanted)
    dtypes = dict(df.dtypes)

    if "http_metric_suspect" in dtypes:
        susp_dt = dtypes["http_metric_suspect"]
        if susp_dt == "boolean":
            df = df.filter(F.col("http_metric_suspect").isNull() | (~F.col("http_metric_suspect")))
        elif susp_dt in _SPARK_INT_TYPES:
            df = df.filter(F.col("http_metric_suspect").isNull() | (F.col("http_metric_suspect") == 0))
        elif susp_dt in _SPARK_FLOAT_TYPES:
            df = df.filter(
                F.col("http_metric_suspect").isNull()
                | F.isnan(F.col("http_metric_suspect"))
                | (F.col("http_metric_suspect") == 0)
            )
        else:
            df = df.filter(~F.coalesce(F.expr("try_cast(http_metric_suspect AS BOOLEAN)"), F.lit(False)))

    df = df.filter(F.col("msname").isNotNull() & F.col("msinstanceid").isNotNull())
    if dtypes.get("msname") == "string":
        df = df.filter(~F.col("msname").isin(*_SENTINEL_SET))
    if dtypes.get("msinstanceid") == "string":
        df = df.filter(~F.col("msinstanceid").isin(*_SENTINEL_SET))

    if dtypes.get("metric") == "string":
        df = df.filter(F.col("metric").isin("providerRPC_RT", "providerRPC_MCR"))
        metric_col = F.col("metric")
    else:
        metric_col = F.trim(F.col("metric").cast("string"))
        df = df.filter(metric_col.isin("providerRPC_RT", "providerRPC_MCR"))

    if dtypes.get("timestamp") in _SPARK_INT_TYPES:
        df = df.filter(
            F.col("timestamp").isNotNull()
            & (F.col("timestamp") >= 0)
            & (F.col("timestamp") % 60000 == 0)
        )
        ts_col = F.col("timestamp").cast("bigint")
    else:
        ts_col = F.expr("try_cast(timestamp AS BIGINT)")
        df = df.filter(ts_col.isNotNull() & (ts_col >= 0) & (ts_col % 60000 == 0))

    if dtypes.get("value") in _SPARK_FLOAT_TYPES:
        df = df.filter(
            F.col("value").isNotNull()
            & (~F.isnan(F.col("value")))
            & (F.abs(F.col("value")) != float("inf"))
            & (F.col("value") >= 0.0)
        )
        val_col = F.col("value").cast("double")
    elif dtypes.get("value") in _SPARK_INT_TYPES:
        df = df.filter(F.col("value").isNotNull() & (F.col("value") >= 0))
        val_col = F.col("value").cast("double")
    else:
        val_col = F.expr("try_cast(value AS DOUBLE)")
        df = df.filter(
            val_col.isNotNull()
            & (~F.isnan(val_col))
            & (F.abs(val_col) != float("inf"))
            & (val_col >= 0.0)
        )

    return df.select(
        F.trim(F.col("msname").cast("string")).alias("msname"),
        F.trim(F.col("msinstanceid").cast("string")).alias("msinstanceid"),
        ts_col.alias("minute_ts"),
        metric_col.alias("metric"),
        val_col.alias("val"),
    ).filter(
        (~F.col("msname").isin(*_SENTINEL_SET)) & (~F.col("msinstanceid").isin(*_SENTINEL_SET))
    )


def _aggregate_metrics_spark(spark: Any, inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    from pyspark.sql import functions as F

    qps_files = list(inputs.get("ms_rt_qps", ()))
    if not qps_files:
        raise FileNotFoundError("Missing ms_rt_qps inputs for aggregate_metrics")
    df = _filter_qps_spark(spark, qps_files)
    containers = (
        df.groupBy("msname", "msinstanceid", "minute_ts")
        .agg(
            F.max(F.when(F.col("metric") == "providerRPC_RT", F.col("val"))).alias("rt"),
            F.max(F.when(F.col("metric") == "providerRPC_MCR", F.col("val"))).alias("mcr"),
        )
        .filter(F.col("rt").isNotNull() & F.col("mcr").isNotNull() & (F.col("mcr") > 0.0))
    )
    svc_min = containers.groupBy("msname", "minute_ts").agg(
        (F.sum(F.col("mcr") * F.col("rt")) / F.sum("mcr")).alias("mean_rt_ms"),
        F.sum("mcr").alias("total_mcr"),
    )
    res = svc_min.agg(
        F.count("*").alias("n"),
        F.coalesce(F.sum("mean_rt_ms"), F.lit(0.0)).alias("s1"),
        F.coalesce(F.sum("total_mcr"), F.lit(0.0)).alias("s2"),
    ).collect()[0]
    return int(res["n"] or 0), float(res["s1"] or 0.0), float(res["s2"] or 0.0)


def _aggregate_edges_duckdb(
    con: duckdb.DuckDBPyConnection, inputs: Mapping[str, Sequence[str]]
) -> tuple[int, float, float]:
    call_files = list(inputs.get("calls_canonical", ()))
    if not call_files:
        raise FileNotFoundError("Missing calls_canonical inputs for aggregate_edges")
    col_types = _describe_parquet_types(con, call_files)
    rt_src = "raw_rt_ms" if "raw_rt_ms" in col_types else ("rt" if "rt" in col_types else None)
    wanted = [c for c in ("um", "dm", "rpctype", rt_src) if c and c in col_types]
    proj = ", ".join(wanted) if wanted else "*"
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW v_bcalls AS SELECT {proj} FROM read_parquet({_sql_list(call_files)}, union_by_name=true)"
    )

    um_str = _is_duckdb_varchar_type(col_types.get("um", ""))
    dm_str = _is_duckdb_varchar_type(col_types.get("dm", ""))
    rpc_str = _is_duckdb_varchar_type(col_types.get("rpctype", ""))

    u_sel = "TRIM(um)" if um_str else "TRIM(CAST(um AS VARCHAR))"
    v_sel = "TRIM(dm)" if dm_str else "TRIM(CAST(dm AS VARCHAR))"
    rpc_sel = "TRIM(rpctype)" if rpc_str else "TRIM(CAST(rpctype AS VARCHAR))"

    u_where = (
        f"um IS NOT NULL AND um NOT IN {_SENTINELS_SQL} AND TRIM(um) NOT IN {_SENTINELS_SQL}"
        if um_str
        else f"um IS NOT NULL AND TRIM(CAST(um AS VARCHAR)) NOT IN {_SENTINELS_SQL}"
    )
    v_where = (
        f"dm IS NOT NULL AND dm NOT IN {_SENTINELS_SQL} AND TRIM(dm) NOT IN {_SENTINELS_SQL}"
        if dm_str
        else f"dm IS NOT NULL AND TRIM(CAST(dm AS VARCHAR)) NOT IN {_SENTINELS_SQL}"
    )
    rpc_where = (
        "rpctype IS NOT NULL AND rpctype <> '' AND TRIM(rpctype) <> ''"
        if rpc_str
        else "rpctype IS NOT NULL AND TRIM(CAST(rpctype AS VARCHAR)) <> ''"
    )

    if rt_src is None:
        rt_sum_sql = "0.0"
    elif _is_duckdb_float_type(col_types[rt_src]):
        rt_c = rt_src if col_types[rt_src] == "DOUBLE" else f"CAST({rt_src} AS DOUBLE)"
        rt_sum_sql = (
            f"SUM(CASE WHEN {rt_src} IS NOT NULL AND isfinite({rt_src}) AND {rt_src} >= 0.0 "
            f"THEN {rt_c} ELSE 0.0 END)"
        )
    elif _is_duckdb_int_type(col_types[rt_src]):
        rt_sum_sql = f"SUM(CASE WHEN {rt_src} IS NOT NULL AND {rt_src} >= 0 THEN CAST({rt_src} AS DOUBLE) ELSE 0.0 END)"
    else:
        rt_c = f"TRY_CAST({rt_src} AS DOUBLE)"
        rt_sum_sql = (
            f"SUM(CASE WHEN ({rt_c}) IS NOT NULL AND isfinite({rt_c}) AND ({rt_c}) >= 0.0 "
            f"THEN ({rt_c}) ELSE 0.0 END)"
        )

    row = con.execute(
        f"""
        WITH edges AS (
            SELECT
                {u_sel} AS u,
                {v_sel} AS v,
                {rpc_sel} AS rpctype,
                COUNT(*) AS cnt,
                {rt_sum_sql} AS rt_sum
            FROM v_bcalls
            WHERE {u_where}
              AND {v_where}
              AND {rpc_where}
            GROUP BY 1, 2, 3
        )
        SELECT COUNT(*), COALESCE(SUM(cnt), 0.0), COALESCE(SUM(rt_sum), 0.0) FROM edges
        """
    ).fetchone()
    return int(row[0] or 0), float(row[1] or 0.0), float(row[2] or 0.0)


def _aggregate_edges_pandas(inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    call_files = list(inputs.get("calls_canonical", ()))
    if not call_files:
        raise FileNotFoundError("Missing calls_canonical inputs for aggregate_edges")
    df = _read_parquet_projected_pandas(call_files, ("um", "dm", "rpctype", "raw_rt_ms", "rt"))
    if len(df) == 0:
        return 0, 0.0, 0.0

    pre_mask = (
        df["um"].notna()
        & df["dm"].notna()
        & df["rpctype"].notna()
        & (~df["um"].isin(_SENTINEL_SET))
        & (~df["dm"].isin(_SENTINEL_SET))
        & (df["rpctype"] != "")
    )
    df = df.loc[pre_mask].copy()
    del pre_mask
    if len(df) == 0:
        return 0, 0.0, 0.0

    df["u"] = df["um"].astype(str).str.strip()
    df["v"] = df["dm"].astype(str).str.strip()
    df = df.drop(columns=["um", "dm"])
    df["rpctype"] = df["rpctype"].astype(str).str.strip()
    df = df.loc[
        (~df["u"].isin(_SENTINEL_SET))
        & (~df["v"].isin(_SENTINEL_SET))
        & (df["rpctype"] != "")
    ].copy()
    if len(df) == 0:
        return 0, 0.0, 0.0

    rt_src = "raw_rt_ms" if "raw_rt_ms" in df.columns else ("rt" if "rt" in df.columns else None)
    if rt_src is not None:
        rt_s = (
            df[rt_src]
            if (pd.api.types.is_float_dtype(df[rt_src]) or pd.api.types.is_integer_dtype(df[rt_src]))
            else pd.to_numeric(df[rt_src], errors="coerce")
        )
        rt_arr = rt_s.to_numpy(dtype=np.float64, na_value=-1.0)
        df["rt_pos"] = np.where(np.isfinite(rt_arr) & (rt_arr >= 0.0), rt_arr, 0.0)
        del rt_s, rt_arr
    else:
        df["rt_pos"] = 0.0
    agg = df.groupby(["u", "v", "rpctype"], as_index=False).agg(cnt=("u", "count"), rt_sum=("rt_pos", "sum"))
    del df
    gc.collect()
    return int(len(agg)), float(agg["cnt"].sum()), float(agg["rt_sum"].sum())


def _aggregate_edges_spark(spark: Any, inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    from pyspark.sql import functions as F

    call_files = list(inputs.get("calls_canonical", ()))
    if not call_files:
        raise FileNotFoundError("Missing calls_canonical inputs for aggregate_edges")
    df = spark.read.parquet(*call_files)
    rt_src = "raw_rt_ms" if "raw_rt_ms" in df.columns else ("rt" if "rt" in df.columns else None)
    wanted = [c for c in ("um", "dm", "rpctype", rt_src) if c and c in df.columns]
    df = df.select(*wanted)
    dtypes = dict(df.dtypes)

    df = df.filter(F.col("um").isNotNull() & F.col("dm").isNotNull() & F.col("rpctype").isNotNull())
    if dtypes.get("um") == "string":
        df = df.filter(~F.col("um").isin(*_SENTINEL_SET))
    if dtypes.get("dm") == "string":
        df = df.filter(~F.col("dm").isin(*_SENTINEL_SET))
    if dtypes.get("rpctype") == "string":
        df = df.filter(F.col("rpctype") != "")

    if rt_src is None:
        rt_pos_col = F.lit(0.0)
    elif dtypes.get(rt_src) in _SPARK_FLOAT_TYPES:
        rc = F.col(rt_src).cast("double")
        rt_pos_col = F.when(
            F.col(rt_src).isNotNull() & (~F.isnan(F.col(rt_src))) & (F.abs(rc) != float("inf")) & (rc >= 0.0),
            rc,
        ).otherwise(F.lit(0.0))
    elif dtypes.get(rt_src) in _SPARK_INT_TYPES:
        rc = F.col(rt_src).cast("double")
        rt_pos_col = F.when(F.col(rt_src).isNotNull() & (F.col(rt_src) >= 0), rc).otherwise(F.lit(0.0))
    else:
        rc = F.expr(f"try_cast({rt_src} AS DOUBLE)")
        rt_pos_col = F.when(
            rc.isNotNull() & (~F.isnan(rc)) & (F.abs(rc) != float("inf")) & (rc >= 0.0),
            rc,
        ).otherwise(F.lit(0.0))

    df = df.select(
        F.trim(F.col("um").cast("string")).alias("u"),
        F.trim(F.col("dm").cast("string")).alias("v"),
        F.trim(F.col("rpctype").cast("string")).alias("rpctype"),
        rt_pos_col.alias("rt_pos"),
    ).filter(
        (~F.col("u").isin(*_SENTINEL_SET))
        & (~F.col("v").isin(*_SENTINEL_SET))
        & (F.col("rpctype") != "")
    )
    edges = df.groupBy("u", "v", "rpctype").agg(F.count("*").alias("cnt"), F.sum("rt_pos").alias("rt_sum"))
    res = edges.agg(
        F.count("*").alias("n"),
        F.coalesce(F.sum("cnt"), F.lit(0.0)).alias("s1"),
        F.coalesce(F.sum("rt_sum"), F.lit(0.0)).alias("s2"),
    ).collect()[0]
    return int(res["n"] or 0), float(res["s1"] or 0.0), float(res["s2"] or 0.0)


def _join_metrics_res_host_duckdb(
    con: duckdb.DuckDBPyConnection, inputs: Mapping[str, Sequence[str]]
) -> tuple[int, float, float]:
    qps_files = list(inputs.get("ms_rt_qps", ()))
    res_files = list(inputs.get("ms_resource", ()))
    node_files = list(inputs.get("node", ()))
    if not (qps_files and res_files and node_files):
        raise FileNotFoundError("Missing qps/res/node inputs for join_metrics_resources_host")

    qtypes = _describe_parquet_types(con, qps_files)
    rtypes = _describe_parquet_types(con, res_files)
    ntypes = _describe_parquet_types(con, node_files)

    q_wanted = [
        c
        for c in ("msname", "msinstanceid", "timestamp", "metric", "value", "http_metric_suspect")
        if c in qtypes
    ]
    r_wanted = [
        c
        for c in ("msname", "nodeid", "minute_ts", "timestamp", "instance_cpu_usage")
        if c in rtypes
    ]
    n_wanted = [
        c
        for c in ("nodeid", "minute_ts", "timestamp", "node_cpu_usage")
        if c in ntypes
    ]

    con.execute(
        f"CREATE OR REPLACE TEMP VIEW v_jq AS SELECT {', '.join(q_wanted) if q_wanted else '*'} "
        f"FROM read_parquet({_sql_list(qps_files)}, union_by_name=true)"
    )
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW v_jr AS SELECT {', '.join(r_wanted) if r_wanted else '*'} "
        f"FROM read_parquet({_sql_list(res_files)}, union_by_name=true)"
    )
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW v_jn AS SELECT {', '.join(n_wanted) if n_wanted else '*'} "
        f"FROM read_parquet({_sql_list(node_files)}, union_by_name=true)"
    )

    qp = _duckdb_qps_sql_parts(qtypes)

    # Node expressions & sargable predicates
    n_id_str = _is_duckdb_varchar_type(ntypes.get("nodeid", ""))
    n_id_sel = "TRIM(nodeid)" if n_id_str else "TRIM(CAST(nodeid AS VARCHAR))"
    n_id_where = (
        f"nodeid IS NOT NULL AND nodeid NOT IN {_SENTINELS_SQL} AND TRIM(nodeid) NOT IN {_SENTINELS_SQL}"
        if n_id_str
        else f"nodeid IS NOT NULL AND TRIM(CAST(nodeid AS VARCHAR)) NOT IN {_SENTINELS_SQL}"
    )
    if "minute_ts" in ntypes:
        if _is_duckdb_int_type(ntypes["minute_ts"]):
            n_mcol = "minute_ts" if ntypes["minute_ts"] == "BIGINT" else "CAST(minute_ts AS BIGINT)"
            n_mwhere = "minute_ts IS NOT NULL AND minute_ts >= 0"
        else:
            n_mcol = "TRY_CAST(minute_ts AS BIGINT)"
            n_mwhere = "TRY_CAST(minute_ts AS BIGINT) IS NOT NULL AND TRY_CAST(minute_ts AS BIGINT) >= 0"
    else:
        if _is_duckdb_int_type(ntypes.get("timestamp", "")):
            n_ts = "timestamp" if ntypes["timestamp"] == "BIGINT" else "CAST(timestamp AS BIGINT)"
            n_mcol = f"({n_ts} // 60000) * 60000"
            n_mwhere = "timestamp IS NOT NULL AND timestamp >= 0"
        else:
            n_mcol = "(TRY_CAST(timestamp AS BIGINT) // 60000) * 60000"
            n_mwhere = "TRY_CAST(timestamp AS BIGINT) IS NOT NULL AND TRY_CAST(timestamp AS BIGINT) >= 0"

    n_cpu_t = ntypes.get("node_cpu_usage", "")
    if _is_duckdb_float_type(n_cpu_t):
        n_cpu_sel = "node_cpu_usage" if n_cpu_t == "DOUBLE" else "CAST(node_cpu_usage AS DOUBLE)"
        n_cpu_where = "node_cpu_usage IS NOT NULL AND isfinite(node_cpu_usage) AND node_cpu_usage >= 0.0"
    elif _is_duckdb_int_type(n_cpu_t):
        n_cpu_sel = "CAST(node_cpu_usage AS DOUBLE)"
        n_cpu_where = "node_cpu_usage IS NOT NULL AND node_cpu_usage >= 0"
    else:
        n_cpu_sel = "TRY_CAST(node_cpu_usage AS DOUBLE)"
        n_cpu_where = (
            "TRY_CAST(node_cpu_usage AS DOUBLE) IS NOT NULL "
            "AND isfinite(TRY_CAST(node_cpu_usage AS DOUBLE)) "
            "AND TRY_CAST(node_cpu_usage AS DOUBLE) >= 0.0"
        )

    # MSResource expressions & sargable predicates (qualified with `r.`)
    r_ms_str = _is_duckdb_varchar_type(rtypes.get("msname", ""))
    r_ms_sel = "TRIM(r.msname)" if r_ms_str else "TRIM(CAST(r.msname AS VARCHAR))"
    r_ms_where = (
        f"r.msname IS NOT NULL AND r.msname NOT IN {_SENTINELS_SQL} AND TRIM(r.msname) NOT IN {_SENTINELS_SQL}"
        if r_ms_str
        else f"r.msname IS NOT NULL AND TRIM(CAST(r.msname AS VARCHAR)) NOT IN {_SENTINELS_SQL}"
    )
    if "minute_ts" in rtypes:
        if _is_duckdb_int_type(rtypes["minute_ts"]):
            r_mcol = "r.minute_ts" if rtypes["minute_ts"] == "BIGINT" else "CAST(r.minute_ts AS BIGINT)"
            r_mwhere = "r.minute_ts IS NOT NULL AND r.minute_ts >= 0"
        else:
            r_mcol = "TRY_CAST(r.minute_ts AS BIGINT)"
            r_mwhere = "TRY_CAST(r.minute_ts AS BIGINT) IS NOT NULL AND TRY_CAST(r.minute_ts AS BIGINT) >= 0"
    else:
        if _is_duckdb_int_type(rtypes.get("timestamp", "")):
            r_ts = "r.timestamp" if rtypes["timestamp"] == "BIGINT" else "CAST(r.timestamp AS BIGINT)"
            r_mcol = f"({r_ts} // 60000) * 60000"
            r_mwhere = "r.timestamp IS NOT NULL AND r.timestamp >= 0"
        else:
            r_mcol = "(TRY_CAST(r.timestamp AS BIGINT) // 60000) * 60000"
            r_mwhere = "TRY_CAST(r.timestamp AS BIGINT) IS NOT NULL AND TRY_CAST(r.timestamp AS BIGINT) >= 0"

    r_cpu_t = rtypes.get("instance_cpu_usage", "")
    if _is_duckdb_float_type(r_cpu_t):
        raw_rcpu = "r.instance_cpu_usage" if r_cpu_t == "DOUBLE" else "CAST(r.instance_cpu_usage AS DOUBLE)"
        r_cpu_sel = (
            "CASE WHEN r.instance_cpu_usage IS NOT NULL "
            "AND isfinite(r.instance_cpu_usage) AND r.instance_cpu_usage >= 0.0 "
            f"THEN {raw_rcpu} END"
        )
    elif _is_duckdb_int_type(r_cpu_t):
        r_cpu_sel = (
            "CASE WHEN r.instance_cpu_usage IS NOT NULL AND r.instance_cpu_usage >= 0 "
            "THEN CAST(r.instance_cpu_usage AS DOUBLE) END"
        )
    else:
        raw_rcpu = "TRY_CAST(r.instance_cpu_usage AS DOUBLE)"
        r_cpu_sel = (
            f"CASE WHEN ({raw_rcpu}) IS NOT NULL AND isfinite({raw_rcpu}) AND ({raw_rcpu}) >= 0.0 "
            f"THEN ({raw_rcpu}) END"
        )

    if "nodeid" in rtypes:
        r_nid = "TRIM(r.nodeid)" if _is_duckdb_varchar_type(rtypes["nodeid"]) else "TRIM(CAST(r.nodeid AS VARCHAR))"
    else:
        r_nid = "CAST(NULL AS VARCHAR)"

    row = con.execute(
        f"""
        WITH qps_c AS (
            SELECT
                {qp['ms_sel']} AS msname,
                {qp['inst_sel']} AS msinstanceid,
                {qp['ts_sel']} AS minute_ts,
                MAX({qp['rt_case']}) AS rt,
                MAX({qp['mcr_case']}) AS mcr
            FROM v_jq
            WHERE {qp['met_where']}
              AND {qp['ts_where']}
              AND {qp['val_where']}
              AND {qp['ms_where']}
              AND {qp['inst_where']}
              {qp['susp']}
            GROUP BY 1, 2, 3
        ),
        qps_min AS (
            SELECT msname, minute_ts, SUM(mcr * rt) / SUM(mcr) AS mean_rt_ms
            FROM qps_c WHERE rt IS NOT NULL AND mcr IS NOT NULL AND mcr > 0.0
            GROUP BY 1, 2
        ),
        node_min AS (
            SELECT {n_id_sel} AS nodeid, {n_mcol} AS minute_ts, AVG({n_cpu_sel}) AS node_cpu
            FROM v_jn
            WHERE {n_id_where}
              AND {n_mwhere}
              AND {n_cpu_where}
            GROUP BY 1, 2
        ),
        res_min AS (
            SELECT
                {r_ms_sel} AS msname,
                {r_mcol} AS minute_ts,
                AVG({r_cpu_sel}) AS inst_cpu,
                AVG(n.node_cpu) AS host_cpu
            FROM v_jr r
            LEFT JOIN node_min n
              ON {r_nid} = n.nodeid AND ({r_mcol}) = n.minute_ts
            WHERE {r_ms_where}
              AND {r_mwhere}
            GROUP BY 1, 2
        ),
        joined AS (
            SELECT q.msname, q.minute_ts, q.mean_rt_ms, r.inst_cpu, r.host_cpu
            FROM qps_min q
            JOIN res_min r ON q.msname = r.msname AND q.minute_ts = r.minute_ts
        )
        SELECT
            COUNT(*),
            COALESCE(SUM(mean_rt_ms + COALESCE(inst_cpu, 0.0)), 0.0),
            COALESCE(SUM(COALESCE(host_cpu, 0.0)), 0.0)
        FROM joined
        """
    ).fetchone()
    return int(row[0] or 0), float(row[1] or 0.0), float(row[2] or 0.0)


def _join_metrics_res_host_pandas(inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    qps_files = list(inputs.get("ms_rt_qps", ()))
    res_files = list(inputs.get("ms_resource", ()))
    node_files = list(inputs.get("node", ()))
    if not (qps_files and res_files and node_files):
        raise FileNotFoundError("Missing qps/res/node inputs for join_metrics_resources_host")

    qdf = _filter_qps_pandas(qps_files)
    if len(qdf) == 0:
        return 0, 0.0, 0.0
    rt_df = (
        qdf.loc[qdf["metric"] == "providerRPC_RT"]
        .groupby(["msname", "msinstanceid", "minute_ts"], as_index=False)["value"]
        .max()
        .rename(columns={"value": "rt"})
    )
    mcr_df = (
        qdf.loc[qdf["metric"] == "providerRPC_MCR"]
        .groupby(["msname", "msinstanceid", "minute_ts"], as_index=False)["value"]
        .max()
        .rename(columns={"value": "mcr"})
    )
    del qdf
    qm = rt_df.merge(mcr_df, on=["msname", "msinstanceid", "minute_ts"], how="inner")
    del rt_df, mcr_df
    qm = qm.loc[qm["mcr"] > 0.0].copy()
    if len(qm) == 0:
        return 0, 0.0, 0.0
    qm["w_rt"] = qm["mcr"] * qm["rt"]
    qps_min = qm.groupby(["msname", "minute_ts"], as_index=False)[["w_rt", "mcr"]].sum()
    qps_min["mean_rt_ms"] = qps_min["w_rt"] / qps_min["mcr"]
    qps_min = qps_min[["msname", "minute_ts", "mean_rt_ms"]]
    del qm
    gc.collect()

    def _empty_node_min() -> pd.DataFrame:
        return pd.DataFrame(
            {
                "nodeid": pd.Series(dtype=object),
                "minute_ts": pd.Series(dtype=np.int64),
                "node_cpu": pd.Series(dtype=np.float64),
            }
        )

    ndf = _read_parquet_projected_pandas(node_files, ("nodeid", "minute_ts", "timestamp", "node_cpu_usage"))
    if len(ndf) > 0:
        if "minute_ts" in ndf.columns:
            n_ts = (
                ndf["minute_ts"]
                if (pd.api.types.is_integer_dtype(ndf["minute_ts"]) or pd.api.types.is_float_dtype(ndf["minute_ts"]))
                else pd.to_numeric(ndf["minute_ts"], errors="coerce")
            )
            n_min_s = n_ts
        else:
            n_ts = (
                ndf["timestamp"]
                if (pd.api.types.is_integer_dtype(ndf["timestamp"]) or pd.api.types.is_float_dtype(ndf["timestamp"]))
                else pd.to_numeric(ndf["timestamp"], errors="coerce")
            )
            n_min_s = (n_ts // 60000) * 60000
        n_cpu_s = (
            ndf["node_cpu_usage"]
            if (pd.api.types.is_float_dtype(ndf["node_cpu_usage"]) or pd.api.types.is_integer_dtype(ndf["node_cpu_usage"]))
            else pd.to_numeric(ndf["node_cpu_usage"], errors="coerce")
        )
        n_cpu_arr = n_cpu_s.to_numpy(dtype=np.float64, na_value=np.nan)
        n_mask = (
            ndf["nodeid"].notna()
            & (~ndf["nodeid"].isin(_SENTINEL_SET))
            & n_ts.notna()
            & (n_ts >= 0)
            & n_min_s.notna()
            & n_cpu_s.notna()
            & np.isfinite(n_cpu_arr)
            & (n_cpu_s >= 0.0)
        )
        ndf = ndf.loc[n_mask].copy()
        del n_ts, n_cpu_arr, n_mask
        if len(ndf) > 0:
            ndf["minute_ts"] = n_min_s.loc[ndf.index].astype(np.int64)
            ndf["node_cpu"] = n_cpu_s.loc[ndf.index].astype(np.float64)
            del n_min_s, n_cpu_s
            ndf["nodeid"] = ndf["nodeid"].astype(str).str.strip()
            ndf = ndf.loc[~ndf["nodeid"].isin(_SENTINEL_SET)]
            node_min = (
                ndf.groupby(["nodeid", "minute_ts"], as_index=False)["node_cpu"].mean()
                if len(ndf) > 0
                else _empty_node_min()
            )
        else:
            del n_min_s, n_cpu_s
            node_min = _empty_node_min()
    else:
        node_min = _empty_node_min()
    del ndf

    rdf = _read_parquet_projected_pandas(
        res_files, ("msname", "nodeid", "minute_ts", "timestamp", "instance_cpu_usage")
    )
    if len(rdf) == 0:
        return 0, 0.0, 0.0
    if "minute_ts" in rdf.columns:
        r_ts = (
            rdf["minute_ts"]
            if (pd.api.types.is_integer_dtype(rdf["minute_ts"]) or pd.api.types.is_float_dtype(rdf["minute_ts"]))
            else pd.to_numeric(rdf["minute_ts"], errors="coerce")
        )
        r_min_s = r_ts
    else:
        r_ts = (
            rdf["timestamp"]
            if (pd.api.types.is_integer_dtype(rdf["timestamp"]) or pd.api.types.is_float_dtype(rdf["timestamp"]))
            else pd.to_numeric(rdf["timestamp"], errors="coerce")
        )
        r_min_s = (r_ts // 60000) * 60000
    r_mask = rdf["msname"].notna() & (~rdf["msname"].isin(_SENTINEL_SET)) & r_ts.notna() & (r_ts >= 0) & r_min_s.notna()
    rdf = rdf.loc[r_mask].copy()
    del r_ts, r_mask
    if len(rdf) == 0:
        return 0, 0.0, 0.0
    rdf["minute_ts"] = r_min_s.loc[rdf.index].astype(np.int64)
    del r_min_s
    rdf["msname"] = rdf["msname"].astype(str).str.strip()
    rdf = rdf.loc[~rdf["msname"].isin(_SENTINEL_SET)].copy()
    if len(rdf) == 0:
        return 0, 0.0, 0.0
    icpu_s = (
        rdf["instance_cpu_usage"]
        if (pd.api.types.is_float_dtype(rdf["instance_cpu_usage"]) or pd.api.types.is_integer_dtype(rdf["instance_cpu_usage"]))
        else pd.to_numeric(rdf["instance_cpu_usage"], errors="coerce")
    )
    icpu_arr = icpu_s.to_numpy(dtype=np.float64, na_value=np.nan)
    rdf["inst_cpu"] = np.where(np.isfinite(icpu_arr) & (icpu_arr >= 0.0), icpu_arr, np.nan)
    del icpu_s, icpu_arr
    rdf["nodeid_clean"] = (
        rdf["nodeid"].where(rdf["nodeid"].notna(), "").astype(str).str.strip()
        if "nodeid" in rdf.columns
        else ""
    )
    rdf = rdf[["msname", "minute_ts", "inst_cpu", "nodeid_clean"]]
    rdf = rdf.merge(node_min, left_on=["nodeid_clean", "minute_ts"], right_on=["nodeid", "minute_ts"], how="left")
    res_min = rdf.groupby(["msname", "minute_ts"], as_index=False).agg(
        inst_cpu=("inst_cpu", "mean"), host_cpu=("node_cpu", "mean")
    )
    del rdf, node_min
    gc.collect()

    joined = qps_min.merge(res_min, on=["msname", "minute_ts"], how="inner")
    del qps_min, res_min
    if len(joined) == 0:
        return 0, 0.0, 0.0
    s1 = float((joined["mean_rt_ms"] + joined["inst_cpu"].astype(np.float64).fillna(0.0)).sum())
    s2 = float(joined["host_cpu"].astype(np.float64).fillna(0.0).sum())
    return int(len(joined)), s1, s2


def _join_metrics_res_host_spark(spark: Any, inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    from pyspark.sql import functions as F

    qps_files = list(inputs.get("ms_rt_qps", ()))
    res_files = list(inputs.get("ms_resource", ()))
    node_files = list(inputs.get("node", ()))
    if not (qps_files and res_files and node_files):
        raise FileNotFoundError("Missing qps/res/node inputs for join_metrics_resources_host")

    qdf = _filter_qps_spark(spark, qps_files)
    qc = (
        qdf.groupBy("msname", "msinstanceid", "minute_ts")
        .agg(
            F.max(F.when(F.col("metric") == "providerRPC_RT", F.col("val"))).alias("rt"),
            F.max(F.when(F.col("metric") == "providerRPC_MCR", F.col("val"))).alias("mcr"),
        )
        .filter(F.col("rt").isNotNull() & F.col("mcr").isNotNull() & (F.col("mcr") > 0.0))
    )
    qps_min = qc.groupBy("msname", "minute_ts").agg(
        (F.sum(F.col("mcr") * F.col("rt")) / F.sum("mcr")).alias("mean_rt_ms")
    )

    ndf = spark.read.parquet(*node_files)
    n_wanted = [c for c in ("nodeid", "minute_ts", "timestamp", "node_cpu_usage") if c in ndf.columns]
    ndf = ndf.select(*n_wanted)
    ndtypes = dict(ndf.dtypes)
    ndf = ndf.filter(F.col("nodeid").isNotNull())
    if ndtypes.get("nodeid") == "string":
        ndf = ndf.filter(~F.col("nodeid").isin(*_SENTINEL_SET))
    if "minute_ts" in ndtypes:
        if ndtypes["minute_ts"] in _SPARK_INT_TYPES:
            ndf = ndf.filter(F.col("minute_ts").isNotNull() & (F.col("minute_ts") >= 0))
            n_mexpr = F.col("minute_ts").cast("bigint")
        else:
            n_mexpr = F.expr("try_cast(minute_ts AS BIGINT)")
            ndf = ndf.filter(n_mexpr.isNotNull() & (n_mexpr >= 0))
    else:
        if ndtypes.get("timestamp") in _SPARK_INT_TYPES:
            ndf = ndf.filter(F.col("timestamp").isNotNull() & (F.col("timestamp") >= 0))
            n_mexpr = (F.col("timestamp").cast("bigint") / F.lit(60000)).cast("bigint") * F.lit(60000)
        else:
            n_ts = F.expr("try_cast(timestamp AS BIGINT)")
            ndf = ndf.filter(n_ts.isNotNull() & (n_ts >= 0))
            n_mexpr = (n_ts / F.lit(60000)).cast("bigint") * F.lit(60000)

    if ndtypes.get("node_cpu_usage") in _SPARK_FLOAT_TYPES:
        ndf = ndf.filter(
            F.col("node_cpu_usage").isNotNull()
            & (~F.isnan(F.col("node_cpu_usage")))
            & (F.abs(F.col("node_cpu_usage")) != float("inf"))
            & (F.col("node_cpu_usage") >= 0.0)
        )
        ncpu_col = F.col("node_cpu_usage").cast("double")
    elif ndtypes.get("node_cpu_usage") in _SPARK_INT_TYPES:
        ndf = ndf.filter(F.col("node_cpu_usage").isNotNull() & (F.col("node_cpu_usage") >= 0))
        ncpu_col = F.col("node_cpu_usage").cast("double")
    else:
        ncpu_col = F.expr("try_cast(node_cpu_usage AS DOUBLE)")
        ndf = ndf.filter(
            ncpu_col.isNotNull()
            & (~F.isnan(ncpu_col))
            & (F.abs(ncpu_col) != float("inf"))
            & (ncpu_col >= 0.0)
        )

    node_min = (
        ndf.select(
            F.trim(F.col("nodeid").cast("string")).alias("n_nodeid"),
            n_mexpr.alias("n_minute_ts"),
            ncpu_col.alias("ncpu"),
        )
        .filter(~F.col("n_nodeid").isin(*_SENTINEL_SET))
        .groupBy("n_nodeid", "n_minute_ts")
        .agg(F.avg("ncpu").alias("node_cpu"))
    )

    rdf = spark.read.parquet(*res_files)
    r_wanted = [
        c
        for c in ("msname", "nodeid", "minute_ts", "timestamp", "instance_cpu_usage")
        if c in rdf.columns
    ]
    rdf = rdf.select(*r_wanted)
    rdtypes = dict(rdf.dtypes)
    rdf = rdf.filter(F.col("msname").isNotNull())
    if rdtypes.get("msname") == "string":
        rdf = rdf.filter(~F.col("msname").isin(*_SENTINEL_SET))
    if "minute_ts" in rdtypes:
        if rdtypes["minute_ts"] in _SPARK_INT_TYPES:
            rdf = rdf.filter(F.col("minute_ts").isNotNull() & (F.col("minute_ts") >= 0))
            r_mexpr = F.col("minute_ts").cast("bigint")
        else:
            r_mexpr = F.expr("try_cast(minute_ts AS BIGINT)")
            rdf = rdf.filter(r_mexpr.isNotNull() & (r_mexpr >= 0))
    else:
        if rdtypes.get("timestamp") in _SPARK_INT_TYPES:
            rdf = rdf.filter(F.col("timestamp").isNotNull() & (F.col("timestamp") >= 0))
            r_mexpr = (F.col("timestamp").cast("bigint") / F.lit(60000)).cast("bigint") * F.lit(60000)
        else:
            r_ts = F.expr("try_cast(timestamp AS BIGINT)")
            rdf = rdf.filter(r_ts.isNotNull() & (r_ts >= 0))
            r_mexpr = (r_ts / F.lit(60000)).cast("bigint") * F.lit(60000)

    if rdtypes.get("instance_cpu_usage") in _SPARK_FLOAT_TYPES:
        rc = F.col("instance_cpu_usage").cast("double")
        icpu_col = F.when(
            F.col("instance_cpu_usage").isNotNull()
            & (~F.isnan(F.col("instance_cpu_usage")))
            & (F.abs(rc) != float("inf"))
            & (rc >= 0.0),
            rc,
        )
    elif rdtypes.get("instance_cpu_usage") in _SPARK_INT_TYPES:
        rc = F.col("instance_cpu_usage").cast("double")
        icpu_col = F.when(
            F.col("instance_cpu_usage").isNotNull() & (F.col("instance_cpu_usage") >= 0),
            rc,
        )
    else:
        rc = F.expr("try_cast(instance_cpu_usage AS DOUBLE)")
        icpu_col = F.when(
            rc.isNotNull()
            & (~F.isnan(rc))
            & (F.abs(rc) != float("inf"))
            & (rc >= 0.0),
            rc,
        )

    r_nid = F.trim(F.col("nodeid").cast("string")) if "nodeid" in rdtypes else F.lit(None).cast("string")
    res_pre = rdf.select(
        F.trim(F.col("msname").cast("string")).alias("msname"),
        r_mexpr.alias("minute_ts"),
        r_nid.alias("r_nodeid"),
        icpu_col.alias("icpu"),
    ).filter(~F.col("msname").isin(*_SENTINEL_SET))

    res_min = (
        res_pre.join(
            node_min,
            (res_pre["r_nodeid"] == node_min["n_nodeid"]) & (res_pre["minute_ts"] == node_min["n_minute_ts"]),
            "left",
        )
        .groupBy(res_pre["msname"], res_pre["minute_ts"])
        .agg(F.avg("icpu").alias("inst_cpu"), F.avg("node_cpu").alias("host_cpu"))
    )

    joined = qps_min.join(res_min, ["msname", "minute_ts"], "inner")
    res = joined.agg(
        F.count("*").alias("n"),
        F.coalesce(F.sum(F.col("mean_rt_ms") + F.coalesce(F.col("inst_cpu"), F.lit(0.0))), F.lit(0.0)).alias("s1"),
        F.coalesce(F.sum(F.coalesce(F.col("host_cpu"), F.lit(0.0))), F.lit(0.0)).alias("s2"),
    ).collect()[0]
    return int(res["n"] or 0), float(res["s1"] or 0.0), float(res["s2"] or 0.0)


def execute_workload(
    *,
    engine: str,
    workload: str,
    handle: Any,
    inputs: Mapping[str, Sequence[str]],
) -> dict[str, Any]:
    """Run one materialized pass of a canonical workload on an initialized engine handle."""
    w = canonical_workload_name(workload)
    if engine == "duckdb":
        if w == "aggregate_metrics":
            n, s1, s2 = _aggregate_metrics_duckdb(handle, inputs)
        elif w == "aggregate_edges":
            n, s1, s2 = _aggregate_edges_duckdb(handle, inputs)
        elif w == "join_metrics_resources_host":
            n, s1, s2 = _join_metrics_res_host_duckdb(handle, inputs)
        else:
            raise ValueError(f"Unsupported workload: {workload!r}")
    elif engine == "pandas":
        if w == "aggregate_metrics":
            n, s1, s2 = _aggregate_metrics_pandas(inputs)
        elif w == "aggregate_edges":
            n, s1, s2 = _aggregate_edges_pandas(inputs)
        elif w == "join_metrics_resources_host":
            n, s1, s2 = _join_metrics_res_host_pandas(inputs)
        else:
            raise ValueError(f"Unsupported workload: {workload!r}")
    elif engine == "spark":
        if w == "aggregate_metrics":
            n, s1, s2 = _aggregate_metrics_spark(handle, inputs)
        elif w == "aggregate_edges":
            n, s1, s2 = _aggregate_edges_spark(handle, inputs)
        elif w == "join_metrics_resources_host":
            n, s1, s2 = _join_metrics_res_host_spark(handle, inputs)
        else:
            raise ValueError(f"Unsupported workload: {workload!r}")
    else:
        raise ValueError(f"Unsupported engine: {engine!r}")

    return {
        "engine": engine,
        "workload": w,
        "row_count": int(n),
        "checksum": float(s1),
        "secondary_checksum": float(s2),
    }
