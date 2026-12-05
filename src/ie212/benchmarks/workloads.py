"""Equivalent RQ3 benchmark workloads across DuckDB, Pandas, and PySpark."""

from __future__ import annotations

import hashlib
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


def _minute_expr(cols: set[str]) -> str:
    if "minute_ts" in cols:
        return "TRY_CAST(minute_ts AS BIGINT)"
    if "timestamp" in cols:
        return "(TRY_CAST(timestamp AS BIGINT) // 60000) * 60000"
    return ""


def _copy_sql(con: duckdb.DuckDBPyConnection, select_sql: str, dst: Path) -> None:
    target = dst.as_posix().replace("'", "''")
    con.execute(f"COPY ({select_sql}) TO '{target}' (FORMAT PARQUET, COMPRESSION 'ZSTD')")


def _resolve_duckdb_temp_dir(fallback_parent: Path | None = None) -> Path:
    for env_key in ("IE212_BENCH_WORKER_TMP", "TMPDIR", "SPARK_LOCAL_DIRS"):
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
        con.execute(f"SET memory_limit = '{max(1, int(memory_limit_gb))}GB'")
        con.execute("SET threads = 2")
        con.execute(f"SET temp_directory = '{tmp_dir.as_posix().replace(chr(39), chr(39)*2)}'")

        table_cols: dict[str, set[str]] = {}
        table_counts: dict[str, int] = {}
        for tbl_name, files in inputs.items():
            if not files:
                table_cols[tbl_name] = set()
                table_counts[tbl_name] = 0
                continue
            view_name = f"v_sub_{tbl_name}"
            con.execute(
                f"CREATE OR REPLACE TEMP VIEW {view_name} AS SELECT * FROM read_parquet({_sql_list(files)}, union_by_name=true)"
            )
            table_cols[tbl_name] = {r[0] for r in con.execute(f"DESCRIBE {view_name}").fetchall()}
            table_counts[tbl_name] = int(con.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()[0])

        # Synchronized chronological minute support across telemetry tables
        unique_minutes: list[int] = []
        if inputs.get("ms_rt_qps") and _minute_expr(table_cols.get("ms_rt_qps", set())):
            q_expr = _minute_expr(table_cols["ms_rt_qps"])
            unique_minutes = [
                int(r[0])
                for r in con.execute(
                    f"SELECT DISTINCT ({q_expr}) AS m FROM v_sub_ms_rt_qps WHERE ({q_expr}) IS NOT NULL AND ({q_expr}) >= 0 ORDER BY 1"
                ).fetchall()
            ]
        if not unique_minutes:
            tel_queries: list[str] = []
            for tbl_name in ("ms_rt_qps", "ms_resource", "node"):
                expr = _minute_expr(table_cols.get(tbl_name, set()))
                if inputs.get(tbl_name) and expr:
                    tel_queries.append(
                        f"SELECT DISTINCT ({expr}) AS m FROM v_sub_{tbl_name} WHERE ({expr}) IS NOT NULL AND ({expr}) >= 0"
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
        call_ts_col = "timestamp_ms" if "timestamp_ms" in call_cols else ("timestamp" if "timestamp" in call_cols else None)
        call_minutes: list[int] = []
        if 0 < len(call_files) < 4 and call_ts_col is not None:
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
                        m_expr = _minute_expr(table_cols.get(tbl_name, set()))
                        if m_expr:
                            _copy_sql(
                                con,
                                f"""
                                SELECT * FROM v_sub_{tbl_name}
                                WHERE ({m_expr}) IS NOT NULL
                                  AND ({m_expr}) >= 0
                                  AND ({m_expr}) <= {tel_cutoff}
                                """,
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

        spark = (
            SparkSession.builder.appName(f"ie212-bench-c{cores}")
            .master(f"local[{max(1, int(cores))}]")
            .config("spark.driver.memory", f"{max(1, int(memory_limit_gb))}g")
            .config("spark.sql.shuffle.partitions", "64")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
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
        handle.stop()


def _aggregate_metrics_duckdb(con: duckdb.DuckDBPyConnection, inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    qps_files = list(inputs.get("ms_rt_qps", ()))
    if not qps_files:
        raise FileNotFoundError("Missing ms_rt_qps inputs for aggregate_metrics")
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW v_bqps AS SELECT * FROM read_parquet({_sql_list(qps_files)}, union_by_name=true)"
    )
    cols = {r[0] for r in con.execute("DESCRIBE v_bqps").fetchall()}
    susp = "AND NOT COALESCE(CAST(http_metric_suspect AS BOOLEAN), FALSE)" if "http_metric_suspect" in cols else ""
    row = con.execute(
        f"""
        WITH containers AS (
            SELECT
                TRIM(CAST(msname AS VARCHAR)) AS msname,
                TRIM(CAST(msinstanceid AS VARCHAR)) AS msinstanceid,
                TRY_CAST(timestamp AS BIGINT) AS minute_ts,
                MAX(CASE WHEN TRIM(CAST(metric AS VARCHAR)) = 'providerRPC_RT' THEN TRY_CAST(value AS DOUBLE) END) AS rt,
                MAX(CASE WHEN TRIM(CAST(metric AS VARCHAR)) = 'providerRPC_MCR' THEN TRY_CAST(value AS DOUBLE) END) AS mcr
            FROM v_bqps
            WHERE msname IS NOT NULL AND msinstanceid IS NOT NULL
              AND TRIM(CAST(msname AS VARCHAR)) NOT IN {_SENTINELS_SQL}
              AND TRIM(CAST(msinstanceid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
              AND TRY_CAST(timestamp AS BIGINT) IS NOT NULL
              AND TRY_CAST(timestamp AS BIGINT) >= 0
              AND TRY_CAST(timestamp AS BIGINT) % 60000 = 0
              AND TRIM(CAST(metric AS VARCHAR)) IN ('providerRPC_RT', 'providerRPC_MCR')
              AND TRY_CAST(value AS DOUBLE) IS NOT NULL
              AND isfinite(TRY_CAST(value AS DOUBLE))
              AND TRY_CAST(value AS DOUBLE) >= 0.0
              {susp}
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


def _aggregate_metrics_pandas(inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    qps_files = list(inputs.get("ms_rt_qps", ()))
    if not qps_files:
        raise FileNotFoundError("Missing ms_rt_qps inputs for aggregate_metrics")
    df = pd.concat([pd.read_parquet(p) for p in qps_files], ignore_index=True)
    if "http_metric_suspect" in df.columns:
        df = df.loc[~df["http_metric_suspect"].fillna(False).astype(bool)]
    df["msname"] = df["msname"].astype(str).str.strip()
    df["msinstanceid"] = df["msinstanceid"].astype(str).str.strip()
    df["metric"] = df["metric"].astype(str).str.strip()
    df["timestamp"] = pd.to_numeric(df["timestamp"], errors="coerce")
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.loc[
        (~df["msname"].isin(_SENTINEL_SET))
        & (~df["msinstanceid"].isin(_SENTINEL_SET))
        & df["timestamp"].notna()
        & (df["timestamp"] >= 0)
        & ((df["timestamp"] % 60000) == 0)
        & df["metric"].isin(["providerRPC_RT", "providerRPC_MCR"])
        & np.isfinite(df["value"].fillna(np.nan))
        & (df["value"] >= 0.0)
    ].copy()
    if len(df) == 0:
        return 0, 0.0, 0.0
    df["timestamp"] = df["timestamp"].astype(np.int64)
    rt_df = (
        df.loc[df["metric"] == "providerRPC_RT"]
        .groupby(["msname", "msinstanceid", "timestamp"], as_index=False)["value"]
        .max()
        .rename(columns={"value": "rt"})
    )
    mcr_df = (
        df.loc[df["metric"] == "providerRPC_MCR"]
        .groupby(["msname", "msinstanceid", "timestamp"], as_index=False)["value"]
        .max()
        .rename(columns={"value": "mcr"})
    )
    merged = rt_df.merge(mcr_df, on=["msname", "msinstanceid", "timestamp"], how="inner")
    merged = merged.loc[merged["mcr"] > 0.0].copy()
    if len(merged) == 0:
        return 0, 0.0, 0.0
    merged["w_rt"] = merged["mcr"] * merged["rt"]
    agg = merged.groupby(["msname", "timestamp"], as_index=False)[["w_rt", "mcr"]].sum()
    agg["mean_rt_ms"] = agg["w_rt"] / agg["mcr"]
    return int(len(agg)), float(agg["mean_rt_ms"].sum()), float(agg["mcr"].sum())


def _aggregate_metrics_spark(spark: Any, inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    from pyspark.sql import functions as F

    qps_files = list(inputs.get("ms_rt_qps", ()))
    if not qps_files:
        raise FileNotFoundError("Missing ms_rt_qps inputs for aggregate_metrics")
    df = spark.read.parquet(*qps_files)
    if "http_metric_suspect" in df.columns:
        df = df.filter(~F.coalesce(F.col("http_metric_suspect").cast("boolean"), F.lit(False)))
    df = (
        df.withColumn("msname", F.trim(F.col("msname").cast("string")))
        .withColumn("msinstanceid", F.trim(F.col("msinstanceid").cast("string")))
        .withColumn("metric", F.trim(F.col("metric").cast("string")))
        .withColumn("ts", F.expr("try_cast(timestamp AS BIGINT)"))
        .withColumn("val", F.expr("try_cast(value AS DOUBLE)"))
        .filter(
            F.col("msname").isNotNull()
            & F.col("msinstanceid").isNotNull()
            & (~F.col("msname").isin(*_SENTINEL_SET))
            & (~F.col("msinstanceid").isin(*_SENTINEL_SET))
            & F.col("ts").isNotNull()
            & (F.col("ts") >= 0)
            & (F.col("ts") % 60000 == 0)
            & F.col("metric").isin("providerRPC_RT", "providerRPC_MCR")
            & F.col("val").isNotNull()
            & (~F.isnan(F.col("val")))
            & (F.abs(F.col("val")) != float("inf"))
            & (F.col("val") >= 0.0)
        )
    )
    containers = (
        df.groupBy("msname", "msinstanceid", "ts")
        .agg(
            F.max(F.when(F.col("metric") == "providerRPC_RT", F.col("val"))).alias("rt"),
            F.max(F.when(F.col("metric") == "providerRPC_MCR", F.col("val"))).alias("mcr"),
        )
        .filter(F.col("rt").isNotNull() & F.col("mcr").isNotNull() & (F.col("mcr") > 0.0))
    )
    svc_min = (
        containers.groupBy("msname", "ts")
        .agg((F.sum(F.col("mcr") * F.col("rt")) / F.sum("mcr")).alias("mean_rt_ms"), F.sum("mcr").alias("total_mcr"))
    )
    res = svc_min.agg(
        F.count("*").alias("n"),
        F.coalesce(F.sum("mean_rt_ms"), F.lit(0.0)).alias("s1"),
        F.coalesce(F.sum("total_mcr"), F.lit(0.0)).alias("s2"),
    ).collect()[0]
    return int(res["n"] or 0), float(res["s1"] or 0.0), float(res["s2"] or 0.0)


def _aggregate_edges_duckdb(con: duckdb.DuckDBPyConnection, inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    call_files = list(inputs.get("calls_canonical", ()))
    if not call_files:
        raise FileNotFoundError("Missing calls_canonical inputs for aggregate_edges")
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW v_bcalls AS SELECT * FROM read_parquet({_sql_list(call_files)}, union_by_name=true)"
    )
    cols = {r[0] for r in con.execute("DESCRIBE v_bcalls").fetchall()}
    rt_expr = "TRY_CAST(raw_rt_ms AS DOUBLE)" if "raw_rt_ms" in cols else ("TRY_CAST(rt AS DOUBLE)" if "rt" in cols else "0.0")
    row = con.execute(
        f"""
        WITH edges AS (
            SELECT
                TRIM(CAST(um AS VARCHAR)) AS u,
                TRIM(CAST(dm AS VARCHAR)) AS v,
                TRIM(CAST(rpctype AS VARCHAR)) AS rpctype,
                COUNT(*) AS cnt,
                SUM(CASE WHEN ({rt_expr}) IS NOT NULL AND ({rt_expr}) >= 0.0 THEN ({rt_expr}) ELSE 0.0 END) AS rt_sum
            FROM v_bcalls
            WHERE um IS NOT NULL AND dm IS NOT NULL AND rpctype IS NOT NULL
              AND TRIM(CAST(um AS VARCHAR)) NOT IN {_SENTINELS_SQL}
              AND TRIM(CAST(dm AS VARCHAR)) NOT IN {_SENTINELS_SQL}
              AND TRIM(CAST(rpctype AS VARCHAR)) <> ''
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
    df = pd.concat([pd.read_parquet(p) for p in call_files], ignore_index=True)
    df["u"] = df["um"].astype(str).str.strip()
    df["v"] = df["dm"].astype(str).str.strip()
    df["rpctype"] = df["rpctype"].astype(str).str.strip()
    df = df.loc[
        df["um"].notna()
        & df["dm"].notna()
        & df["rpctype"].notna()
        & (~df["u"].isin(_SENTINEL_SET))
        & (~df["v"].isin(_SENTINEL_SET))
        & (df["rpctype"] != "")
    ].copy()
    if len(df) == 0:
        return 0, 0.0, 0.0
    rt_src = "raw_rt_ms" if "raw_rt_ms" in df.columns else ("rt" if "rt" in df.columns else None)
    if rt_src is not None:
        rt_vals = pd.to_numeric(df[rt_src], errors="coerce").fillna(-1.0)
        df["rt_pos"] = np.where(rt_vals >= 0.0, rt_vals, 0.0)
    else:
        df["rt_pos"] = 0.0
    agg = df.groupby(["u", "v", "rpctype"], as_index=False).agg(cnt=("u", "count"), rt_sum=("rt_pos", "sum"))
    return int(len(agg)), float(agg["cnt"].sum()), float(agg["rt_sum"].sum())


def _aggregate_edges_spark(spark: Any, inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    from pyspark.sql import functions as F

    call_files = list(inputs.get("calls_canonical", ()))
    if not call_files:
        raise FileNotFoundError("Missing calls_canonical inputs for aggregate_edges")
    df = spark.read.parquet(*call_files)
    rt_src = "raw_rt_ms" if "raw_rt_ms" in df.columns else ("rt" if "rt" in df.columns else None)
    rt_col = F.expr(f"try_cast({rt_src} AS DOUBLE)") if rt_src else F.lit(0.0)
    df = (
        df.withColumn("u", F.trim(F.col("um").cast("string")))
        .withColumn("v", F.trim(F.col("dm").cast("string")))
        .withColumn("rpctype", F.trim(F.col("rpctype").cast("string")))
        .filter(
            F.col("um").isNotNull()
            & F.col("dm").isNotNull()
            & F.col("rpctype").isNotNull()
            & (~F.col("u").isin(*_SENTINEL_SET))
            & (~F.col("v").isin(*_SENTINEL_SET))
            & (F.col("rpctype") != "")
        )
        .withColumn("rt_pos", F.when(rt_col.isNotNull() & (rt_col >= 0.0), rt_col).otherwise(F.lit(0.0)))
    )
    edges = df.groupBy("u", "v", "rpctype").agg(F.count("*").alias("cnt"), F.sum("rt_pos").alias("rt_sum"))
    res = edges.agg(
        F.count("*").alias("n"),
        F.coalesce(F.sum("cnt"), F.lit(0.0)).alias("s1"),
        F.coalesce(F.sum("rt_sum"), F.lit(0.0)).alias("s2"),
    ).collect()[0]
    return int(res["n"] or 0), float(res["s1"] or 0.0), float(res["s2"] or 0.0)


def _join_metrics_res_host_duckdb(con: duckdb.DuckDBPyConnection, inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    qps_files = list(inputs.get("ms_rt_qps", ()))
    res_files = list(inputs.get("ms_resource", ()))
    node_files = list(inputs.get("node", ()))
    if not (qps_files and res_files and node_files):
        raise FileNotFoundError("Missing qps/res/node inputs for join_metrics_resources_host")
    con.execute(f"CREATE OR REPLACE TEMP VIEW v_jq AS SELECT * FROM read_parquet({_sql_list(qps_files)}, union_by_name=true)")
    con.execute(f"CREATE OR REPLACE TEMP VIEW v_jr AS SELECT * FROM read_parquet({_sql_list(res_files)}, union_by_name=true)")
    con.execute(f"CREATE OR REPLACE TEMP VIEW v_jn AS SELECT * FROM read_parquet({_sql_list(node_files)}, union_by_name=true)")

    qcols = {r[0] for r in con.execute("DESCRIBE v_jq").fetchall()}
    rcols = {r[0] for r in con.execute("DESCRIBE v_jr").fetchall()}
    ncols = {r[0] for r in con.execute("DESCRIBE v_jn").fetchall()}
    susp = "AND NOT COALESCE(CAST(http_metric_suspect AS BOOLEAN), FALSE)" if "http_metric_suspect" in qcols else ""
    r_mcol = "CAST(r.minute_ts AS BIGINT)" if "minute_ts" in rcols else "(TRY_CAST(r.timestamp AS BIGINT) // 60000) * 60000"
    n_mcol = "CAST(minute_ts AS BIGINT)" if "minute_ts" in ncols else "(TRY_CAST(timestamp AS BIGINT) // 60000) * 60000"
    r_nid = "TRIM(CAST(r.nodeid AS VARCHAR))" if "nodeid" in rcols else "CAST(NULL AS VARCHAR)"

    row = con.execute(
        f"""
        WITH qps_c AS (
            SELECT
                TRIM(CAST(msname AS VARCHAR)) AS msname,
                TRIM(CAST(msinstanceid AS VARCHAR)) AS msinstanceid,
                TRY_CAST(timestamp AS BIGINT) AS minute_ts,
                MAX(CASE WHEN TRIM(CAST(metric AS VARCHAR)) = 'providerRPC_RT' THEN TRY_CAST(value AS DOUBLE) END) AS rt,
                MAX(CASE WHEN TRIM(CAST(metric AS VARCHAR)) = 'providerRPC_MCR' THEN TRY_CAST(value AS DOUBLE) END) AS mcr
            FROM v_jq
            WHERE msname IS NOT NULL AND msinstanceid IS NOT NULL
              AND TRIM(CAST(msname AS VARCHAR)) NOT IN {_SENTINELS_SQL}
              AND TRIM(CAST(msinstanceid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
              AND TRY_CAST(timestamp AS BIGINT) >= 0 AND TRY_CAST(timestamp AS BIGINT) % 60000 = 0
              AND TRIM(CAST(metric AS VARCHAR)) IN ('providerRPC_RT', 'providerRPC_MCR')
              AND isfinite(TRY_CAST(value AS DOUBLE)) AND TRY_CAST(value AS DOUBLE) >= 0.0
              {susp}
            GROUP BY 1, 2, 3
        ),
        qps_min AS (
            SELECT msname, minute_ts, SUM(mcr * rt) / SUM(mcr) AS mean_rt_ms
            FROM qps_c WHERE rt IS NOT NULL AND mcr IS NOT NULL AND mcr > 0.0
            GROUP BY 1, 2
        ),
        node_min AS (
            SELECT TRIM(CAST(nodeid AS VARCHAR)) AS nodeid, {n_mcol} AS minute_ts, AVG(TRY_CAST(node_cpu_usage AS DOUBLE)) AS node_cpu
            FROM v_jn
            WHERE nodeid IS NOT NULL AND TRIM(CAST(nodeid AS VARCHAR)) NOT IN {_SENTINELS_SQL}
              AND ({n_mcol}) IS NOT NULL AND TRY_CAST(node_cpu_usage AS DOUBLE) >= 0.0
            GROUP BY 1, 2
        ),
        res_min AS (
            SELECT
                TRIM(CAST(r.msname AS VARCHAR)) AS msname,
                {r_mcol} AS minute_ts,
                AVG(TRY_CAST(r.instance_cpu_usage AS DOUBLE)) AS inst_cpu,
                AVG(n.node_cpu) AS host_cpu
            FROM v_jr r
            LEFT JOIN node_min n
              ON {r_nid} = n.nodeid AND ({r_mcol}) = n.minute_ts
            WHERE r.msname IS NOT NULL AND TRIM(CAST(r.msname AS VARCHAR)) NOT IN {_SENTINELS_SQL}
              AND ({r_mcol}) IS NOT NULL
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

    qdf = pd.concat([pd.read_parquet(p) for p in qps_files], ignore_index=True)
    if "http_metric_suspect" in qdf.columns:
        qdf = qdf.loc[~qdf["http_metric_suspect"].fillna(False).astype(bool)]
    qdf["msname"] = qdf["msname"].astype(str).str.strip()
    qdf["msinstanceid"] = qdf["msinstanceid"].astype(str).str.strip()
    qdf["metric"] = qdf["metric"].astype(str).str.strip()
    qdf["timestamp"] = pd.to_numeric(qdf["timestamp"], errors="coerce")
    qdf["value"] = pd.to_numeric(qdf["value"], errors="coerce")
    qdf = qdf.loc[
        (~qdf["msname"].isin(_SENTINEL_SET))
        & (~qdf["msinstanceid"].isin(_SENTINEL_SET))
        & (qdf["timestamp"] >= 0)
        & ((qdf["timestamp"] % 60000) == 0)
        & qdf["metric"].isin(["providerRPC_RT", "providerRPC_MCR"])
        & np.isfinite(qdf["value"].fillna(np.nan))
        & (qdf["value"] >= 0.0)
    ].copy()
    if len(qdf) == 0:
        return 0, 0.0, 0.0
    qdf["minute_ts"] = qdf["timestamp"].astype(np.int64)
    rt_df = qdf.loc[qdf["metric"] == "providerRPC_RT"].groupby(["msname", "msinstanceid", "minute_ts"], as_index=False)["value"].max().rename(columns={"value": "rt"})
    mcr_df = qdf.loc[qdf["metric"] == "providerRPC_MCR"].groupby(["msname", "msinstanceid", "minute_ts"], as_index=False)["value"].max().rename(columns={"value": "mcr"})
    qm = rt_df.merge(mcr_df, on=["msname", "msinstanceid", "minute_ts"], how="inner")
    qm = qm.loc[qm["mcr"] > 0.0].copy()
    if len(qm) == 0:
        return 0, 0.0, 0.0
    qm["w_rt"] = qm["mcr"] * qm["rt"]
    qps_min = qm.groupby(["msname", "minute_ts"], as_index=False)[["w_rt", "mcr"]].sum()
    qps_min["mean_rt_ms"] = qps_min["w_rt"] / qps_min["mcr"]

    ndf = pd.concat([pd.read_parquet(p) for p in node_files], ignore_index=True)
    ndf["nodeid"] = ndf["nodeid"].astype(str).str.strip()
    if "minute_ts" in ndf.columns:
        ndf["minute_ts"] = pd.to_numeric(ndf["minute_ts"], errors="coerce")
    else:
        ndf["minute_ts"] = (pd.to_numeric(ndf["timestamp"], errors="coerce") // 60000) * 60000
    ndf["node_cpu"] = pd.to_numeric(ndf["node_cpu_usage"], errors="coerce")
    ndf = ndf.loc[(~ndf["nodeid"].isin(_SENTINEL_SET)) & ndf["minute_ts"].notna() & (ndf["node_cpu"] >= 0.0)]
    ndf["minute_ts"] = ndf["minute_ts"].astype(np.int64)
    node_min = ndf.groupby(["nodeid", "minute_ts"], as_index=False)["node_cpu"].mean()

    rdf = pd.concat([pd.read_parquet(p) for p in res_files], ignore_index=True)
    rdf["msname"] = rdf["msname"].astype(str).str.strip()
    if "minute_ts" in rdf.columns:
        rdf["minute_ts"] = pd.to_numeric(rdf["minute_ts"], errors="coerce")
    else:
        rdf["minute_ts"] = (pd.to_numeric(rdf["timestamp"], errors="coerce") // 60000) * 60000
    rdf["inst_cpu"] = pd.to_numeric(rdf["instance_cpu_usage"], errors="coerce")
    rdf["nodeid_clean"] = rdf["nodeid"].astype(str).str.strip() if "nodeid" in rdf.columns else None
    rdf = rdf.loc[(~rdf["msname"].isin(_SENTINEL_SET)) & rdf["minute_ts"].notna()].copy()
    rdf["minute_ts"] = rdf["minute_ts"].astype(np.int64)
    rdf = rdf.merge(node_min, left_on=["nodeid_clean", "minute_ts"], right_on=["nodeid", "minute_ts"], how="left")
    res_min = rdf.groupby(["msname", "minute_ts"], as_index=False).agg(inst_cpu=("inst_cpu", "mean"), host_cpu=("node_cpu", "mean"))

    joined = qps_min.merge(res_min, on=["msname", "minute_ts"], how="inner")
    if len(joined) == 0:
        return 0, 0.0, 0.0
    s1 = float((joined["mean_rt_ms"] + joined["inst_cpu"].fillna(0.0)).sum())
    s2 = float(joined["host_cpu"].fillna(0.0).sum())
    return int(len(joined)), s1, s2


def _join_metrics_res_host_spark(spark: Any, inputs: Mapping[str, Sequence[str]]) -> tuple[int, float, float]:
    from pyspark.sql import functions as F

    qps_files = list(inputs.get("ms_rt_qps", ()))
    res_files = list(inputs.get("ms_resource", ()))
    node_files = list(inputs.get("node", ()))
    if not (qps_files and res_files and node_files):
        raise FileNotFoundError("Missing qps/res/node inputs for join_metrics_resources_host")

    qdf = spark.read.parquet(*qps_files)
    if "http_metric_suspect" in qdf.columns:
        qdf = qdf.filter(~F.coalesce(F.col("http_metric_suspect").cast("boolean"), F.lit(False)))
    qdf = (
        qdf.withColumn("msname", F.trim(F.col("msname").cast("string")))
        .withColumn("msinstanceid", F.trim(F.col("msinstanceid").cast("string")))
        .withColumn("metric", F.trim(F.col("metric").cast("string")))
        .withColumn("minute_ts", F.expr("try_cast(timestamp AS BIGINT)"))
        .withColumn("val", F.expr("try_cast(value AS DOUBLE)"))
        .filter(
            F.col("msname").isNotNull() & F.col("msinstanceid").isNotNull()
            & (~F.col("msname").isin(*_SENTINEL_SET)) & (~F.col("msinstanceid").isin(*_SENTINEL_SET))
            & F.col("minute_ts").isNotNull() & (F.col("minute_ts") >= 0) & (F.col("minute_ts") % 60000 == 0)
            & F.col("metric").isin("providerRPC_RT", "providerRPC_MCR")
            & F.col("val").isNotNull() & (~F.isnan("val")) & (F.abs(F.col("val")) != float("inf")) & (F.col("val") >= 0.0)
        )
    )
    qc = (
        qdf.groupBy("msname", "msinstanceid", "minute_ts")
        .agg(
            F.max(F.when(F.col("metric") == "providerRPC_RT", F.col("val"))).alias("rt"),
            F.max(F.when(F.col("metric") == "providerRPC_MCR", F.col("val"))).alias("mcr"),
        )
        .filter(F.col("rt").isNotNull() & F.col("mcr").isNotNull() & (F.col("mcr") > 0.0))
    )
    qps_min = qc.groupBy("msname", "minute_ts").agg((F.sum(F.col("mcr") * F.col("rt")) / F.sum("mcr")).alias("mean_rt_ms"))

    ndf = spark.read.parquet(*node_files)
    n_mexpr = F.col("minute_ts").cast("bigint") if "minute_ts" in ndf.columns else ((F.expr("try_cast(timestamp AS BIGINT)") / F.lit(60000)).cast("bigint") * F.lit(60000))
    node_min = (
        ndf.withColumn("nodeid", F.trim(F.col("nodeid").cast("string")))
        .withColumn("minute_ts", n_mexpr)
        .withColumn("ncpu", F.expr("try_cast(node_cpu_usage AS DOUBLE)"))
        .filter(F.col("nodeid").isNotNull() & (~F.col("nodeid").isin(*_SENTINEL_SET)) & F.col("minute_ts").isNotNull() & (F.col("ncpu") >= 0.0))
        .groupBy("nodeid", "minute_ts")
        .agg(F.avg("ncpu").alias("node_cpu"))
    )

    rdf = spark.read.parquet(*res_files)
    r_mexpr = F.col("minute_ts").cast("bigint") if "minute_ts" in rdf.columns else ((F.expr("try_cast(timestamp AS BIGINT)") / F.lit(60000)).cast("bigint") * F.lit(60000))
    r_nid = F.trim(F.col("nodeid").cast("string")) if "nodeid" in rdf.columns else F.lit(None).cast("string")
    res_pre = (
        rdf.withColumn("msname", F.trim(F.col("msname").cast("string")))
        .withColumn("minute_ts", r_mexpr)
        .withColumn("r_nodeid", r_nid)
        .withColumn("icpu", F.expr("try_cast(instance_cpu_usage AS DOUBLE)"))
        .filter(F.col("msname").isNotNull() & (~F.col("msname").isin(*_SENTINEL_SET)) & F.col("minute_ts").isNotNull())
    )
    res_min = (
        res_pre.join(node_min, (res_pre["r_nodeid"] == node_min["nodeid"]) & (res_pre["minute_ts"] == node_min["minute_ts"]), "left")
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
