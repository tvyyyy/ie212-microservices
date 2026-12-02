"""Empirically verify MSRTQps 60s window boundary semantics against 30s MSResource CPU telemetry.

Resolves the `window_boundaries_verified=false` guard documented in docs/silver_metrics_runbook.md
by checking lagged correlations between `providerRPC_MCR` at `ts` and 30s->60s floored
`instance_cpu_usage` at `ts + lag_ms` for lags `{-60000, 0, +60000}`:
- If `lag = 0` (`resource_minute == ts`) dominates, `MSRTQps.timestamp` marks window start `[ts, ts+60s)`.
- If `lag = -60000` (`resource_minute == ts - 60000`) dominates, `MSRTQps.timestamp` marks window end `(ts-60s, ts]`.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa


def _resolve_parquet_list(source: str | Path | Sequence[str | Path]) -> list[str]:
    items = [source] if isinstance(source, (str, Path)) else list(source)
    files: list[Path] = []
    for item in items:
        p = Path(item)
        if p.is_file():
            files.append(p.resolve())
        elif p.is_dir():
            files.extend(f.resolve() for f in sorted(p.rglob("*.parquet")) if f.is_file())
    return [f.as_posix() for f in sorted(set(files))]


def verify_rtqps_window_boundaries(
    rtqps_source: str | Path | Sequence[str | Path] | Iterable[Mapping[str, Any]],
    resource_source: str | Path | Sequence[str | Path] | Iterable[Mapping[str, Any]],
    *,
    metric_name: str = "providerRPC_MCR",
    memory_limit: str = "1GB",
    min_pairs: int = 20,
    min_corr_margin: float = 0.03,
) -> dict[str, Any]:
    """Verify whether MSRTQps timestamps mark window start [t, t+60s) or window end (t-60s, t]."""
    con = duckdb.connect(":memory:")
    try:
        safe_limit = str(memory_limit).replace("'", "")
        con.execute(f"SET memory_limit = '{safe_limit}'")
        con.execute("SET threads = 2")

        if isinstance(rtqps_source, (str, Path)) or (
            isinstance(rtqps_source, Sequence)
            and rtqps_source
            and isinstance(rtqps_source[0], (str, Path))
        ):
            qps_files = _resolve_parquet_list(rtqps_source)
            if not qps_files:
                raise FileNotFoundError(f"No Parquet files found for rtqps_source={rtqps_source!r}")
            qps_lit = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in qps_files) + "]"
            con.execute(f"CREATE TEMP VIEW raw_qps AS SELECT * FROM read_parquet({qps_lit})")
        else:
            qps_list = [dict(r) for r in rtqps_source]  # type: ignore[arg-type]
            if not qps_list:
                return {
                    "window_boundaries_verified": False,
                    "dominant_alignment": "inconclusive",
                    "recommended_label_shift_ms": 0,
                    "correlations_by_lag_ms": {},
                    "reason": "empty_rtqps_input",
                }
            con.register("raw_qps", pa.Table.from_pylist(qps_list))

        if isinstance(resource_source, (str, Path)) or (
            isinstance(resource_source, Sequence)
            and resource_source
            and isinstance(resource_source[0], (str, Path))
        ):
            res_files = _resolve_parquet_list(resource_source)
            if not res_files:
                raise FileNotFoundError(f"No Parquet files found for resource_source={resource_source!r}")
            res_lit = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in res_files) + "]"
            con.execute(f"CREATE TEMP VIEW raw_res AS SELECT * FROM read_parquet({res_lit})")
        else:
            res_list = [dict(r) for r in resource_source]  # type: ignore[arg-type]
            if not res_list:
                return {
                    "window_boundaries_verified": False,
                    "dominant_alignment": "inconclusive",
                    "recommended_label_shift_ms": 0,
                    "correlations_by_lag_ms": {},
                    "reason": "empty_resource_input",
                }
            con.register("raw_res", pa.Table.from_pylist(res_list))

        con.execute(
            """
            CREATE TEMP TABLE qps_min AS
            SELECT
                CAST(msname AS VARCHAR) AS msname,
                CAST(msinstanceid AS VARCHAR) AS msinstanceid,
                (CAST(timestamp AS BIGINT) // 60000) * 60000 AS ts_ms,
                AVG(CAST(value AS DOUBLE)) AS mcr
            FROM raw_qps
            WHERE CAST(metric AS VARCHAR) = ?
              AND TRY_CAST(timestamp AS BIGINT) IS NOT NULL
              AND TRY_CAST(value AS DOUBLE) IS NOT NULL
              AND CAST(value AS DOUBLE) >= 0
            GROUP BY 1, 2, 3
            """,
            [metric_name],
        )

        # Normalize either 30s raw/Silver MSResource or already-aligned ms_resource_minute
        res_cols = {
            r[0]
            for r in con.execute("DESCRIBE raw_res").fetchall()
        }
        ts_expr = "minute_ts" if "minute_ts" in res_cols else "(CAST(timestamp AS BIGINT) // 60000) * 60000"
        con.execute(
            f"""
            CREATE TEMP TABLE res_min AS
            SELECT
                CAST(msname AS VARCHAR) AS msname,
                CAST(msinstanceid AS VARCHAR) AS msinstanceid,
                {ts_expr} AS minute_ts,
                AVG(CAST(instance_cpu_usage AS DOUBLE)) AS cpu
            FROM raw_res
            WHERE TRY_CAST(instance_cpu_usage AS DOUBLE) IS NOT NULL
              AND CAST(instance_cpu_usage AS DOUBLE) >= 0
            GROUP BY 1, 2, 3
            """
        )

        # Within-container centered values remove static cross-container scale confounding
        con.execute(
            """
            CREATE TEMP TABLE qps_c AS
            SELECT
                msname,
                msinstanceid,
                ts_ms,
                mcr - AVG(mcr) OVER (PARTITION BY msname, msinstanceid) AS mcr_c
            FROM qps_min
            """
        )
        con.execute(
            """
            CREATE TEMP TABLE res_c AS
            SELECT
                msname,
                msinstanceid,
                minute_ts,
                cpu - AVG(cpu) OVER (PARTITION BY msname, msinstanceid) AS cpu_c
            FROM res_min
            """
        )

        corr_by_lag: dict[int, dict[str, Any]] = {}
        for lag_ms in (-60_000, 0, 60_000):
            row = con.execute(
                """
                SELECT
                    COUNT(*) AS n_pairs,
                    CORR(q.mcr_c, r.cpu_c) AS within_pearson
                FROM qps_c q
                JOIN res_c r
                  ON q.msname = r.msname
                 AND q.msinstanceid = r.msinstanceid
                 AND r.minute_ts = q.ts_ms + ?
                """,
                [lag_ms],
            ).fetchone()
            n_pairs = int(row[0] or 0)
            corr_val = float(row[1]) if row[1] is not None else None
            corr_by_lag[lag_ms] = {
                "lag_ms": lag_ms,
                "pair_count": n_pairs,
                "within_container_corr": corr_val,
            }

        c_minus = corr_by_lag[-60_000]["within_container_corr"]
        c_zero = corr_by_lag[0]["within_container_corr"]
        c_plus = corr_by_lag[60_000]["within_container_corr"]
        valid_pairs = min(
            corr_by_lag[-60_000]["pair_count"],
            corr_by_lag[0]["pair_count"],
        )

        if valid_pairs < min_pairs or c_minus is None or c_zero is None:
            dominant = "inconclusive"
            verified = False
            shift_ms = 0
        else:
            best_lag = max(
                (lag for lag, d in corr_by_lag.items() if d["within_container_corr"] is not None),
                key=lambda lag: float(corr_by_lag[lag]["within_container_corr"]),
            )
            if best_lag == 0 and (c_zero - c_minus) >= min_corr_margin and (
                c_plus is None or (c_zero - c_plus) >= min_corr_margin
            ):
                dominant = "window_start"
                verified = True
                shift_ms = 0
            elif best_lag == -60_000 and (c_minus - c_zero) >= min_corr_margin:
                dominant = "window_end"
                verified = True
                shift_ms = 60_000
            else:
                dominant = "inconclusive"
                verified = False
                shift_ms = 0

        return {
            "window_boundaries_verified": verified,
            "dominant_alignment": dominant,
            "recommended_label_shift_ms": shift_ms,
            "metric_name": metric_name,
            "correlations_by_lag_ms": {str(k): v for k, v in corr_by_lag.items()},
        }
    finally:
        con.close()
