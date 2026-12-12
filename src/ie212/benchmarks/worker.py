"""Subprocess-isolated benchmark worker executing one (engine, workload, fraction, cores) cell."""

from __future__ import annotations

import argparse
from contextlib import suppress
import gc
import json
import os
from pathlib import Path
import statistics
import time
from typing import Any, Mapping, Sequence

from ie212.benchmarks.workloads import (
    RESULT_PREFIX,
    canonical_workload_name,
    close_engine,
    detect_java_major_version,
    execute_workload,
    init_engine,
)

__all__ = [
    "RESULT_PREFIX",
    "build_parser",
    "run_worker",
]


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Isolated IE212 benchmark worker subprocess.")
    p.add_argument("--engine", required=True, choices=("duckdb", "pandas", "spark"))
    p.add_argument("--workload", required=True)
    p.add_argument("--inputs-json", required=True)
    p.add_argument("--cores", type=int, default=2)
    p.add_argument("--memory-limit-gb", type=int, default=6)
    p.add_argument("--warmup-runs", type=int, default=1)
    p.add_argument("--timed-runs", type=int, default=3)
    p.add_argument(
        "--result-json",
        default=None,
        help="Optional file path to write the structured JSON result payload atomically (UTF-8).",
    )
    return p


def _quantile_iqr(values: list[float]) -> tuple[float, float]:
    if not values:
        return 0.0, 0.0
    s = sorted(values)
    med = float(statistics.median(s))
    if len(s) < 2:
        return med, 0.0
    import numpy as np

    q25, q75 = np.quantile(s, [0.25, 0.75])
    return med, float(q75 - q25)


def _emit_result(payload: Mapping[str, Any], result_json_path: str | None) -> None:
    encoded = json.dumps(payload)
    if result_json_path:
        dst = Path(result_json_path)
        try:
            dst.parent.mkdir(parents=True, exist_ok=True)
            tmp_dst = dst.with_name(f".{dst.name}.{os.getpid()}.tmp")
            tmp_dst.write_text(encoded, encoding="utf-8")
            os.replace(tmp_dst, dst)
        except OSError:
            try:
                dst.write_text(encoded, encoding="utf-8")
            except OSError:
                pass
    print("\n" + RESULT_PREFIX + encoded, flush=True)


def _cleanup_spark_between_runs(handle: Any, settle_sec: float = 0.5) -> None:
    """Give ContextCleaner time to release shuffle blocks outside the timed run."""
    gc.collect()
    with suppress(Exception):
        handle.catalog.clearCache()
    for attempt in range(2):
        if attempt and settle_sec > 0:
            time.sleep(settle_sec)
        with suppress(Exception):
            handle._jvm.System.gc()


def run_worker(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    inputs_raw = Path(args.inputs_json)
    inputs = (
        json.loads(inputs_raw.read_text(encoding="utf-8"))
        if inputs_raw.is_file()
        else json.loads(args.inputs_json)
    )
    workload = canonical_workload_name(args.workload)

    if args.engine == "spark":
        java_major, msg = detect_java_major_version()
        if java_major is None or java_major < 17:
            payload = {
                "status": "skipped_java_lt_17",
                "engine": args.engine,
                "workload": workload,
                "cores": int(args.cores),
                "spill_mb": "NA",
                "reason": msg,
            }
            _emit_result(payload, args.result_json)
            return 0

    handle: Any = None
    try:
        t0_init = time.perf_counter()
        handle = init_engine(
            args.engine,
            cores=int(args.cores),
            memory_limit_gb=int(args.memory_limit_gb),
        )
        t_init_sec = time.perf_counter() - t0_init

        for _ in range(max(0, int(args.warmup_runs))):
            execute_workload(engine=args.engine, workload=workload, handle=handle, inputs=inputs)
            if args.engine == "spark":
                _cleanup_spark_between_runs(handle)

        durations: list[float] = []
        last_res: dict[str, Any] = {}
        for _ in range(max(1, int(args.timed_runs))):
            t0 = time.perf_counter()
            last_res = execute_workload(
                engine=args.engine,
                workload=workload,
                handle=handle,
                inputs=inputs,
            )
            durations.append(time.perf_counter() - t0)
            if args.engine == "spark":
                _cleanup_spark_between_runs(handle)

        t_med, t_iqr = _quantile_iqr(durations)
        payload = {
            "status": "ok",
            "engine": args.engine,
            "workload": workload,
            "cores": int(args.cores),
            "memory_limit_gb": int(args.memory_limit_gb),
            "t_init_sec": float(t_init_sec),
            "run_durations_sec": durations,
            "t_exec_median_sec": t_med,
            "t_exec_iqr_sec": t_iqr,
            "t_total_median_sec": float(t_init_sec + t_med),
            "spill_mb": "NA",
            "row_count": int(last_res.get("row_count", 0)),
            "checksum": float(last_res.get("checksum", 0.0)),
            "secondary_checksum": float(last_res.get("secondary_checksum", 0.0)),
        }
        _emit_result(payload, args.result_json)
        return 0
    except Exception as exc:  # noqa: BLE001
        payload = {
            "status": "failed",
            "engine": args.engine,
            "workload": workload,
            "cores": int(args.cores),
            "spill_mb": "NA",
            "error": str(exc),
        }
        _emit_result(payload, args.result_json)
        return 1
    finally:
        try:
            close_engine(args.engine, handle)
        except Exception:  # noqa: BLE001
            pass


if __name__ == "__main__":
    raise SystemExit(run_worker())
