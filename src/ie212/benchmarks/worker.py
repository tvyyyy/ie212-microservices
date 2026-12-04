"""Subprocess-isolated benchmark worker executing one (engine, workload, fraction, cores) cell."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import statistics
import sys
import time
from typing import Any, Sequence

from ie212.benchmarks.workloads import (
    canonical_workload_name,
    close_engine,
    detect_java_major_version,
    execute_workload,
    init_engine,
)

RESULT_PREFIX = "IE212_BENCH_RESULT:"


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Isolated IE212 benchmark worker subprocess.")
    p.add_argument("--engine", required=True, choices=("duckdb", "pandas", "spark"))
    p.add_argument("--workload", required=True)
    p.add_argument("--inputs-json", required=True)
    p.add_argument("--cores", type=int, default=2)
    p.add_argument("--memory-limit-gb", type=int, default=6)
    p.add_argument("--warmup-runs", type=int, default=1)
    p.add_argument("--timed-runs", type=int, default=3)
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


def run_worker(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    inputs_raw = Path(args.inputs_json)
    inputs = json.loads(inputs_raw.read_text(encoding="utf-8")) if inputs_raw.is_file() else json.loads(args.inputs_json)
    workload = canonical_workload_name(args.workload)

    if args.engine == "spark":
        java_major, msg = detect_java_major_version()
        if java_major is None or java_major < 17:
            payload = {
                "status": "skipped_java_lt_17",
                "engine": args.engine,
                "workload": workload,
                "cores": args.cores,
                "spill_mb": "NA",
                "reason": msg,
            }
            print(RESULT_PREFIX + json.dumps(payload), flush=True)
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
        print(RESULT_PREFIX + json.dumps(payload), flush=True)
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
        print(RESULT_PREFIX + json.dumps(payload), flush=True)
        return 1
    finally:
        try:
            close_engine(args.engine, handle)
        except Exception:  # noqa: BLE001
            pass


if __name__ == "__main__":
    raise SystemExit(run_worker())
