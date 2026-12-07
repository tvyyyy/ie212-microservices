"""Subprocess-isolated RQ3 benchmark runner with cross-platform RSS/spill polling & equivalence verification."""

from __future__ import annotations

from collections import deque
import csv
import ctypes
from ctypes import wintypes
import importlib.util
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
from typing import Any, Mapping, Sequence

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure

from ie212.benchmarks.workloads import (
    RESULT_PREFIX,
    canonical_workload_name,
    discover_benchmark_inputs,
    materialize_nested_subsets,
)

_HAS_PSUTIL = importlib.util.find_spec("psutil") is not None


def _sample_tree_rss_bytes_psutil(root_pid: int) -> int:
    import psutil

    total = 0
    try:
        proc = psutil.Process(root_pid)
        procs = [proc] + proc.children(recursive=True)
        for p in procs:
            try:
                total += int(p.memory_info().rss)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return 0
    return total


def _sample_tree_rss_bytes_linux(root_pid: int) -> int:
    children: dict[int, list[int]] = {}
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return 0
    for entry in proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        try:
            stat_txt = (entry / "stat").read_text(encoding="utf-8", errors="ignore")
            rparen = stat_txt.rfind(")")
            if rparen >= 0:
                fields = stat_txt[rparen + 2 :].split()
                ppid = int(fields[1])
                children.setdefault(ppid, []).append(pid)
        except (OSError, ValueError, IndexError):
            continue

    tree: set[int] = set()
    q = deque([root_pid])
    while q:
        cur = q.popleft()
        if cur in tree:
            continue
        tree.add(cur)
        q.extend(children.get(cur, ()))

    total_kb = 0
    for pid in tree:
        try:
            status_txt = (proc_root / str(pid) / "status").read_text(encoding="utf-8", errors="ignore")
            for line in status_txt.splitlines():
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        total_kb += int(parts[1])
                    break
        except (OSError, ValueError):
            continue
    return total_kb * 1024


def _sample_tree_rss_bytes_windows(root_pid: int) -> int:
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    psapi = ctypes.WinDLL("psapi", use_last_error=True)

    class PROCESSENTRY32W(ctypes.Structure):
        _fields_ = [
            ("dwSize", wintypes.DWORD),
            ("cntUsage", wintypes.DWORD),
            ("th32ProcessID", wintypes.DWORD),
            ("th32DefaultHeapID", ctypes.c_size_t),
            ("th32ModuleID", wintypes.DWORD),
            ("cntThreads", wintypes.DWORD),
            ("th32ParentProcessID", wintypes.DWORD),
            ("pcPriClassBase", ctypes.c_long),
            ("dwFlags", wintypes.DWORD),
            ("szExeFile", wintypes.WCHAR * 260),
        ]

    class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("cb", wintypes.DWORD),
            ("PageFaultCount", wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    children: dict[int, list[int]] = {}
    snap = kernel32.CreateToolhelp32Snapshot(0x00000002, 0)
    invalid_handle = ctypes.c_void_p(-1).value
    if snap != invalid_handle and snap is not None:
        try:
            entry = PROCESSENTRY32W()
            entry.dwSize = ctypes.sizeof(PROCESSENTRY32W)
            ok = kernel32.Process32FirstW(snap, ctypes.byref(entry))
            while ok:
                children.setdefault(int(entry.th32ParentProcessID), []).append(int(entry.th32ProcessID))
                ok = kernel32.Process32NextW(snap, ctypes.byref(entry))
        finally:
            kernel32.CloseHandle(snap)

    tree: set[int] = set()
    q = deque([int(root_pid)])
    while q:
        cur = q.popleft()
        if cur in tree:
            continue
        tree.add(cur)
        q.extend(children.get(cur, ()))

    total_bytes = 0
    for pid in tree:
        handle = kernel32.OpenProcess(0x1000 | 0x0010, False, pid)
        if not handle:
            continue
        try:
            pmc = PROCESS_MEMORY_COUNTERS()
            pmc.cb = ctypes.sizeof(PROCESS_MEMORY_COUNTERS)
            if psapi.GetProcessMemoryInfo(handle, ctypes.byref(pmc), pmc.cb):
                total_bytes += int(pmc.WorkingSetSize)
        finally:
            kernel32.CloseHandle(handle)
    return total_bytes


def sample_process_tree_rss_mb(root_pid: int) -> float:
    """Measure current resident set size (MB) of `root_pid` and all recursive descendants."""
    try:
        if _HAS_PSUTIL:
            b = _sample_tree_rss_bytes_psutil(root_pid)
        elif sys.platform == "win32":
            b = _sample_tree_rss_bytes_windows(root_pid)
        elif sys.platform.startswith("linux"):
            b = _sample_tree_rss_bytes_linux(root_pid)
        else:
            b = 0
        return float(b) / (1024.0 * 1024.0)
    except Exception:  # noqa: BLE001
        return 0.0


def sample_spill_dir_mb(spill_root: Path, engine: str) -> float:
    """Measure current temporary disk spill (MB) under `spill_root` for DuckDB or Spark.

    - `duckdb`: sums all files under `spill_root` (DuckDB writes `.tmp`/`.block` files into
      `temp_directory` only when spilling out of its memory buffer).
    - `spark`: sums `DiskBlockManager` external sort/aggregation spill blocks (`temp_local_*`
      and `temp_shuffle_*`), excluding normal committed `shuffle_*.data`/`.index` files.
    """
    if engine not in ("duckdb", "spark"):
        return 0.0
    root = Path(spill_root)
    if not root.is_dir():
        return 0.0
    total_bytes = 0
    try:
        for dirpath, _dirnames, filenames in os.walk(root):
            for fname in filenames:
                if engine == "spark" and not (
                    fname.startswith("temp_local_") or fname.startswith("temp_shuffle_")
                ):
                    continue
                try:
                    total_bytes += int(os.stat(os.path.join(dirpath, fname)).st_size)
                except OSError:
                    continue
    except OSError:
        return 0.0
    return float(total_bytes) / (1024.0 * 1024.0)


def _parse_worker_stdout_fallback(stdout: str | None) -> dict[str, Any] | None:
    parsed: dict[str, Any] | None = None
    for line in (stdout or "").splitlines():
        idx = line.find(RESULT_PREFIX)
        if idx >= 0:
            try:
                loaded = json.loads(line[idx + len(RESULT_PREFIX) :])
                if isinstance(loaded, dict):
                    parsed = loaded
            except json.JSONDecodeError:
                continue
    return parsed


def _run_isolated_worker_cell(
    *,
    engine: str,
    workload: str,
    fraction: float,
    cores: int,
    memory_limit_gb: int,
    warmup_runs: int,
    timed_runs: int,
    timeout_seconds: int,
    inputs_json_path: Path,
    mode: str,
) -> dict[str, Any]:
    env = dict(os.environ)
    src_path = str(Path(__file__).resolve().parents[2])
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{src_path}{os.pathsep}{existing_pp}" if existing_pp else src_path

    worker_tmp_base = (os.environ.get("TMPDIR") or os.environ.get("SPARK_LOCAL_DIRS") or "").strip()
    first_worker_base = worker_tmp_base.split(",")[0].strip() if worker_tmp_base else ""
    cell_tmp_parent = Path(first_worker_base) if first_worker_base else (inputs_json_path.parent / ".worker_tmp")
    cell_tmp_parent.mkdir(parents=True, exist_ok=True)
    cell_tmp_dir = Path(tempfile.mkdtemp(prefix="ie212_cell_", dir=str(cell_tmp_parent)))
    spill_root = cell_tmp_dir / "spill"
    spill_root.mkdir(parents=True, exist_ok=True)
    result_json_path = cell_tmp_dir / "result.json"

    env["IE212_BENCH_WORKER_TMP"] = str(cell_tmp_dir)
    env["IE212_BENCH_SPILL_DIR"] = str(spill_root)
    env["SPARK_LOCAL_DIRS"] = str(spill_root / "spark_local")

    cmd = [
        sys.executable,
        "-m",
        "ie212.benchmarks.worker",
        "--engine",
        engine,
        "--workload",
        workload,
        "--inputs-json",
        str(inputs_json_path),
        "--cores",
        str(cores),
        "--memory-limit-gb",
        str(memory_limit_gb),
        "--warmup-runs",
        str(warmup_runs),
        "--timed-runs",
        str(timed_runs),
        "--result-json",
        str(result_json_path),
    ]

    parsed: dict[str, Any] | None = None
    peak_rss_mb = 0.0
    peak_spill_mb = 0.0
    oom_killed = False
    timed_out = False
    stdout = ""
    stderr = ""
    returncode: int | None = None

    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        peak_rss_mb = sample_process_tree_rss_mb(proc.pid)
        peak_spill_mb = sample_spill_dir_mb(spill_root, engine)
        rss_cap_mb = (
            float(memory_limit_gb) * 1024.0 * 1.15
            if engine == "pandas" and int(memory_limit_gb) >= 1
            else None
        )
        stop_evt = threading.Event()

        def _poll_rss() -> None:
            nonlocal peak_rss_mb, peak_spill_mb, oom_killed
            while not stop_evt.is_set() and proc.poll() is None:
                rss = sample_process_tree_rss_mb(proc.pid)
                if rss > peak_rss_mb:
                    peak_rss_mb = rss
                spill = sample_spill_dir_mb(spill_root, engine)
                if spill > peak_spill_mb:
                    peak_spill_mb = spill
                if rss_cap_mb is not None and rss > rss_cap_mb:
                    oom_killed = True
                    try:
                        proc.kill()
                    except OSError:
                        pass
                    break
                stop_evt.wait(0.025)

        poller = threading.Thread(target=_poll_rss, daemon=True)
        poller.start()

        try:
            stdout, stderr = proc.communicate(timeout=max(5, int(timeout_seconds)))
        except subprocess.TimeoutExpired:
            timed_out = True
            proc.kill()
            stdout, stderr = proc.communicate()
        finally:
            stop_evt.set()
            poller.join(timeout=1.0)

        returncode = proc.returncode
        final_spill = sample_spill_dir_mb(spill_root, engine)
        if final_spill > peak_spill_mb:
            peak_spill_mb = final_spill

        if result_json_path.is_file():
            try:
                raw_json = result_json_path.read_text(encoding="utf-8").strip()
                if raw_json:
                    loaded = json.loads(raw_json)
                    if isinstance(loaded, dict):
                        parsed = loaded
            except (OSError, json.JSONDecodeError):
                parsed = None
    finally:
        shutil.rmtree(cell_tmp_dir, ignore_errors=True)

    base = {
        "mode": mode,
        "engine": engine,
        "workload": workload,
        "fraction": float(fraction),
        "cores": int(cores),
        "memory_limit_gb": int(memory_limit_gb),
        "peak_rss_mb": float(peak_rss_mb),
    }

    if oom_killed:
        return {
            **base,
            "status": "oom",
            "spill_mb": "NA",
            "reason": f"Exceeded Pandas RSS budget ({peak_rss_mb:.1f} MB > {rss_cap_mb:.1f} MB)",
        }

    if timed_out:
        return {**base, "status": "timeout", "spill_mb": "NA", "reason": f"Exceeded {timeout_seconds}s"}

    if parsed is None:
        parsed = _parse_worker_stdout_fallback(stdout)

    if parsed is None:
        return {
            **base,
            "status": "oom_or_failed",
            "spill_mb": "NA",
            "returncode": returncode,
            "reason": (stderr or stdout or "worker produced no structured result")[-300:],
        }

    if parsed.get("status") == "failed":
        err_msg = str(parsed.get("error") or (stderr or stdout or "worker execution failed")[-300:])
        return {
            **base,
            "status": "oom_or_failed",
            "spill_mb": "NA",
            "returncode": returncode,
            "reason": err_msg[-300:],
        }

    spill_out: float | str = (
        round(float(peak_spill_mb), 2)
        if engine in ("duckdb", "spark") and parsed.get("status") == "ok"
        else "NA"
    )
    return {
        **base,
        **parsed,
        "spill_mb": spill_out,
        "peak_rss_mb": float(peak_rss_mb),
    }


def _format_spill_csv(val: Any) -> str:
    if val is None or val == "" or str(val).upper() == "NA":
        return "NA"
    try:
        return f"{float(val):.2f}"
    except (TypeError, ValueError):
        return str(val)


def _format_spill_tex(val: Any) -> str:
    if val is None or val == "" or str(val).upper() == "NA":
        return _tex_escape("NA")
    try:
        return f"{float(val):.1f}"
    except (TypeError, ValueError):
        return _tex_escape(val)


def _save_fig(fig: Figure, path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    canvas = FigureCanvasAgg(fig)
    canvas.draw()
    fig.savefig(path, dpi=150, bbox_inches="tight")
    return str(path)


def _tex_escape(text: Any) -> str:
    return str(text).replace("_", r"\_").replace("%", r"\%")


def _render_rq3_figures(
    *,
    size_results: Sequence[Mapping[str, Any]],
    core_results: Sequence[Mapping[str, Any]],
    workloads: Sequence[str],
    cs_workloads: Sequence[str],
    fig_root: Path,
    scope_note: str,
) -> tuple[str, str, str]:
    """Render per-workload RQ3 latency, peak RSS (including OOM/timeout markers), and core-scaling plots."""
    colors = {"duckdb": "#1B365D", "pandas": "#C85A17", "spark": "#2E7D32"}
    fail_statuses = {"oom", "oom_or_failed", "timeout"}

    wl_order = [w for w in workloads if any(r["workload"] == w for r in size_results)] or list(workloads)
    n_wl = max(1, len(wl_order))

    # 1. Latency by fraction (one subplot per workload to prevent cross-workload survivorship bias)
    fig_lat = Figure(figsize=(max(6.5, 4.4 * n_wl), 4.2))
    for idx, wl in enumerate(wl_order):
        ax = fig_lat.add_subplot(1, n_wl, idx + 1)
        wl_ok = [r for r in size_results if r["workload"] == wl and r["status"] == "ok"]
        wl_fail = [r for r in size_results if r["workload"] == wl and r["status"] in fail_statuses]
        if wl_ok:
            for eng in sorted({r["engine"] for r in wl_ok}):
                pts = sorted(
                    ((float(r["fraction"]), float(r["t_exec_median_sec"])) for r in wl_ok if r["engine"] == eng),
                    key=lambda kv: kv[0],
                )
                ax.plot(
                    [p[0] for p in pts],
                    [p[1] for p in pts],
                    marker="o",
                    linewidth=2.0,
                    color=colors.get(eng, "#333333"),
                    label=eng,
                )
            ax.legend(loc="best", fontsize=8)
        else:
            ax.text(0.5, 0.5, "No completed runs", ha="center", va="center", transform=ax.transAxes, fontsize=9)
        if wl_fail:
            fail_summary = "; ".join(f"{r['engine']}@{float(r['fraction']):.2g}:{r['status']}" for r in wl_fail[:4])
            ax.text(
                0.03,
                0.96,
                f"Incomplete: {fail_summary}",
                transform=ax.transAxes,
                va="top",
                fontsize=7.5,
                color="#B71C1C",
            )
        ax.set_title(wl, fontsize=9)
        ax.set_xlabel("Dataset Fraction")
        if idx == 0:
            ax.set_ylabel("Median Execution Latency (s)")
        ax.grid(True, linestyle="--", alpha=0.4)
    fig_lat.suptitle(f"RQ3 Warm Execution Time by Workload & Fraction ({scope_note})", fontsize=10.5)
    p_lat = _save_fig(fig_lat, fig_root / "rq3_latency_by_fraction.png")

    # 2. Peak RSS by fraction (one subplot per workload; plot failed/OOM RSS with 'x' markers)
    fig_rss = Figure(figsize=(max(6.5, 4.4 * n_wl), 4.2))
    for idx, wl in enumerate(wl_order):
        ax = fig_rss.add_subplot(1, n_wl, idx + 1)
        wl_ok = [r for r in size_results if r["workload"] == wl and r["status"] == "ok"]
        wl_fail = [r for r in size_results if r["workload"] == wl and r["status"] in fail_statuses]
        plotted = False
        for eng in sorted({r["engine"] for r in (*wl_ok, *wl_fail)}):
            pts = sorted(
                ((float(r["fraction"]), float(r["peak_rss_mb"])) for r in wl_ok if r["engine"] == eng),
                key=lambda kv: kv[0],
            )
            if pts:
                ax.plot(
                    [p[0] for p in pts],
                    [p[1] for p in pts],
                    marker="s",
                    linewidth=2.0,
                    color=colors.get(eng, "#333333"),
                    label=eng,
                )
                plotted = True
            fpts = sorted(
                ((float(r["fraction"]), float(r["peak_rss_mb"]), str(r["status"])) for r in wl_fail if r["engine"] == eng),
                key=lambda kv: kv[0],
            )
            if fpts:
                seen_labels: set[str] = set()
                for fx, fy, fst in fpts:
                    lbl = f"{eng} ({fst})"
                    ax.plot(
                        [fx],
                        [fy],
                        marker="x",
                        markersize=8,
                        markeredgewidth=2.0,
                        linestyle="None",
                        color=colors.get(eng, "#B71C1C"),
                        label=lbl if lbl not in seen_labels else None,
                    )
                    seen_labels.add(lbl)
                plotted = True
        if plotted:
            ax.legend(loc="best", fontsize=8)
        else:
            ax.text(0.5, 0.5, "No RSS measurements", ha="center", va="center", transform=ax.transAxes, fontsize=9)
        ax.set_title(wl, fontsize=9)
        ax.set_xlabel("Dataset Fraction")
        if idx == 0:
            ax.set_ylabel("Peak Tree RSS (MB)")
        ax.grid(True, linestyle="--", alpha=0.4)
    fig_rss.suptitle(f"RQ3 Subprocess Peak RSS by Workload & Fraction ({scope_note})", fontsize=10.5)
    p_rss = _save_fig(fig_rss, fig_root / "rq3_peak_rss_by_fraction.png")

    # 3. Core scaling speedup (one subplot per core-scaling workload)
    cs_order = [w for w in cs_workloads if any(r["workload"] == w for r in core_results)] or list(cs_workloads)
    n_cs = max(1, len(cs_order))
    fig_cs = Figure(figsize=(max(6.5, 4.4 * n_cs), 4.2))
    for idx, wl in enumerate(cs_order):
        ax = fig_cs.add_subplot(1, n_cs, idx + 1)
        ok_core = [
            r
            for r in core_results
            if r["workload"] == wl and r["status"] == "ok" and r.get("speedup_vs_min_cores") is not None
        ]
        if ok_core:
            for eng in sorted({r["engine"] for r in ok_core}):
                pts = sorted(
                    ((int(r["cores"]), float(r["speedup_vs_min_cores"])) for r in ok_core if r["engine"] == eng),
                    key=lambda kv: kv[0],
                )
                ax.plot(
                    [p[0] for p in pts],
                    [p[1] for p in pts],
                    marker="^",
                    linewidth=2.0,
                    color=colors.get(eng, "#333333"),
                    label=eng,
                )
            ax.legend(loc="best", fontsize=8)
        else:
            ax.text(0.5, 0.5, "No scaling measurements", ha="center", va="center", transform=ax.transAxes, fontsize=9)
        ax.set_title(wl, fontsize=9)
        ax.set_xlabel("Allocated Worker Cores")
        if idx == 0:
            ax.set_ylabel("Speedup Ratio")
        ax.grid(True, linestyle="--", alpha=0.4)
    fig_cs.suptitle(f"RQ3 Core-Scaling Speedup vs Baseline Core ({scope_note})", fontsize=10.5)
    p_cs = _save_fig(fig_cs, fig_root / "rq3_core_scaling_speedup.png")

    return p_lat, p_rss, p_cs


def run_benchmark_suite(
    *,
    silver_dir: str | Path,
    benchmarks_cfg: Mapping[str, Any],
    output_dir: str | Path,
    tables_dir: str | Path,
    figures_dir: str | Path,
    gold_dir: str | Path | None = None,
    bronze_dir: str | Path | None = None,
    engines_override: Sequence[str] | None = None,
    fractions_override: Sequence[float] | None = None,
    cores_override: int | None = None,
    memory_limit_gb_override: int | None = None,
    scaling_cores_override: Sequence[int] | None = None,
    warmup_runs_override: int | None = None,
    timed_runs_override: int | None = None,
    timeout_seconds_override: int | None = None,
    workloads_override: Sequence[str] | None = None,
    scope_note: str = "synthetic_or_sample_validation",
) -> dict[str, Any]:
    """Execute full RQ3 isolated engine benchmark, equivalence audit, scaling & exports."""
    out_root = Path(output_dir)
    tab_root = Path(tables_dir)
    fig_root = Path(figures_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    tab_root.mkdir(parents=True, exist_ok=True)
    fig_root.mkdir(parents=True, exist_ok=True)

    inputs = discover_benchmark_inputs(
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        bronze_dir=bronze_dir,
    )

    eng_cfg = benchmarks_cfg.get("engines", {})
    active_engines = (
        [str(e) for e in engines_override]
        if engines_override
        else [name for name, cfg in eng_cfg.items() if bool(cfg.get("enabled", True))]
    )
    wl_cfg = benchmarks_cfg.get("workloads", {})
    workloads = (
        [canonical_workload_name(w) for w in workloads_override]
        if workloads_override
        else [canonical_workload_name(w) for w in wl_cfg.keys()]
    )
    fractions = (
        [float(f) for f in fractions_override]
        if fractions_override
        else [float(f) for f in benchmarks_cfg.get("scales", [0.1, 0.25, 0.5, 1.0])]
    )

    exec_policy = benchmarks_cfg.get("execution_policy", {})
    fixed_cores = int(cores_override if cores_override is not None else exec_policy.get("fixed_cpu_limit", 4))
    mem_gb = int(
        memory_limit_gb_override
        if memory_limit_gb_override is not None
        else exec_policy.get("fixed_memory_limit_gb", 6)
    )
    warmup_runs = int(warmup_runs_override if warmup_runs_override is not None else exec_policy.get("warmup_runs", 1))
    timed_runs = int(timed_runs_override if timed_runs_override is not None else benchmarks_cfg.get("repetitions", 3))
    timeout_sec = int(
        timeout_seconds_override if timeout_seconds_override is not None else exec_policy.get("timeout_seconds", 7200)
    )

    eq_cfg = benchmarks_cfg.get("equivalence", {})
    rtol = float(eq_cfg.get("numeric_rtol", 1e-6))
    atol = float(eq_cfg.get("numeric_atol", 1e-6))

    host_cpus = os.cpu_count() or 2
    fixed_cores = max(1, min(fixed_cores, host_cpus))

    subsets_dir = out_root / "_subsets_tmp"
    if subsets_dir.exists():
        shutil.rmtree(subsets_dir, ignore_errors=True)

    try:
        subset_inputs = materialize_nested_subsets(
            inputs,
            subsets_dir=subsets_dir,
            fractions=fractions,
            memory_limit_gb=mem_gb,
        )
        # Write per-fraction input JSON manifests
        manifest_paths: dict[float, Path] = {}
        for frac, fmap in subset_inputs.items():
            mp = subsets_dir / f"inputs_{int(round(frac * 1000)):04d}.json"
            mp.parent.mkdir(parents=True, exist_ok=True)
            mp.write_text(json.dumps(fmap), encoding="utf-8")
            manifest_paths[frac] = mp

        def _has_inputs(w: str, fmap: Mapping[str, Sequence[str]]) -> bool:
            if w == "aggregate_metrics":
                return bool(fmap.get("ms_rt_qps"))
            if w == "aggregate_edges":
                return bool(fmap.get("calls_canonical"))
            if w == "join_metrics_resources_host":
                return bool(fmap.get("ms_rt_qps") and fmap.get("ms_resource") and fmap.get("node"))
            return False

        # 1. Size-scaling benchmark matrix
        size_results: list[dict[str, Any]] = []
        for frac in sorted(subset_inputs.keys()):
            fmap = subset_inputs[frac]
            mp = manifest_paths[frac]
            for wl in workloads:
                if not _has_inputs(wl, fmap):
                    continue
                for eng in active_engines:
                    eff_cores = 1 if eng == "pandas" else fixed_cores
                    res = _run_isolated_worker_cell(
                        engine=eng,
                        workload=wl,
                        fraction=frac,
                        cores=eff_cores,
                        memory_limit_gb=mem_gb,
                        warmup_runs=warmup_runs,
                        timed_runs=timed_runs,
                        timeout_seconds=timeout_sec,
                        inputs_json_path=mp,
                        mode="size_scaling",
                    )
                    size_results.append(res)

        # 2. Equivalence verification across active ok engines per (workload, fraction)
        equivalence_checks: list[dict[str, Any]] = []
        all_equiv_ok = True
        for frac in sorted(subset_inputs.keys()):
            for wl in workloads:
                ok_cells = [
                    r
                    for r in size_results
                    if r["workload"] == wl and abs(r["fraction"] - frac) < 1e-6 and r["status"] == "ok"
                ]
                if len(ok_cells) < 2:
                    if ok_cells:
                        equivalence_checks.append(
                            {
                                "workload": wl,
                                "fraction": frac,
                                "engines_compared": [r["engine"] for r in ok_cells],
                                "passed": True,
                                "note": "Single active non-skipped engine on this host.",
                            }
                        )
                    continue
                ref = next((r for r in ok_cells if r["engine"] == "duckdb"), ok_cells[0])
                mismatches: list[str] = []
                for cand in ok_cells:
                    if cand["engine"] == ref["engine"]:
                        continue
                    if int(cand["row_count"]) != int(ref["row_count"]):
                        mismatches.append(
                            f"{cand['engine']} row_count={cand['row_count']} != {ref['engine']} {ref['row_count']}"
                        )
                    if not math.isclose(float(cand["checksum"]), float(ref["checksum"]), rel_tol=rtol, abs_tol=atol):
                        mismatches.append(
                            f"{cand['engine']} checksum={cand['checksum']:.6g} != {ref['engine']} {ref['checksum']:.6g}"
                        )
                    if not math.isclose(
                        float(cand["secondary_checksum"]),
                        float(ref["secondary_checksum"]),
                        rel_tol=rtol,
                        abs_tol=atol,
                    ):
                        mismatches.append(
                            f"{cand['engine']} sec_checksum={cand['secondary_checksum']:.6g} != {ref['engine']} {ref['secondary_checksum']:.6g}"
                        )
                passed = len(mismatches) == 0
                if not passed:
                    all_equiv_ok = False
                equivalence_checks.append(
                    {
                        "workload": wl,
                        "fraction": frac,
                        "reference_engine": ref["engine"],
                        "engines_compared": [r["engine"] for r in ok_cells],
                        "passed": passed,
                        "mismatches": mismatches,
                    }
                )

        # 3. Core scaling sweep on max fraction (DuckDB & Spark only)
        cs_cfg = benchmarks_cfg.get("core_scaling", {})
        raw_cores = (
            [int(c) for c in scaling_cores_override]
            if scaling_cores_override is not None
            else [int(c) for c in cs_cfg.get("cores", [1, 2, 4])]
        )
        respect_limit = bool(cs_cfg.get("respect_physical_host_core_limit", True))
        scaling_cores = sorted({c for c in raw_cores if 1 <= c and (not respect_limit or c <= host_cpus)})
        if not scaling_cores:
            scaling_cores = [1]
        cs_engines = [
            str(e) for e in cs_cfg.get("engines", ["duckdb", "spark"]) if e in active_engines and e != "pandas"
        ]
        cs_workloads = [
            canonical_workload_name(w)
            for w in cs_cfg.get("workloads", ["join_metrics_resources_host", "aggregate_edges"])
            if w in workloads
        ]
        max_frac = max(subset_inputs.keys()) if subset_inputs else 1.0

        core_results: list[dict[str, Any]] = []
        if max_frac in subset_inputs:
            fmap_max = subset_inputs[max_frac]
            mp_max = manifest_paths[max_frac]
            for wl in cs_workloads:
                if not _has_inputs(wl, fmap_max):
                    continue
                for eng in cs_engines:
                    base_1c: float | None = None
                    for c in scaling_cores:
                        res = _run_isolated_worker_cell(
                            engine=eng,
                            workload=wl,
                            fraction=max_frac,
                            cores=c,
                            memory_limit_gb=mem_gb,
                            warmup_runs=warmup_runs,
                            timed_runs=timed_runs,
                            timeout_seconds=timeout_sec,
                            inputs_json_path=mp_max,
                            mode="core_scaling",
                        )
                        if res["status"] == "ok":
                            t_m = float(res["t_exec_median_sec"])
                            if c == scaling_cores[0]:
                                base_1c = t_m
                            res["speedup_vs_min_cores"] = (
                                (base_1c / t_m)
                                if (base_1c is not None and t_m > 0.0)
                                else (1.0 if (c == scaling_cores[0] and base_1c is not None) else None)
                            )
                        else:
                            res["speedup_vs_min_cores"] = None
                        core_results.append(res)

        all_rows = size_results + core_results

        # Export CSV & TeX
        raw_csv = tab_root / "rq3_benchmark_raw.csv"
        with raw_csv.open("w", encoding="utf-8", newline="") as fh:
            wtr = csv.writer(fh)
            wtr.writerow(
                [
                    "mode",
                    "engine",
                    "workload",
                    "fraction",
                    "cores",
                    "status",
                    "run_index",
                    "duration_sec",
                    "t_init_sec",
                    "peak_rss_mb",
                    "spill_mb",
                    "row_count",
                    "checksum",
                    "scope_note",
                ]
            )
            for r in all_rows:
                runs = r.get("run_durations_sec") or [None]
                spill_csv = _format_spill_csv(r.get("spill_mb", "NA"))
                for idx, d in enumerate(runs):
                    wtr.writerow(
                        [
                            r["mode"],
                            r["engine"],
                            r["workload"],
                            r["fraction"],
                            r["cores"],
                            r["status"],
                            idx,
                            f"{float(d):.6f}" if d is not None else "",
                            f"{float(r['t_init_sec']):.6f}" if "t_init_sec" in r else "",
                            f"{float(r['peak_rss_mb']):.2f}",
                            spill_csv,
                            r.get("row_count", ""),
                            r.get("checksum", ""),
                            scope_note,
                        ]
                    )

        sum_csv = tab_root / "rq3_benchmark_summary.csv"
        with sum_csv.open("w", encoding="utf-8", newline="") as fh:
            wtr = csv.writer(fh)
            wtr.writerow(
                [
                    "mode",
                    "engine",
                    "workload",
                    "fraction",
                    "cores",
                    "status",
                    "t_init_sec",
                    "t_exec_median_sec",
                    "t_exec_iqr_sec",
                    "peak_rss_mb",
                    "spill_mb",
                    "row_count",
                    "speedup",
                    "scope_note",
                ]
            )
            for r in all_rows:
                wtr.writerow(
                    [
                        r["mode"],
                        r["engine"],
                        r["workload"],
                        r["fraction"],
                        r["cores"],
                        r["status"],
                        f"{float(r['t_init_sec']):.4f}" if "t_init_sec" in r else "",
                        f"{float(r['t_exec_median_sec']):.4f}" if "t_exec_median_sec" in r else "",
                        f"{float(r['t_exec_iqr_sec']):.4f}" if "t_exec_iqr_sec" in r else "",
                        f"{float(r['peak_rss_mb']):.2f}",
                        _format_spill_csv(r.get("spill_mb", "NA")),
                        r.get("row_count", ""),
                        f"{float(r['speedup_vs_min_cores']):.3f}"
                        if r.get("speedup_vs_min_cores") is not None
                        else "",
                        scope_note,
                    ]
                )

        sum_tex = tab_root / "rq3_benchmark_summary.tex"
        tex_lines = [
            f"% RQ3 engine comparison summary ({scope_note})",
            r"\begin{tabular}{llrrrrrll}",
            r"\hline",
            r"Engine & Workload & Fraction & Cores & $t_{\text{init}}$ (s) & $t_{\text{exec}}$ (s) & Peak RSS (MB) & Spill & Status \\",
            r"\hline",
        ]
        for r in size_results:
            ti = f"{float(r['t_init_sec']):.3f}" if "t_init_sec" in r else "--"
            te = f"{float(r['t_exec_median_sec']):.3f}" if "t_exec_median_sec" in r else "--"
            spill = _format_spill_tex(r.get("spill_mb", "NA"))
            tex_lines.append(
                f"{_tex_escape(r['engine'])} & {_tex_escape(r['workload'])} & "
                f"{float(r['fraction']):.2f} & {int(r['cores'])} & {ti} & {te} & "
                f"{float(r['peak_rss_mb']):.1f} & {spill} & {_tex_escape(r['status'])} \\\\"
            )
        tex_lines.extend([r"\hline", r"\end{tabular}", ""])
        sum_tex.write_text("\n".join(tex_lines), encoding="utf-8", newline="\n")

        equiv_path = out_root / "rq3_equivalence_check.json"
        equiv_path.write_text(json.dumps(equivalence_checks, indent=2), encoding="utf-8")

        p_lat, p_rss, p_cs = _render_rq3_figures(
            size_results=size_results,
            core_results=core_results,
            workloads=workloads,
            cs_workloads=cs_workloads,
            fig_root=fig_root,
            scope_note=scope_note,
        )

        summary = {
            "stage": "benchmark",
            "status": "completed" if all_equiv_ok else "equivalence_mismatch",
            "scope_note": scope_note,
            "host_logical_cpus": host_cpus,
            "equivalence_all_passed": all_equiv_ok,
            "equivalence_checks": equivalence_checks,
            "size_scaling_results": size_results,
            "core_scaling_results": core_results,
            "artifacts": {
                "raw_csv": str(raw_csv),
                "summary_csv": str(sum_csv),
                "summary_tex": str(sum_tex),
                "equivalence_json": str(equiv_path),
                "fig_latency": p_lat,
                "fig_peak_rss": p_rss,
                "fig_core_scaling": p_cs,
            },
        }
        (out_root / "rq3_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        shutil.rmtree(subsets_dir, ignore_errors=True)
