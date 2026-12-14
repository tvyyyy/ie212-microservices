"""Subprocess-isolated RQ3 benchmark runner with cross-platform RSS/spill polling & equivalence verification."""

from __future__ import annotations

from collections import deque
from contextlib import ExitStack, suppress
import csv
import ctypes
from ctypes import wintypes
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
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
    return _directory_bytes(spill_root, spark_temp_only=engine == "spark") / 1024**2


def _directory_bytes(root: Path, *, spark_temp_only: bool = False) -> int:
    if not root.is_dir():
        return 0
    total_bytes = 0
    try:
        for dirpath, _dirnames, filenames in os.walk(root):
            for fname in filenames:
                if spark_temp_only and not (
                    fname.startswith("temp_local_") or fname.startswith("temp_shuffle_")
                ):
                    continue
                try:
                    total_bytes += int(os.stat(os.path.join(dirpath, fname)).st_size)
                except OSError:
                    continue
    except OSError:
        return 0
    return total_bytes


def detect_storage_backend(path: Path, mounts_file: Path = Path("/proc/mounts")) -> str:
    """Classify the deepest mount containing the spill directory."""
    if not sys.platform.startswith("linux"):
        return "unknown"
    try:
        target = path.resolve().as_posix()
        mounts = mounts_file.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return "unknown"
    best = ""
    fs = ""
    for line in mounts.splitlines():
        fields = line.split()
        if len(fields) < 3:
            continue
        mount = fields[1].replace(r"\040", " ").replace(r"\011", "\t")
        mount = mount.replace(r"\012", "\n").replace(r"\134", "\\")
        if len(mount) >= len(best) and (target == mount or target.startswith(mount.rstrip("/") + "/")):
            best, fs = mount, fields[2]
    if fs in {"ext4", "ext3", "ext2", "xfs", "btrfs", "overlay", "tmpfs"}:
        return "container_linux_filesystem"
    if fs in {"9p", "drvfs", "fuse", "fuseblk", "virtiofs", "cifs", "smb3"}:
        return "host_bind_mount_drvfs"
    return f"other:{fs}" if fs else "unknown"


_HOTSPOT_FATAL = re.compile(
    r"^[ \t]*(?:#[ \t]*(A fatal error has been detected\b|(?:SIGSEGV|SIGBUS)(?=\s|$))"
    r"|#?[ \t]*(An error report file with more information is saved as:))",
    re.MULTILINE,
)


def _collect_jvm_markers(text: str, hits: dict[str, str]) -> None:
    for line in text.splitlines():
        match = _HOTSPOT_FATAL.match(line)
        if match:
            hits.setdefault(match.group(1) or match.group(2), line.strip()[:220])
        elif "hs_err_pid" in line and "-XX:ErrorFile=" not in line and "JAVA_TOOL_OPTIONS" not in line:
            report = re.search(r"\bhs_err_pid\d+\b", line)
            if report:
                start = max(0, report.start() - 40)
                hits.setdefault("hs_err_pid", line[start:start + 220].strip())


def _extract_fatal_jvm_banner(
    stdout: str, stderr: str, *, markers: dict[str, str] | None = None, success: bool = False
) -> str:
    hits = dict(markers or {})
    _collect_jvm_markers(stdout, hits)
    _collect_jvm_markers(stderr, hits)
    if success and hits.keys() <= {"hs_err_pid"}:
        return ""
    return "\n".join(dict.fromkeys(hits.values()))


def _start_worker(cmd, *, stack: ExitStack, **kwargs) -> subprocess.Popen:
    if os.name == "posix":
        return subprocess.Popen(cmd, **kwargs)

    # Assign before any worker code can spawn descendants. Popen closes the thread handle.
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    job = wintypes.HANDLE(kernel.CreateJobObjectW(None, None))
    if not job:
        raise ctypes.WinError(ctypes.get_last_error())
    stack.callback(kernel.CloseHandle, job)
    proc = subprocess.Popen(cmd, creationflags=0x00000004, **kwargs)  # CREATE_SUSPENDED
    try:
        handle = wintypes.HANDLE(int(proc._handle))
        if not kernel.AssignProcessToJobObject(job, handle):
            raise ctypes.WinError(ctypes.get_last_error())
        proc._worker_job = job
        status = ctypes.windll.ntdll.NtResumeProcess(handle)
        if status:
            raise OSError(f"NtResumeProcess failed: {status:#x}")
    except BaseException:
        proc.kill()
        proc.wait()
        raise
    return proc


def _job_pids(job) -> list[int]:
    # JobObjectBasicProcessIdList starts with two DWORD counts, then ULONG_PTR IDs.
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    capacity = 16
    while True:
        buffer = ctypes.create_string_buffer(8 + capacity * ctypes.sizeof(ctypes.c_size_t))
        if kernel.QueryInformationJobObject(job, 3, buffer, len(buffer), None):
            count = wintypes.DWORD.from_buffer(buffer, 4).value
            return list((ctypes.c_size_t * count).from_buffer(buffer, 8))
        if ctypes.get_last_error() != 234:  # ERROR_MORE_DATA
            raise ctypes.WinError(ctypes.get_last_error())
        capacity *= 2


def _worker_tree_active(proc: subprocess.Popen) -> bool:
    if os.name == "posix":
        try:
            os.killpg(proc.pid, 0)
        except ProcessLookupError:
            return False
        return True

    return bool(_job_pids(proc._worker_job))


def _terminate_worker_tree(proc: subprocess.Popen) -> None:
    if os.name == "posix":
        with suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGTERM)
            time.sleep(0.5)
            os.killpg(proc.pid, signal.SIGKILL)
    else:
        import _winapi

        # Job accounting can reach zero before the process handles signal exit.
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        with ExitStack() as stack:
            handles = []
            for pid in _job_pids(proc._worker_job):
                try:
                    handle = _winapi.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
                except OSError as exc:
                    if exc.winerror == 87:  # Already gone
                        continue
                    raise
                stack.callback(_winapi.CloseHandle, handle)
                handles.append(handle)
            if not kernel.TerminateJobObject(proc._worker_job, 1):
                raise ctypes.WinError(ctypes.get_last_error())
            deadline = time.monotonic() + 5
            for handle in handles:
                remaining = max(0, int((deadline - time.monotonic()) * 1000))
                if _winapi.WaitForSingleObject(handle, remaining) == _winapi.WAIT_TIMEOUT:
                    raise TimeoutError(f"Worker job {proc.pid} did not exit")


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


def _read_worker_log(
    path: Path, hits: dict[str, str], *, parse_result: bool = False
) -> tuple[str, dict[str, Any] | None]:
    """Retain diagnostics and stdout fallback without loading the entire log."""
    head = tail = ""
    result = None
    with path.open(encoding="utf-8", errors="replace") as stream:
        for line in stream:
            _collect_jvm_markers(line, hits)
            if parse_result and RESULT_PREFIX in line:
                parsed = _parse_worker_stdout_fallback(line)
                if parsed is not None:
                    result = parsed
            if len(head) < 2000:
                take = 2000 - len(head)
                head += line[:take]
                line = line[take:]
            tail = (tail + line[-1000:])[-1000:]
    if tail:
        head += "\n" + tail
    return head, result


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
    stdout_log_path: Path | None = None,
    stderr_log_path: Path | None = None,
    max_spill_dir_gb: float | None = None,
    stop_flag_path: Path | None = None,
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
    stop_reason = ""
    stdout = ""
    stderr = ""
    returncode: int | None = None

    stop_evt = threading.Event()
    pollers = []
    with ExitStack() as logs:
        safe_to_remove = True

        @logs.callback
        def _cleanup() -> None:
            if safe_to_remove:
                shutil.rmtree(cell_tmp_dir, ignore_errors=True)
        storage = detect_storage_backend(spill_root) if engine == "spark" else None
        for path in (stdout_log_path, stderr_log_path):
            if path is not None:
                path.parent.mkdir(parents=True, exist_ok=True)
        peak_spill_mb = sample_spill_dir_mb(spill_root, engine)
        proc = _start_worker(
            cmd,
            stack=logs,
            stdout=logs.enter_context(stdout_log_path.open("wb")) if stdout_log_path else subprocess.PIPE,
            stderr=logs.enter_context(stderr_log_path.open("wb")) if stderr_log_path else subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            start_new_session=os.name == "posix",
            env=env,
        )
        safe_to_remove = False
        terminate_lock = threading.Lock()
        terminated = False
        termination_error = None

        def _terminate_once() -> None:
            nonlocal terminated, termination_error
            with terminate_lock:
                if not terminated:
                    terminated = True
                    try:
                        _terminate_worker_tree(proc)
                    except OSError as exc:
                        termination_error = exc
                        if proc.poll() is None:
                            proc.kill()

        try:
            peak_rss_mb = sample_process_tree_rss_mb(proc.pid)
            rss_cap_mb = (
                float(memory_limit_gb) * 1024.0 * 1.15
                if engine == "pandas" and int(memory_limit_gb) >= 1
                else None
            )

            def _poll_disk() -> None:
                nonlocal peak_spill_mb, stop_reason
                delay = 0.5
                while not stop_evt.wait(delay) and proc.poll() is None:
                    started = time.monotonic()
                    if stop_flag_path is not None and stop_flag_path.exists():
                        stop_reason = f"Stop flag detected: {stop_flag_path}"
                        _terminate_once()
                        return
                    peak_spill_mb = max(peak_spill_mb, sample_spill_dir_mb(spill_root, engine))
                    if max_spill_dir_gb is not None:
                        size = _directory_bytes(cell_tmp_dir)
                        if size > max_spill_dir_gb * 1024**3:
                            stop_reason = f"Cell temp directory exceeded max_spill_dir_gb={max_spill_dir_gb} ({size} bytes)"
                            _terminate_once()
                            return
                    delay = max(0.0, 0.5 - (time.monotonic() - started))

            def _poll_rss() -> None:
                nonlocal peak_rss_mb, oom_killed
                while not stop_evt.is_set() and proc.poll() is None:
                    rss = sample_process_tree_rss_mb(proc.pid)
                    if rss > peak_rss_mb:
                        peak_rss_mb = rss
                    if rss_cap_mb is not None and rss > rss_cap_mb:
                        oom_killed = True
                        _terminate_once()
                        break
                    stop_evt.wait(0.025)

            for target in (_poll_disk, _poll_rss):
                poller = threading.Thread(target=target, daemon=True)
                poller.start()
                pollers.append(poller)

            try:
                stdout, stderr = proc.communicate(timeout=max(5, int(timeout_seconds)))
            except subprocess.TimeoutExpired:
                timed_out = True
                _terminate_once()
                stdout, stderr = proc.communicate(timeout=5)
            returncode = proc.returncode
        except BaseException:
            stop_evt.set()
            _terminate_once()
            proc.wait(timeout=5)
            raise
        finally:
            stop_evt.set()
            for poller in pollers:
                poller.join()
            if not terminated and _worker_tree_active(proc):
                _terminate_once()
            if termination_error:
                raise termination_error
            deadline = time.monotonic() + 5
            while _worker_tree_active(proc):
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Worker tree {proc.pid} still active, retaining {cell_tmp_dir}")
                time.sleep(0.025)
            safe_to_remove = True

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

    hits: dict[str, str] = {}
    if stdout_log_path:
        stdout, fallback = _read_worker_log(stdout_log_path, hits, parse_result=parsed is None)
        if parsed is None:
            parsed = fallback
    elif parsed is None:
        parsed = _parse_worker_stdout_fallback(stdout)
    if stderr_log_path:
        stderr, _ = _read_worker_log(stderr_log_path, hits)

    base = {
        "mode": mode,
        "engine": engine,
        "workload": workload,
        "fraction": float(fraction),
        "cores": int(cores),
        "memory_limit_gb": int(memory_limit_gb),
        "peak_rss_mb": float(peak_rss_mb),
    }

    if storage is not None:
        base["spark_shuffle_storage"] = storage

    # The JVM can crash during cleanup even when the Python worker reports success.
    banner = ""
    if engine == "spark":
        # Only PIPE output has intact lines here. File markers were collected before truncation.
        banner = _extract_fatal_jvm_banner(
            "" if stdout_log_path else stdout or "",
            "" if stderr_log_path else stderr or "",
            markers=hits,
            success=returncode == 0 and (parsed or {}).get("status") == "ok",
        )
    status = "oom_or_failed"
    if oom_killed:
        status = "oom"
        stop_reason = f"Exceeded Pandas RSS budget ({peak_rss_mb:.1f} MB > {rss_cap_mb:.1f} MB)"
    elif timed_out and not stop_reason:
        status = "timeout"
        stop_reason = f"Exceeded {timeout_seconds}s"

    if stop_reason or banner or parsed is None or parsed.get("status") == "failed":
        error = (parsed or {}).get("error")
        if not error and not stop_reason:
            error = stderr or stdout or "worker produced no structured result"
        err_msg = "\n".join(str(part) for part in (stop_reason, banner, error) if part)
        if len(err_msg) > 2000:
            err_msg = err_msg[:997] + "\n...\n" + err_msg[-998:]
        return {
            **base,
            "status": status,
            "spill_mb": "NA",
            "returncode": returncode,
            "reason": err_msg,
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
    return str(text).translate(str.maketrans({
        **{c: "\\" + c for c in "_%&#{}$"},
        "\\": r"\textbackslash{}", "^": r"\textasciicircum{}", "~": r"\textasciitilde{}",
    }))


def export_rq3_core_scaling_tex(
    core_results: Sequence[Mapping[str, Any]], tab_root: Path, scope_note: str
) -> Path:
    return _export_rq3_tex(core_results, tab_root, scope_note, core=True)


def _export_rq3_tex(
    rows: Sequence[Mapping[str, Any]], tab_root: Path, scope_note: str, *, core: bool
) -> Path:
    tab_root.mkdir(parents=True, exist_ok=True)
    path = tab_root / ("rq3_core_scaling_summary.tex" if core else "rq3_benchmark_summary.tex")
    title = "core scaling" if core else "engine comparison"
    header = ["Engine", "Workload", "Cores", r"$t_{\text{init}}$ (s)", r"$t_{\text{exec}}$ (s)", "Peak RSS (MB)", "Spill"]
    if core:
        header.append("Speedup")
    else:
        header.insert(2, "Fraction")
    lines = [
        f"% RQ3 {title} summary ({' '.join(scope_note.splitlines())})",
        r"\begin{tabular}{llrrrrrrl}" if core else r"\begin{tabular}{llrrrrrll}",
        r"\hline", " & ".join(header) + r" & Status \\", r"\hline",
    ]
    for r in rows:
        cells = [_tex_escape(r["engine"]), _tex_escape(r["workload"])]
        if not core:
            cells.append(f"{float(r['fraction']):.2f}")
        cells.append(str(int(r["cores"])))
        for key in ("t_init_sec", "t_exec_median_sec"):
            cells.append(f"{float(r[key]):.3f}" if r.get(key) is not None else "--")
        cells.append(f"{float(r['peak_rss_mb']):.1f}" if r.get("peak_rss_mb") is not None else "--")
        cells.append(_format_spill_tex(r.get("spill_mb")))
        if core:
            speedup = r.get("speedup_vs_min_cores")
            cells.append(f"{float(speedup):.3f}" if speedup is not None else "--")
        lines.append(" & ".join([*cells, _tex_escape(r["status"])]) + r" \\")
    lines.extend([r"\hline", r"\end{tabular}", ""])
    path.write_text("\n".join(lines), encoding="utf-8", newline="\n")
    return path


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
    fig_lat = Figure(figsize=(max(6.5, 4.4 * n_wl), 4.6), layout="constrained")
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
            ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.16), ncol=3, fontsize=8)
        else:
            ax.text(0.5, 0.5, "No completed runs", ha="center", va="center", transform=ax.transAxes, fontsize=9)
        if wl_fail:
            failures: dict[tuple[str, str], list[str]] = {}
            for r in wl_fail:
                failures.setdefault((r["engine"], r["status"]), []).append(f"{float(r['fraction']):g}")
            entries = [f"{eng} ({status}): {', '.join(fracs)}" for (eng, status), fracs in failures.items()]
            note = "Incomplete:\n" + textwrap.fill("; ".join(entries), width=34, max_lines=4)
            low, high = ax.get_ylim()
            ax.set_ylim(low, high + (high - low) * (0.12 + 0.10 * note.count("\n")))
            ax.text(
                0.04, 0.96, note, transform=ax.transAxes, va="top", fontsize=7.5,
                color="#B71C1C", bbox=dict(boxstyle="round,pad=0.3", fc="#FFF5F5", ec="#EF9A9A"),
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

        sum_tex = _export_rq3_tex(size_results, tab_root, scope_note, core=False)
        core_tex = export_rq3_core_scaling_tex(core_results, tab_root, scope_note)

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
                "core_scaling_tex": str(core_tex),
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
