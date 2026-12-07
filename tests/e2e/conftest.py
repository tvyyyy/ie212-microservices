"""Shared opaque-box E2E fixtures, deterministic synthetic builders, and CLI runner.

All generated files, Parquet tables, Markdown reports, figures, and .env overrides
are isolated strictly inside pytest's `tmp_path` so tracked repository artifacts
(`reports/`, `configs/`, `docs/`, `src/`) are never modified.
"""

from __future__ import annotations

import os
import random
import subprocess
import sys
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ie212.config import load_project_configs

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
CONFIGS_DIR = REPO_ROOT / "configs"
DOCS_DIR = REPO_ROOT / "docs"
REPORTS_DIR = REPO_ROOT / "reports"
NONEXISTENT_DOTENV = REPO_ROOT / ".env.e2e.nonexistent"

E2E_SEED = 1217
CADENCE_30S_MS = 30_000
MINUTE_MS = 60_000


class SyntheticLakehouseBuilder:
    """Deterministic seed-1217 lakehouse fixture builder scoped to `tmp_path`."""

    def __init__(self, root: Path, seed: int = E2E_SEED) -> None:
        self.root = root
        self.seed = seed
        self.rng = random.Random(seed)
        self.np_rng = np.random.default_rng(seed)

    def make_ms_call_graph(
        self,
        *,
        n_traces: int = 30,
        n_minutes: int = 30,
        base_ts: int = 0,
        services: Sequence[str] = (
            "gateway",
            "auth",
            "orders",
            "payments",
            "inventory",
            "mysql",
        ),
        include_noise: bool = False,
        seed: int | None = None,
    ) -> list[dict[str, Any]]:
        """Generate raw MSCallGraph rows matching `casper_mscallgraph` 8-column schema."""
        rng = random.Random(self.seed if seed is None else seed)
        rows: list[dict[str, Any]] = []
        s_list = list(services)
        if len(s_list) < 3:
            raise ValueError("Need at least 3 services to build multi-depth call trees.")

        for idx in range(n_traces):
            minute_idx = idx % max(1, n_minutes)
            ts = base_ts + minute_idx * MINUTE_MS + (idx % 50) * 10
            tid = f"trace_{idx:05d}"

            root_um = s_list[0]
            root_dm = s_list[1]
            # Depth 1: root http (two-sided caller + callee within 1000 ms)
            rt_root = float(rng.randint(12, 85))
            rows.append(
                {
                    "traceid": tid,
                    "timestamp": ts,
                    "rpcid": "0",
                    "um": root_um,
                    "rpctype": "http",
                    "dm": root_dm,
                    "interface": f"/{root_dm}/entry",
                    "rt": rt_root,
                }
            )
            rows.append(
                {
                    "traceid": tid,
                    "timestamp": ts + 2,
                    "rpcid": "0",
                    "um": root_um,
                    "rpctype": "http",
                    "dm": root_dm,
                    "interface": f"/{root_dm}/entry",
                    "rt": -(rt_root - 1.0),
                }
            )

            # Depth 2: rpc call from root_dm -> mid_svc
            mid_svc = s_list[2]
            rt_rpc = float(rng.randint(5, 45))
            rows.append(
                {
                    "traceid": tid,
                    "timestamp": ts + 3,
                    "rpcid": "0.1",
                    "um": root_dm,
                    "rpctype": "rpc",
                    "dm": mid_svc,
                    "interface": f"{mid_svc}.handle",
                    "rt": rt_rpc,
                }
            )
            rows.append(
                {
                    "traceid": tid,
                    "timestamp": ts + 5,
                    "rpcid": "0.1",
                    "um": root_dm,
                    "rpctype": "rpc",
                    "dm": mid_svc,
                    "interface": f"{mid_svc}.handle",
                    "rt": -(rt_rpc - 1.0),
                }
            )

            # Depth 3: db or mc or userDefined or mq
            leaf_svc = s_list[min(3 + (idx % max(1, len(s_list) - 3)), len(s_list) - 1)]
            branch_type = ("db", "mc", "userDefined", "mq")[idx % 4]
            if branch_type == "userDefined":
                # Luo 2021: userDefined frequently self-loops IP(S^2)
                rows.append(
                    {
                        "traceid": tid,
                        "timestamp": ts + 7,
                        "rpcid": "0.1.1",
                        "um": mid_svc,
                        "rpctype": "userDefined",
                        "dm": mid_svc,
                        "interface": "local_compute",
                        "rt": float(rng.randint(1, 10)),
                    }
                )
            elif branch_type == "db":
                dm_target = mid_svc if idx % 8 == 1 else leaf_svc
                rows.append(
                    {
                        "traceid": tid,
                        "timestamp": ts + 7,
                        "rpcid": "0.1.1",
                        "um": mid_svc,
                        "rpctype": "db",
                        "dm": dm_target,
                        "interface": "SELECT_orders",
                        "rt": float(rng.randint(2, 20)),
                    }
                )
            elif branch_type == "mc":
                dm_target = mid_svc if idx % 8 == 2 else leaf_svc
                rows.append(
                    {
                        "traceid": tid,
                        "timestamp": ts + 7,
                        "rpcid": "0.1.1",
                        "um": mid_svc,
                        "rpctype": "mc",
                        "dm": dm_target,
                        "interface": "GET_session",
                        "rt": float(rng.randint(0, 6)),
                    }
                )
            else:
                rows.append(
                    {
                        "traceid": tid,
                        "timestamp": ts + 7,
                        "rpcid": "0.1.1",
                        "um": mid_svc,
                        "rpctype": "mq",
                        "dm": leaf_svc,
                        "interface": "topic_events",
                        "rt": float(rng.randint(1, 15)),
                    }
                )

            if idx % 3 == 0 and len(s_list) >= 4:
                # Extra depth-2 sibling branch
                rows.append(
                    {
                        "traceid": tid,
                        "timestamp": ts + 9,
                        "rpcid": "0.2",
                        "um": root_dm,
                        "rpctype": "rpc",
                        "dm": s_list[3],
                        "interface": f"{s_list[3]}.check",
                        "rt": float(rng.randint(2, 18)),
                    }
                )

        if include_noise:
            noise_ts = base_ts + MINUTE_MS
            # 1. Sentinel endpoints ("(?)", "", "NAN")
            rows.extend(
                [
                    {
                        "traceid": "trace_noise_sentinel",
                        "timestamp": noise_ts,
                        "rpcid": "0",
                        "um": "(?)",
                        "rpctype": "http",
                        "dm": s_list[0],
                        "interface": "/health",
                        "rt": 5.0,
                    },
                    {
                        "traceid": "trace_noise_sentinel",
                        "timestamp": noise_ts + 2,
                        "rpcid": "0.1",
                        "um": s_list[0],
                        "rpctype": "rpc",
                        "dm": "NAN",
                        "interface": "unknown",
                        "rt": 3.0,
                    },
                ]
            )
            # 2. Negative mq duration
            rows.append(
                {
                    "traceid": "trace_noise_mq_neg",
                    "timestamp": noise_ts + 10,
                    "rpcid": "0",
                    "um": s_list[0],
                    "rpctype": "mq",
                    "dm": s_list[1],
                    "interface": "mq_pub",
                    "rt": -4.0,
                }
            )
            # 3. Multiplicity > 2 ambiguous group
            for k in range(3):
                rows.append(
                    {
                        "traceid": "trace_noise_ambig",
                        "timestamp": noise_ts + 20 + k,
                        "rpcid": "0",
                        "um": s_list[0],
                        "rpctype": "rpc",
                        "dm": s_list[1],
                        "interface": "dup_call",
                        "rt": float(10 + k),
                    }
                )
            # 4. Missing parent & proxy root
            rows.append(
                {
                    "traceid": "trace_noise_orphan",
                    "timestamp": noise_ts + 30,
                    "rpcid": "0.1",
                    "um": s_list[0],
                    "rpctype": "rpc",
                    "dm": s_list[1],
                    "interface": "orphan",
                    "rt": 8.0,
                }
            )
            rows.append(
                {
                    "traceid": "trace_noise_proxy_root",
                    "timestamp": noise_ts + 40,
                    "rpcid": "9",
                    "um": s_list[0],
                    "rpctype": "http",
                    "dm": s_list[1],
                    "interface": "/proxy",
                    "rt": 6.0,
                }
            )

        return rows

    def make_node_30s(
        self,
        node_ids: Sequence[str],
        n_minutes: int,
        *,
        base_ts: int = 0,
        seed: int | None = None,
    ) -> list[dict[str, Any]]:
        """Generate 30s Node rows (`timestamp`, `nodeid`, `node_cpu_usage`, `node_memory_usage`)."""
        rng = random.Random(self.seed if seed is None else seed)
        rows: list[dict[str, Any]] = []
        for m in range(n_minutes):
            m_ts = base_ts + m * MINUTE_MS
            for half in (0, CADENCE_30S_MS):
                ts = m_ts + half
                for idx, nid in enumerate(node_ids):
                    base_cpu = 0.25 + 0.1 * (idx % 4) + rng.uniform(0.0, 0.08)
                    base_mem = 0.40 + 0.07 * (idx % 4) + rng.uniform(0.0, 0.05)
                    rows.append(
                        {
                            "timestamp": ts,
                            "nodeid": nid,
                            "node_cpu_usage": round(min(0.99, base_cpu), 6),
                            "node_memory_usage": round(min(0.99, base_mem), 6),
                        }
                    )
        return rows

    def make_msresource_30s(
        self,
        service_containers: Sequence[tuple[str, str, str]],
        n_minutes: int,
        *,
        base_ts: int = 0,
        seed: int | None = None,
    ) -> list[dict[str, Any]]:
        """Generate 30s MSResource rows (`msname`, `msinstanceid`, `nodeid`, cpu, mem, `timestamp`)."""
        rng = random.Random(self.seed if seed is None else seed)
        rows: list[dict[str, Any]] = []
        for m in range(n_minutes):
            m_ts = base_ts + m * MINUTE_MS
            for half in (0, CADENCE_30S_MS):
                ts = m_ts + half
                for idx, (svc, cid, nid) in enumerate(service_containers):
                    rows.append(
                        {
                            "msname": svc,
                            "msinstanceid": cid,
                            "nodeid": nid,
                            "instance_cpu_usage": round(0.15 + 0.05 * (idx % 5) + rng.uniform(0.0, 0.05), 6),
                            "instance_memory_usage": round(0.25 + 0.04 * (idx % 5) + rng.uniform(0.0, 0.04), 6),
                            "timestamp": ts,
                        }
                    )
        return rows

    def make_msrtqps_60s(
        self,
        service_containers: Sequence[tuple[str, str, str]],
        n_minutes: int,
        *,
        base_ts: int = 0,
        seed: int | None = None,
        zero_mcr_minutes: Iterable[int] = (),
        gap_minutes: Iterable[int] = (),
    ) -> list[dict[str, Any]]:
        """Generate 60s MSRTQps rows (`timestamp`, `msname`, `msinstanceid`, `metric`, `value`)."""
        rng = random.Random(self.seed if seed is None else seed)
        zero_set = set(zero_mcr_minutes)
        gap_set = set(gap_minutes)
        rows: list[dict[str, Any]] = []
        for m in range(n_minutes):
            if m in gap_set:
                continue
            ts = base_ts + m * MINUTE_MS
            for idx, (svc, cid, _nid) in enumerate(service_containers):
                mcr = 0.0 if m in zero_set else round(50.0 + 25.0 * (idx % 4) + rng.uniform(0.0, 15.0), 4)
                rt = round(8.0 + 4.0 * (idx % 3) + rng.uniform(0.0, 5.0), 4)
                http_val = round(20.0 + rng.uniform(0.0, 10.0), 4)
                rows.append(
                    {
                        "timestamp": ts,
                        "msname": svc,
                        "msinstanceid": cid,
                        "metric": "providerRPC_MCR",
                        "value": mcr,
                    }
                )
                rows.append(
                    {
                        "timestamp": ts,
                        "msname": svc,
                        "msinstanceid": cid,
                        "metric": "providerRPC_RT",
                        "value": rt,
                    }
                )
                # Include HTTP metrics (exhibiting Alibaba Issue #120 HTTP_MCR == HTTP_RT)
                rows.append(
                    {
                        "timestamp": ts,
                        "msname": svc,
                        "msinstanceid": cid,
                        "metric": "HTTP_MCR",
                        "value": http_val,
                    }
                )
                rows.append(
                    {
                        "timestamp": ts,
                        "msname": svc,
                        "msinstanceid": cid,
                        "metric": "HTTP_RT",
                        "value": http_val,
                    }
                )
        return rows

    def write_parquet(
        self,
        rows: Sequence[Mapping[str, Any]],
        rel_path: str | Path,
        schema: pa.Schema | None = None,
    ) -> Path:
        """Write row dicts to a Parquet file inside `self.root` (`tmp_path`)."""
        target = self.root / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pylist(list(rows), schema=schema)
        pq.write_table(table, target, compression="zstd")
        return target

    def write_partitioned_parquet(
        self,
        rows: Sequence[Mapping[str, Any]],
        rel_dir: str | Path,
        partition_cols: Sequence[str],
    ) -> Path:
        """Write Hive-partitioned Parquet dataset inside `self.root` (`tmp_path`)."""
        target = self.root / rel_dir
        target.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pylist(list(rows))
        pq.write_to_dataset(
            table,
            root_path=str(target),
            partition_cols=list(partition_cols),
            compression="zstd",
        )
        return target

    @staticmethod
    def read_parquet_duckdb(path_or_glob: Path | str) -> list[dict[str, Any]]:
        """Read Parquet file(s) via DuckDB SQL into list of row dicts."""
        con = duckdb.connect(":memory:")
        try:
            norm = str(path_or_glob).replace("\\", "/")
            rel = con.execute(f"SELECT * FROM read_parquet('{norm}', hive_partitioning=true)")
            cols = [desc[0] for desc in rel.description]
            return [dict(zip(cols, row)) for row in rel.fetchall()]
        finally:
            con.close()


class StageCLIRunner:
    """Opaque-box subprocess runner for `scripts/run_*.py` in `.venv`."""

    def __init__(self, python_exe: str = sys.executable) -> None:
        self.python_exe = python_exe

    def script_path(self, script_name: str) -> Path:
        return SCRIPTS_DIR / script_name

    def run(
        self,
        script_name: str,
        args: Sequence[str],
        *,
        cwd: Path = REPO_ROOT,
        extra_env: Mapping[str, str] | None = None,
        timeout: int = 30,
    ) -> subprocess.CompletedProcess[str]:
        script = self.script_path(script_name)
        assert script.exists(), f"Expected stage script {script} to exist."
        env = dict(os.environ)
        env["PYTHONIOENCODING"] = "utf-8"
        if extra_env:
            env.update(extra_env)
        return subprocess.run(
            [self.python_exe, str(script), *args],
            cwd=str(cwd),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def help_text(self, script_name: str) -> str:
        res = self.run(script_name, ["--help"])
        assert res.returncode == 0, f"{script_name} --help failed: {res.stderr}"
        return res.stdout


@pytest.fixture
def e2e_rng() -> np.random.Generator:
    """Seed-1217 NumPy Generator."""
    return np.random.default_rng(E2E_SEED)


@pytest.fixture
def e2e_py_rng() -> random.Random:
    """Seed-1217 stdlib Random."""
    return random.Random(E2E_SEED)


@pytest.fixture
def repo_configs() -> dict[str, dict[str, Any]]:
    """Load validated project YAML configs read-only with isolated env."""
    return load_project_configs(
        CONFIGS_DIR,
        dotenv_path=NONEXISTENT_DOTENV,
        environ={},
    )


@pytest.fixture
def lakehouse_builder(tmp_path: Path) -> SyntheticLakehouseBuilder:
    """Factory creating synthetic Parquet/in-memory fixtures strictly under `tmp_path`."""
    return SyntheticLakehouseBuilder(tmp_path, seed=E2E_SEED)


@pytest.fixture
def cli_runner() -> StageCLIRunner:
    """Subprocess CLI runner executing scripts via `.venv` Python."""
    return StageCLIRunner(sys.executable)
