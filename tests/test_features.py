"""Unit tests for RQ2 causal feature builder (A, A_id, B, B_dynamic, C)."""

from __future__ import annotations

from pathlib import Path
import random

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from ie212.config import load_project_configs
from ie212.features.builder import build_feature_sets_from_gold
from ie212.gold.sql_pipeline import run_gold_sql_pipeline

MINUTE_MS = 60_000
REPO_ROOT = Path(__file__).resolve().parents[1]


def _write_synthetic_silver_and_gold(root: Path, *, drop_minute_idx: int | None = None, future_bump: float = 0.0) -> Path:
    rng = random.Random(1217)
    silver = root / "silver"
    bronze = root / "bronze"
    gold = root / "gold"
    silver.mkdir(parents=True, exist_ok=True)
    bronze.mkdir(parents=True, exist_ok=True)

    services = ["gateway", "orders", "payments", "isolated"]
    containers = [
        ("gateway", "gw_1", "node_a"),
        ("orders", "ord_1", "node_a"),
        ("payments", "pay_1", "node_b"),
        ("isolated", "iso_1", "node_c"),
    ]
    n_minutes = 16

    node_rows = []
    res_rows = []
    qps_rows = []
    calls_rows = []

    for m in range(n_minutes):
        if drop_minute_idx is not None and m == drop_minute_idx:
            continue
        mts = m * MINUTE_MS
        for half in (0, 30_000):
            ts = mts + half
            for nid_idx, nid in enumerate(("node_a", "node_b", "node_c")):
                node_rows.append(
                    {
                        "timestamp": ts,
                        "nodeid": nid,
                        "node_cpu_usage": 0.30 + 0.05 * nid_idx + 0.005 * m,
                        "node_memory_usage": 0.45 + 0.02 * nid_idx,
                    }
                )
            for s_idx, (svc, inst, nid) in enumerate(containers):
                res_rows.append(
                    {
                        "timestamp": ts,
                        "msname": svc,
                        "msinstanceid": inst,
                        "nodeid": nid,
                        "instance_cpu_usage": 0.20 + 0.08 * s_idx + 0.01 * m,
                        "instance_memory_usage": 0.35 + 0.04 * s_idx,
                    }
                )
        for s_idx, (svc, inst, _) in enumerate(containers):
            extra = future_bump if m >= n_minutes - 2 else 0.0
            qps_rows.append(
                {
                    "timestamp": mts,
                    "msname": svc,
                    "msinstanceid": inst,
                    "metric": "providerRPC_MCR",
                    "value": 50.0 + 5.0 * s_idx + 1.5 * m,
                }
            )
            qps_rows.append(
                {
                    "timestamp": mts,
                    "msname": svc,
                    "msinstanceid": inst,
                    "metric": "providerRPC_RT",
                    "value": 8.0 + 2.0 * s_idx + 0.5 * m + rng.random() * 0.2 + extra,
                }
            )
        # Calls inside minute m
        calls_rows.append(
            {
                "traceid": f"tr_{m}",
                "rpcid": "0.1",
                "timestamp_ms": mts + 50,
                "rpctype": "rpc",
                "um": "gateway",
                "dm": "orders",
                "raw_rt_ms": 12.0 + m,
                "um_is_sentinel": False,
                "dm_is_sentinel": False,
            }
        )
        calls_rows.append(
            {
                "traceid": f"tr_{m}",
                "rpcid": "0.1.1",
                "timestamp_ms": mts + 70,
                "rpctype": "rpc",
                "um": "orders",
                "dm": "payments",
                "raw_rt_ms": 7.0 + m,
                "um_is_sentinel": False,
                "dm_is_sentinel": False,
            }
        )

    pq.write_table(pa.Table.from_pylist(calls_rows), silver / "calls_canonical.parquet")
    pq.write_table(pa.Table.from_pylist(node_rows), bronze / "node.parquet")
    pq.write_table(pa.Table.from_pylist(res_rows), bronze / "ms_resource.parquet")
    pq.write_table(pa.Table.from_pylist(qps_rows), bronze / "ms_rt_qps.parquet")

    cfgs = load_project_configs(REPO_ROOT / "configs", dotenv_path=REPO_ROOT / ".env.none", environ={})
    run_gold_sql_pipeline(
        silver_dir=silver,
        bronze_dir=bronze,
        output_dir=gold,
        features_cfg=cfgs["features"],
    )
    return gold


def test_feature_ladder_a_to_c_colocation_and_causal_leakage(tmp_path: Path) -> None:
    gold_a = _write_synthetic_silver_and_gold(tmp_path / "run_base", drop_minute_idx=5, future_bump=0.0)
    gold_b = _write_synthetic_silver_and_gold(tmp_path / "run_mutated_future", drop_minute_idx=5, future_bump=500.0)

    cfgs = load_project_configs(REPO_ROOT / "configs", dotenv_path=REPO_ROOT / ".env.none", environ={})
    man_a = build_feature_sets_from_gold(
        gold_dir=gold_a,
        output_dir=tmp_path / "feat_base",
        features_cfg=cfgs["features"],
        graph_mode="expanding",
    )
    man_b = build_feature_sets_from_gold(
        gold_dir=gold_b,
        output_dir=tmp_path / "feat_mut",
        features_cfg=cfgs["features"],
        graph_mode="expanding",
    )

    assert man_a["issue119_check_passed"] is True
    sets = man_a["feature_sets"]
    assert list(sets.keys()) == ["A", "A_id", "B", "B_dynamic", "C"]
    assert set(sets["A"]).issubset(sets["A_id"])
    assert set(sets["A_id"]).issubset(sets["B"])
    assert set(sets["B"]).issubset(sets["B_dynamic"])
    assert set(sets["B_dynamic"]).issubset(sets["C"])
    assert len(sets["A"]) < len(sets["A_id"]) < len(sets["B"]) < len(sets["B_dynamic"]) < len(sets["C"])

    df_a = pd.read_parquet(man_a["features_path"])
    df_b = pd.read_parquet(man_b["features_path"])

    # Co-located services (gateway + orders on node_a) MUST have coloc_other_cpu_sum > 0; isolated (alone on node_c) == 0.0
    gw_row = df_a.loc[(df_a["service_id"] == "gateway") & (df_a["minute_ts"] == 2 * MINUTE_MS)].iloc[0]
    iso_row = df_a.loc[(df_a["service_id"] == "isolated") & (df_a["minute_ts"] == 2 * MINUTE_MS)].iloc[0]
    assert gw_row["coloc_other_cpu_sum"] > 0.0
    assert gw_row["coloc_other_service_count"] == 1.0
    assert iso_row["coloc_other_cpu_sum"] == 0.0
    assert iso_row["coloc_other_service_count"] == 0.0

    # Minute 6 (right after missing minute 5) MUST have NaN for exact 1m lag (never jumping to minute 4)
    m6 = df_a.loc[(df_a["service_id"] == "gateway") & (df_a["minute_ts"] == 6 * MINUTE_MS)].iloc[0]
    assert pd.isna(m6["rt_lag_1m"])

    # Mutating future minutes (m >= 14) MUST NOT change ANY Set C feature on minute <= 12
    pre_a = df_a.loc[df_a["minute_ts"] <= 12 * MINUTE_MS, sets["C"]].reset_index(drop=True)
    pre_b = df_b.loc[df_b["minute_ts"] <= 12 * MINUTE_MS, sets["C"]].reset_index(drop=True)
    pd.testing.assert_frame_equal(pre_a, pre_b, check_exact=False, rtol=1e-9, atol=1e-9)
