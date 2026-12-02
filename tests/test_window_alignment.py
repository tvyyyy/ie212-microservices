"""Unit tests for empirical MSRTQps 60s window boundary alignment verification."""

from __future__ import annotations

import random

from ie212.quality.window_alignment import verify_rtqps_window_boundaries


def _build_correlated_telemetry(shift_qps_ms: int, n_minutes: int = 40) -> tuple[list[dict], list[dict]]:
    rng = random.Random(1217)
    res_rows: list[dict] = []
    qps_rows: list[dict] = []
    for c_idx in range(3):
        inst = f"inst_{c_idx}"
        for m in range(n_minutes):
            t_ms = m * 60_000
            mcr = 50.0 + 30.0 * rng.random() + (40.0 if (m + c_idx) % 5 == 0 else 0.0)
            cpu = min(0.95, 0.10 + 0.006 * mcr + 0.01 * rng.random())
            res_rows.append(
                {
                    "msname": "svc_a",
                    "msinstanceid": inst,
                    "timestamp": t_ms,
                    "instance_cpu_usage": cpu,
                }
            )
            res_rows.append(
                {
                    "msname": "svc_a",
                    "msinstanceid": inst,
                    "timestamp": t_ms + 30_000,
                    "instance_cpu_usage": cpu,
                }
            )
            qps_rows.append(
                {
                    "msname": "svc_a",
                    "msinstanceid": inst,
                    "timestamp": t_ms + shift_qps_ms,
                    "metric": "providerRPC_MCR",
                    "value": mcr,
                }
            )
    return qps_rows, res_rows


def test_window_alignment_detects_window_start_lag_zero() -> None:
    qps_rows, res_rows = _build_correlated_telemetry(shift_qps_ms=0, n_minutes=35)
    res = verify_rtqps_window_boundaries(qps_rows, res_rows, min_pairs=20)
    assert res["window_boundaries_verified"] is True
    assert res["dominant_alignment"] == "window_start"
    assert res["recommended_label_shift_ms"] == 0
    c0 = res["correlations_by_lag_ms"]["0"]["within_container_corr"]
    cm = res["correlations_by_lag_ms"]["-60000"]["within_container_corr"]
    assert c0 > 0.90
    assert c0 > cm + 0.2


def test_window_alignment_detects_shifted_window_end_lag_minus_60s() -> None:
    # MSRTQps timestamps mark end of interval (t - 60s, t], so telemetry at [0, 60s) is stamped at +60_000
    qps_rows, res_rows = _build_correlated_telemetry(shift_qps_ms=60_000, n_minutes=35)
    res = verify_rtqps_window_boundaries(qps_rows, res_rows, min_pairs=20)
    assert res["window_boundaries_verified"] is True
    assert res["dominant_alignment"] == "window_end"
    assert res["recommended_label_shift_ms"] == 60_000
    assert res["correlations_by_lag_ms"]["-60000"]["within_container_corr"] > 0.90
