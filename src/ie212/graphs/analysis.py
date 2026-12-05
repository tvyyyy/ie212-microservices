"""RQ1 structural graph analysis: degree distributions, 4-curve CDFs, load concentration, and Burr fitting (T21, T23).

Implements:
- Empirical degree distributions (in-degree, out-degree, total degree) from `service_edges`.
- Luo et al. (2021) Fig. 4 four-curve degree distributions (per-trace vs. aggregate in/out degrees).
- Call concentration and load inequality metrics (Gini coefficient, Lorenz curve, top-k% share)
  for qualitative comparison against Luo et al. (2021) §3.1 and Winchester et al. (2025).
- Discrete / tail-truncated distribution fitting comparing candidate Burr Type XII (Luo Fig. 3a,
  99th-percentile tail truncation) against LogNormal, Exponential, and discrete Power-Law
  using exact integer-grid discrete log-likelihood, AIC, and discrete Kolmogorov-Smirnov statistic.
"""

from __future__ import annotations

from collections import Counter, defaultdict
import math
import os
from pathlib import Path
import shutil
import tempfile
from typing import Any, Iterable, Mapping, Sequence

import duckdb
import numpy as np
from scipy import optimize, stats

_STATEFUL_RPCTYPES: frozenset[str] = frozenset({"db", "mc"})
_SENTINELS_SQL = "('', '(?)', 'NAN', 'NULL', 'null', 'None')"


def _create_duckdb_temp_dir() -> Path:
    base = (os.environ.get("TMPDIR") or os.environ.get("SPARK_LOCAL_DIRS") or "").strip()
    if base:
        first_base = Path(base.split(os.pathsep)[0])
        if first_base.is_dir():
            return Path(tempfile.mkdtemp(prefix="ie212_duckdb_", dir=str(first_base)))
    return Path(tempfile.mkdtemp(prefix="ie212_duckdb_"))


def _configure_duckdb_connection(
    con: duckdb.DuckDBPyConnection,
    *,
    memory_limit: str,
    threads: int,
    temp_dir: Path,
) -> None:
    safe_limit = str(memory_limit).replace("'", "")
    safe_tmp = temp_dir.resolve().as_posix().replace("'", "''")
    con.execute(f"SET memory_limit = '{safe_limit}'")
    con.execute(f"SET threads = {max(1, int(threads))}")
    con.execute(f"SET temp_directory = '{safe_tmp}'")


def compute_degree_distribution(
    edges: Iterable[Mapping[str, Any]],
    exclude_self_loops: bool = True,
) -> list[dict[str, Any]]:
    """Compute per-service in/out/total unweighted degree and weighted call counts."""
    in_deg: dict[str, set[str]] = defaultdict(set)
    out_deg: dict[str, set[str]] = defaultdict(set)
    in_calls: dict[str, int] = defaultdict(int)
    out_calls: dict[str, int] = defaultdict(int)
    nodes: set[str] = set()

    for edge in edges:
        u = str(edge["caller_service"])
        v = str(edge["callee_service"])
        w = int(edge["observed_call_count"])
        if exclude_self_loops and u == v:
            continue
        nodes.add(u)
        nodes.add(v)
        out_deg[u].add(v)
        in_deg[v].add(u)
        out_calls[u] += w
        in_calls[v] += w

    rows: list[dict[str, Any]] = []
    for svc in sorted(nodes):
        ind = len(in_deg[svc])
        outd = len(out_deg[svc])
        rows.append(
            {
                "service_id": svc,
                "in_degree": ind,
                "out_degree": outd,
                "total_degree": ind + outd,
                "in_call_count": in_calls[svc],
                "out_call_count": out_calls[svc],
                "total_incident_calls": in_calls[svc] + out_calls[svc],
            }
        )
    return rows


def _ecdf_curve(values: Sequence[int | float]) -> dict[str, list[float]]:
    """Compute sorted empirical CDF support and cumulative probabilities."""
    arr = np.sort(np.asarray([float(v) for v in values], dtype=float))
    if len(arr) == 0:
        return {"values": [], "support": [], "cdf": []}
    unique_vals, counts = np.unique(arr, return_counts=True)
    cdf = np.cumsum(counts) / float(len(arr))
    return {
        "values": arr.tolist(),
        "support": unique_vals.tolist(),
        "cdf": cdf.tolist(),
    }


def compute_luo_fig4_four_curve_degrees(
    annotated_calls: Iterable[Mapping[str, Any]] = (),
    service_edges: Iterable[Mapping[str, Any]] | None = None,
    *,
    exclude_self_loops: bool = True,
) -> dict[str, Any]:
    """Compute Luo et al. (2021) Fig. 4 four-curve in/out degree distributions.

    Curves:
    1. `per_trace_in_degree`: in-degree of each active service within each individual trace.
    2. `per_trace_out_degree`: out-degree of each active service within each individual trace.
    3. `aggregate_in_degree`: in-degree of each service in the global dependency graph.
    4. `aggregate_out_degree`: out-degree of each service in the global dependency graph.
    """
    trace_edges: dict[str, set[tuple[str, str]]] = defaultdict(set)
    derived_edge_counts: dict[tuple[str, str, str], int] = defaultdict(int)

    for call in annotated_calls:
        if call.get("um_is_sentinel") or call.get("dm_is_sentinel"):
            continue
        um = call.get("um")
        dm = call.get("dm")
        if um is None or dm is None:
            continue
        u = str(um).strip()
        v = str(dm).strip()
        if not u or not v or u in {"(?)", "NAN"} or v in {"(?)", "NAN"}:
            continue
        if exclude_self_loops and (u == v or bool(call.get("is_self_loop"))):
            continue
        tid = "" if call.get("traceid") is None else str(call["traceid"]).strip()
        trace_edges[tid].add((u, v))
        if service_edges is None:
            rpctype = str(call.get("rpctype", "unknown"))
            derived_edge_counts[(u, v, rpctype)] += 1

    per_trace_in: list[int] = []
    per_trace_out: list[int] = []
    for edges_in_trace in trace_edges.values():
        in_map: dict[str, set[str]] = defaultdict(set)
        out_map: dict[str, set[str]] = defaultdict(set)
        trace_nodes: set[str] = set()
        for u, v in edges_in_trace:
            trace_nodes.add(u)
            trace_nodes.add(v)
            out_map[u].add(v)
            in_map[v].add(u)
        for svc in sorted(trace_nodes):
            per_trace_in.append(len(in_map[svc]))
            per_trace_out.append(len(out_map[svc]))

    if service_edges is None:
        agg_input: list[dict[str, Any]] = [
            {
                "caller_service": u,
                "callee_service": v,
                "rpctype": rpctype,
                "observed_call_count": cnt,
            }
            for (u, v, rpctype), cnt in sorted(derived_edge_counts.items())
        ]
    else:
        agg_input = [dict(e) for e in service_edges]

    agg_rows = compute_degree_distribution(agg_input, exclude_self_loops=exclude_self_loops)
    agg_in = [int(r["in_degree"]) for r in agg_rows]
    agg_out = [int(r["out_degree"]) for r in agg_rows]

    return {
        "exclude_self_loops": exclude_self_loops,
        "trace_count": len(trace_edges),
        "aggregate_service_count": len(agg_rows),
        "per_trace_in_degree": per_trace_in,
        "per_trace_out_degree": per_trace_out,
        "aggregate_in_degree": agg_in,
        "aggregate_out_degree": agg_out,
        "curves": {
            "per_trace_in_degree": _ecdf_curve(per_trace_in),
            "per_trace_out_degree": _ecdf_curve(per_trace_out),
            "aggregate_in_degree": _ecdf_curve(agg_in),
            "aggregate_out_degree": _ecdf_curve(agg_out),
        },
    }


def compute_load_concentration(
    load_by_service: Mapping[str, float] | Sequence[float],
    top_fractions: Sequence[float] = (0.01, 0.05, 0.10, 0.20),
) -> dict[str, Any]:
    """Compute Gini coefficient, top-k% service load shares, and Lorenz points."""
    if isinstance(load_by_service, Mapping):
        values = np.asarray([float(v) for v in load_by_service.values()], dtype=float)
    else:
        values = np.asarray([float(v) for v in load_by_service], dtype=float)

    values = values[np.isfinite(values) & (values >= 0.0)]
    n = len(values)
    total = float(values.sum()) if n > 0 else 0.0
    if n == 0 or total == 0.0:
        return {
            "service_count": n,
            "total_load": total,
            "gini": 0.0,
            "top_shares": {f"top_{int(round(f * 100))}pct": 0.0 for f in top_fractions},
            "lorenz_x": [0.0, 1.0],
            "lorenz_y": [0.0, 1.0],
        }

    asc = np.sort(values)
    desc = asc[::-1]
    cum_asc = np.cumsum(asc) / total
    lorenz_x = np.concatenate(([0.0], np.arange(1, n + 1) / n)).tolist()
    lorenz_y = np.concatenate(([0.0], cum_asc)).tolist()

    # Standard Gini via sorted values
    idx = np.arange(1, n + 1, dtype=float)
    gini = float((2.0 * np.sum(idx * asc)) / (n * total) - (n + 1.0) / n)

    top_shares: dict[str, float] = {}
    for frac in top_fractions:
        k = max(1, int(math.ceil(frac * n)))
        top_shares[f"top_{int(round(frac * 100))}pct"] = float(desc[:k].sum() / total)

    return {
        "service_count": n,
        "total_load": total,
        "gini": gini,
        "top_shares": top_shares,
        "lorenz_x": lorenz_x,
        "lorenz_y": lorenz_y,
    }


def _discrete_pmf_from_cdf(
    cdf_fn, support_k: np.ndarray, upper_bound: int
) -> np.ndarray | None:
    """Discretize a continuous positive distribution onto integer support {1, ..., upper_bound}.

    Evaluates exact cell masses across the full integer grid `{1, ..., upper_bound}`
    so total probability sums to 1.0 over the truncated discrete support. Returns `None`
    when the CDF yields non-finite or zero total mass in an invalid parameter region.
    """
    all_k = np.arange(1, int(upper_bound) + 1, dtype=float)
    low_all = np.where(all_k <= 1.0, 0.0, all_k - 0.5)
    high_all = all_k + 0.5
    with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
        raw_all = np.asarray(cdf_fn(high_all) - cdf_fn(low_all), dtype=float)
    if raw_all.shape != all_k.shape or not np.all(np.isfinite(raw_all)):
        return None
    pos_all = np.maximum(raw_all, 0.0)
    total_mass = float(np.sum(pos_all))
    if not math.isfinite(total_mass) or total_mass <= 0.0:
        return None
    pmf_all = np.clip(pos_all / total_mass, 1e-15, None)
    pmf_all = pmf_all / float(np.sum(pmf_all))
    indices = np.asarray(support_k, dtype=int) - 1
    return pmf_all[indices]


def fit_discrete_size_distributions(
    sizes: Sequence[int],
    truncate_quantile: float | None = 0.99,
) -> dict[str, Any]:
    """Fit Burr XII and comparator discrete models to integer trace/graph sizes.

    Evaluates exact truncated PMFs over the full integer grid `{1, ..., cutoff}` (never
    re-normalizing over sparse observed support only) and optionally truncates at
    `truncate_quantile` (default 0.99, matching Luo et al. 2021 Fig. 3a).
    """
    arr = np.asarray([int(x) for x in sizes if int(x) >= 1], dtype=int)
    if len(arr) < 10:
        raise ValueError("Need at least 10 positive integer samples for distribution fitting.")

    raw_max = int(arr.max())
    if truncate_quantile is not None:
        cutoff = int(np.quantile(arr, truncate_quantile))
        cutoff = max(1, cutoff)
        sample = arr[arr <= cutoff]
        if len(sample) == 0:
            cutoff = raw_max
            sample = arr
    else:
        cutoff = raw_max
        sample = arr

    counts = Counter(sample.tolist())
    support = np.array(sorted(counts.keys()), dtype=float)
    obs_freq = np.array([counts[int(k)] for k in support], dtype=float)
    n = float(obs_freq.sum())
    obs_ecdf = np.cumsum(obs_freq) / n

    candidates: dict[str, dict[str, Any]] = {}

    def _evaluate_model(
        name: str,
        n_params: int,
        cdf_fn,
        params_dict: dict[str, float],
        converged: bool,
    ) -> dict[str, Any]:
        all_k = np.arange(1, cutoff + 1, dtype=float)
        full_pmf = _discrete_pmf_from_cdf(cdf_fn, all_k, cutoff)
        if full_pmf is None or not np.all(np.isfinite(full_pmf)):
            return {
                "model": name,
                "n_params": n_params,
                "params": params_dict,
                "log_likelihood": -1e12,
                "aic": 1e12,
                "discrete_ks": 1.0,
                "success": False,
                "converged": False,
            }
        full_pmf = full_pmf / full_pmf.sum()
        pmf = full_pmf[support.astype(int) - 1]
        loglik = float(np.sum(obs_freq * np.log(pmf)))
        aic = float(2 * n_params - 2.0 * loglik)
        model_cdf_all = np.cumsum(full_pmf)
        model_cdf_at_support = model_cdf_all[support.astype(int) - 1]
        ks_stat = float(np.max(np.abs(obs_ecdf - model_cdf_at_support)))
        return {
            "model": name,
            "n_params": n_params,
            "params": params_dict,
            "log_likelihood": loglik,
            "aic": aic,
            "discrete_ks": ks_stat,
            "success": bool(converged),
            "converged": bool(converged),
        }

    # 1. Burr Type XII (scipy.stats.burr12: c, d, scale) with 3-start optimization
    def _burr_nll(theta: np.ndarray) -> float:
        c, d, scale = np.exp(theta)
        with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
            cdf_fn = lambda x: stats.burr12.cdf(x, c=c, d=d, scale=scale)
            pmf = _discrete_pmf_from_cdf(cdf_fn, support, cutoff)
        if pmf is None or not np.all(np.isfinite(pmf)):
            return 1e12
        return -float(np.sum(obs_freq * np.log(pmf)))

    med_v = max(float(np.median(sample)), 1.0)
    q75_v = max(float(np.quantile(sample, 0.75)), 1.5)
    mean_v = max(float(np.mean(sample)), 1.0)
    burr_starts = [
        [2.0, 1.0, med_v],
        [1.2, 2.5, q75_v],
        [3.0, 0.5, mean_v],
    ]
    best_burr = None
    for init_p in burr_starts:
        x0_b = np.clip(np.log(init_p), [-5.0, -5.0, -5.0], [4.0, 4.0, 10.0])
        res_cand = optimize.minimize(
            _burr_nll,
            x0=x0_b,
            method="L-BFGS-B",
            bounds=[(-5.0, 4.0), (-5.0, 4.0), (-5.0, 10.0)],
            options={"maxiter": 600},
        )
        if best_burr is None or (
            math.isfinite(float(res_cand.fun))
            and (
                float(res_cand.fun) < float(best_burr.fun)
                or (
                    float(res_cand.fun) == float(best_burr.fun)
                    and res_cand.success
                    and not best_burr.success
                )
            )
        ):
            best_burr = res_cand

    assert best_burr is not None
    b_c, b_d, b_scale = [float(v) for v in np.exp(best_burr.x)]
    with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
        candidates["burr12"] = _evaluate_model(
            "burr12",
            3,
            lambda x: stats.burr12.cdf(x, c=b_c, d=b_d, scale=b_scale),
            {"c": b_c, "k": b_d, "lambda": b_scale},
            bool(best_burr.success),
        )

    # 2. LogNormal (s, scale)
    def _lognorm_nll(theta: np.ndarray) -> float:
        s, scale = np.exp(theta)
        cdf_fn = lambda x: stats.lognorm.cdf(x, s=s, scale=scale)
        pmf = _discrete_pmf_from_cdf(cdf_fn, support, cutoff)
        if pmf is None or not np.all(np.isfinite(pmf)):
            return 1e12
        return -float(np.sum(obs_freq * np.log(pmf)))

    x0_ln = np.clip(
        np.log([1.0, max(float(np.median(sample)), 1.0)]),
        [-6.0, -6.0],
        [6.0, 12.0],
    )
    res_ln = optimize.minimize(
        _lognorm_nll,
        x0=x0_ln,
        method="L-BFGS-B",
        bounds=[(-6.0, 6.0), (-6.0, 12.0)],
        options={"maxiter": 500},
    )
    ln_s, ln_scale = [float(v) for v in np.exp(res_ln.x)]
    candidates["lognormal"] = _evaluate_model(
        "lognormal",
        2,
        lambda x: stats.lognorm.cdf(x, s=ln_s, scale=ln_scale),
        {"sigma": ln_s, "scale": ln_scale},
        bool(res_ln.success),
    )

    # 3. Exponential (scale)
    def _exp_nll(theta: np.ndarray) -> float:
        scale = float(np.exp(theta[0]))
        cdf_fn = lambda x: stats.expon.cdf(x, scale=scale)
        pmf = _discrete_pmf_from_cdf(cdf_fn, support, cutoff)
        if pmf is None or not np.all(np.isfinite(pmf)):
            return 1e12
        return -float(np.sum(obs_freq * np.log(pmf)))

    x0_exp = np.clip(np.log([max(float(np.mean(sample)), 1.0)]), [-6.0], [12.0])
    res_exp = optimize.minimize(
        _exp_nll,
        x0=x0_exp,
        method="L-BFGS-B",
        bounds=[(-6.0, 12.0)],
        options={"maxiter": 300},
    )
    ex_scale = float(np.exp(res_exp.x[0]))
    candidates["exponential"] = _evaluate_model(
        "exponential",
        1,
        lambda x: stats.expon.cdf(x, scale=ex_scale),
        {"scale": ex_scale},
        bool(res_exp.success),
    )

    # 4. Truncated Discrete Power-Law / Zipf over {1..cutoff}: P(X=k) proportional to k^(-alpha), alpha > 0
    all_k_pl = np.arange(1, cutoff + 1, dtype=float)

    def _pl_nll(theta: np.ndarray) -> float:
        alpha = float(np.exp(theta[0]))
        weights = all_k_pl ** (-alpha)
        norm = float(np.sum(weights))
        if not math.isfinite(norm) or norm <= 0.0:
            return 1e12
        pmf_all = np.clip(weights / norm, 1e-15, None)
        pmf_all = pmf_all / float(np.sum(pmf_all))
        pmf = pmf_all[support.astype(int) - 1]
        return -float(np.sum(obs_freq * np.log(pmf)))

    res_pl = optimize.minimize(
        _pl_nll,
        x0=np.array([0.0]),
        method="L-BFGS-B",
        bounds=[(-6.0, 4.0)],
        options={"maxiter": 300},
    )
    pl_alpha = float(np.exp(res_pl.x[0]))
    pl_weights = all_k_pl ** (-pl_alpha)
    pl_pmf_all = pl_weights / pl_weights.sum()
    pl_cdf_all = np.cumsum(pl_pmf_all)
    pl_pmf_supp = pl_pmf_all[support.astype(int) - 1]
    pl_ll = float(np.sum(obs_freq * np.log(np.clip(pl_pmf_supp, 1e-15, 1.0))))
    candidates["discrete_powerlaw"] = {
        "model": "discrete_powerlaw",
        "n_params": 1,
        "params": {"alpha": pl_alpha},
        "log_likelihood": pl_ll,
        "aic": float(2.0 - 2.0 * pl_ll),
        "discrete_ks": float(np.max(np.abs(obs_ecdf - pl_cdf_all[support.astype(int) - 1]))),
        "success": bool(res_pl.success),
        "converged": bool(res_pl.success),
    }

    ranked = sorted(candidates.values(), key=lambda m: m["aic"])
    return {
        "sample_count": int(n),
        "raw_count": int(len(arr)),
        "truncate_quantile": truncate_quantile,
        "cutoff_value": cutoff,
        "best_by_aic": ranked[0]["model"],
        "models": ranked,
    }



def compute_luo_fig4_four_curve_degrees_sql(
    calls_parquet_paths: Sequence[str | Path],
    edges_parquet_paths: Sequence[str | Path] | None = None,
    *,
    exclude_self_loops: bool = True,
    stateless_only: bool = False,
    memory_limit: str = "2GB",
    threads: int = 2,
) -> dict[str, Any]:
    """Out-of-core DuckDB SQL computation of Luo et al. (2021) Fig. 4 four-curve degrees."""
    call_files = [Path(p).resolve().as_posix() for p in calls_parquet_paths if Path(p).is_file()]
    edge_files = [
        Path(p).resolve().as_posix()
        for p in (edges_parquet_paths or ())
        if Path(p).is_file()
    ]
    if not call_files and not edge_files:
        return compute_luo_fig4_four_curve_degrees(
            annotated_calls=(), service_edges=(), exclude_self_loops=exclude_self_loops
        )

    def _arr_lit(paths: Sequence[str]) -> str:
        return "[" + ", ".join("'" + s.replace("'", "''") + "'" for s in paths) + "]"

    tmp_dir = _create_duckdb_temp_dir()
    con = duckdb.connect(":memory:")
    try:
        _configure_duckdb_connection(
            con, memory_limit=memory_limit, threads=threads, temp_dir=tmp_dir
        )

        per_trace_in: list[int] = []
        per_trace_out: list[int] = []
        trace_count = 0

        if call_files:
            con.execute(
                f"CREATE TEMP VIEW v_fg_calls AS SELECT * FROM read_parquet({_arr_lit(call_files)}, union_by_name=true)"
            )
            c_cols = {r[0] for r in con.execute("DESCRIBE v_fg_calls").fetchall()}
            sent_clauses: list[str] = []
            if "um_is_sentinel" in c_cols:
                sent_clauses.append("AND NOT COALESCE(CAST(um_is_sentinel AS BOOLEAN), FALSE)")
            if "dm_is_sentinel" in c_cols:
                sent_clauses.append("AND NOT COALESCE(CAST(dm_is_sentinel AS BOOLEAN), FALSE)")
            if exclude_self_loops:
                sl_clause = "AND TRIM(CAST(um AS VARCHAR)) <> TRIM(CAST(dm AS VARCHAR))"
                if "is_self_loop" in c_cols:
                    sl_clause += " AND NOT COALESCE(CAST(is_self_loop AS BOOLEAN), FALSE)"
            else:
                sl_clause = ""
            if stateless_only and "rpctype" in c_cols:
                st_clause = "AND LOWER(TRIM(CAST(rpctype AS VARCHAR))) NOT IN ('db', 'mc')"
            else:
                st_clause = ""

            con.execute(
                f"""
                CREATE TEMP TABLE t_trace_edges AS
                SELECT DISTINCT
                    COALESCE(TRIM(CAST(traceid AS VARCHAR)), '') AS tid,
                    TRIM(CAST(um AS VARCHAR)) AS u,
                    TRIM(CAST(dm AS VARCHAR)) AS v
                FROM v_fg_calls
                WHERE um IS NOT NULL AND dm IS NOT NULL
                  AND TRIM(CAST(um AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                  AND TRIM(CAST(dm AS VARCHAR)) NOT IN {_SENTINELS_SQL}
                  {' '.join(sent_clauses)}
                  {sl_clause}
                  {st_clause}
                """
            )
            trace_count = int(con.execute("SELECT COUNT(DISTINCT tid) FROM t_trace_edges").fetchone()[0])
            pt_rows = con.execute(
                """
                WITH trace_nodes AS (
                    SELECT tid, u AS svc FROM t_trace_edges
                    UNION
                    SELECT tid, v AS svc FROM t_trace_edges
                ),
                trace_in AS (
                    SELECT tid, v AS svc, COUNT(*) AS deg FROM t_trace_edges GROUP BY 1, 2
                ),
                trace_out AS (
                    SELECT tid, u AS svc, COUNT(*) AS deg FROM t_trace_edges GROUP BY 1, 2
                )
                SELECT
                    CAST(COALESCE(ti.deg, 0) AS BIGINT) AS in_deg,
                    CAST(COALESCE(to2.deg, 0) AS BIGINT) AS out_deg
                FROM trace_nodes tn
                LEFT JOIN trace_in ti ON tn.tid = ti.tid AND tn.svc = ti.svc
                LEFT JOIN trace_out to2 ON tn.tid = to2.tid AND tn.svc = to2.svc
                ORDER BY tn.tid, tn.svc
                """
            ).fetchall()
            per_trace_in = [int(r[0]) for r in pt_rows]
            per_trace_out = [int(r[1]) for r in pt_rows]

        if edge_files:
            con.execute(
                f"CREATE TEMP VIEW v_fg_edges AS SELECT * FROM read_parquet({_arr_lit(edge_files)}, union_by_name=true)"
            )
            e_cols = {r[0] for r in con.execute("DESCRIBE v_fg_edges").fetchall()}
            e_st = (
                "AND LOWER(TRIM(CAST(rpctype AS VARCHAR))) NOT IN ('db', 'mc')"
                if stateless_only and "rpctype" in e_cols
                else ""
            )
            e_sl = "AND caller_service <> callee_service" if exclude_self_loops else ""
            edge_rows = con.execute(
                f"""
                SELECT
                    caller_service,
                    callee_service,
                    {'rpctype' if 'rpctype' in e_cols else "'unknown'"} AS rpctype,
                    CAST(SUM(observed_call_count) AS BIGINT) AS observed_call_count
                FROM v_fg_edges
                WHERE caller_service IS NOT NULL AND callee_service IS NOT NULL
                  {e_sl}
                  {e_st}
                GROUP BY 1, 2, 3
                """
            ).fetchall()
            agg_input = [
                {
                    "caller_service": r[0],
                    "callee_service": r[1],
                    "rpctype": r[2],
                    "observed_call_count": int(r[3]),
                }
                for r in edge_rows
            ]
        elif call_files:
            edge_rows = con.execute(
                """
                SELECT u AS caller_service, v AS callee_service, 'unknown' AS rpctype, COUNT(*) AS cnt
                FROM t_trace_edges
                GROUP BY 1, 2
                """
            ).fetchall()
            agg_input = [
                {
                    "caller_service": r[0],
                    "callee_service": r[1],
                    "rpctype": r[2],
                    "observed_call_count": int(r[3]),
                }
                for r in edge_rows
            ]
        else:
            agg_input = []

        agg_rows = compute_degree_distribution(agg_input, exclude_self_loops=exclude_self_loops)
        agg_in = [int(r["in_degree"]) for r in agg_rows]
        agg_out = [int(r["out_degree"]) for r in agg_rows]

        return {
            "exclude_self_loops": exclude_self_loops,
            "trace_count": trace_count,
            "aggregate_service_count": len(agg_rows),
            "per_trace_in_degree": per_trace_in,
            "per_trace_out_degree": per_trace_out,
            "aggregate_in_degree": agg_in,
            "aggregate_out_degree": agg_out,
            "curves": {
                "per_trace_in_degree": _ecdf_curve(per_trace_in),
                "per_trace_out_degree": _ecdf_curve(per_trace_out),
                "aggregate_in_degree": _ecdf_curve(agg_in),
                "aggregate_out_degree": _ecdf_curve(agg_out),
            },
        }
    finally:
        con.close()
        shutil.rmtree(tmp_dir, ignore_errors=True)


def compute_rq1_sensitivity_suite(
    *,
    service_edges: Sequence[Mapping[str, Any]] = (),
    trace_stats_paths: Sequence[str | Path] = (),
    trace_stats: Sequence[Mapping[str, Any]] = (),
    exclude_self_loops: bool = True,
    memory_limit: str = "2GB",
) -> dict[str, Any]:
    """Compute RQ1 sensitivity analyses (full vs stateless graph, trace completeness, partition convergence)."""
    topology_variants: list[dict[str, Any]] = []
    for variant_name, filter_stateful in (("full_graph", False), ("stateless_only", True)):
        filtered_edges = [
            e
            for e in service_edges
            if (
                not filter_stateful
                or (
                    not bool(e.get("is_stateful_callee", False))
                    and str(e.get("rpctype", "")).strip().lower() not in _STATEFUL_RPCTYPES
                )
            )
            and (
                not exclude_self_loops
                or str(e.get("caller_service", "")) != str(e.get("callee_service", ""))
            )
        ]
        deg_rows = compute_degree_distribution(filtered_edges, exclude_self_loops=exclude_self_loops)
        load_conc = compute_load_concentration(
            {r["service_id"]: float(r["in_call_count"]) for r in deg_rows}
        )
        tot_degs = [int(r["total_degree"]) for r in deg_rows]
        topology_variants.append(
            {
                "variant": variant_name,
                "node_count": len(deg_rows),
                "edge_count": len(filtered_edges),
                "mean_total_degree": float(np.mean(tot_degs)) if tot_degs else 0.0,
                "max_total_degree": int(max(tot_degs)) if tot_degs else 0,
                "gini_in_calls": float(load_conc["gini"]),
                "top_5pct_in_call_share": float(load_conc["top_shares"].get("top_5pct", 0.0)),
            }
        )

    trace_cohorts: list[dict[str, Any]] = []
    partition_convergence: dict[str, Any] = {
        "available": False,
        "reason": "No partition_id/source_file_stem column or fewer than 2 distinct partitions.",
        "steps": [],
    }

    ts_files = [Path(p).resolve().as_posix() for p in trace_stats_paths if Path(p).is_file()]
    if ts_files:
        arr_lit = "[" + ", ".join("'" + s.replace("'", "''") + "'" for s in ts_files) + "]"
        tmp_dir = _create_duckdb_temp_dir()
        con = duckdb.connect(":memory:")
        try:
            _configure_duckdb_connection(
                con, memory_limit=memory_limit, threads=2, temp_dir=tmp_dir
            )
            con.execute(
                f"CREATE TEMP VIEW v_ts AS SELECT * FROM read_parquet({arr_lit}, union_by_name=true)"
            )
            tcols = {r[0] for r in con.execute("DESCRIBE v_ts").fetchall()}
            size_col = "unique_service_count" if "unique_service_count" in tcols else "call_count"
            has_struct_complete = "is_structurally_complete" in tcols
            has_clean_trace = "is_clean_trace" in tcols
            has_root = "has_root_rpc" in tcols
            has_orphan = "orphan_call_count" in tcols
            has_conn = "is_topology_connected" in tcols

            cohort_defs: list[tuple[str, str]] = [("all_traces", "TRUE")]
            if has_conn:
                cohort_defs.append(
                    ("topology_connected", "COALESCE(CAST(is_topology_connected AS BOOLEAN), FALSE)")
                )
            if has_struct_complete:
                cohort_defs.append(
                    ("structurally_complete", "COALESCE(CAST(is_structurally_complete AS BOOLEAN), FALSE)")
                )
            elif has_root and has_orphan:
                comp_cond = "COALESCE(CAST(has_root_rpc AS BOOLEAN), FALSE) AND COALESCE(orphan_call_count, 0) = 0"
                if has_conn:
                    comp_cond += " AND COALESCE(CAST(is_topology_connected AS BOOLEAN), FALSE)"
                cohort_defs.append(("structurally_complete", comp_cond))
            elif "root_count" in tcols and "missing_parent_count" in tcols:
                cohort_defs.append(
                    (
                        "structurally_complete",
                        "COALESCE(root_count, 0) = 1 AND COALESCE(missing_parent_count, 0) = 0",
                    )
                )
            if has_clean_trace:
                cohort_defs.append(("clean_traces", "COALESCE(CAST(is_clean_trace AS BOOLEAN), FALSE)"))

            for cname, where_sql in cohort_defs:
                row = con.execute(
                    f"""
                    SELECT
                        COUNT(*) AS n,
                        AVG(CAST({size_col} AS DOUBLE)) AS s_mean,
                        QUANTILE_CONT(CAST({size_col} AS DOUBLE), 0.50) AS s_p50,
                        QUANTILE_CONT(CAST({size_col} AS DOUBLE), 0.95) AS s_p95,
                        AVG(CAST(max_depth AS DOUBLE)) AS d_mean,
                        STDDEV_POP(CAST(max_depth AS DOUBLE)) AS d_std
                    FROM v_ts
                    WHERE ({where_sql}) AND {size_col} >= 1 AND max_depth >= 1
                    """
                ).fetchone()
                trace_cohorts.append(
                    {
                        "cohort": cname,
                        "trace_count": int(row[0] or 0),
                        "size_mean": float(row[1]) if row[1] is not None else 0.0,
                        "size_p50": float(row[2]) if row[2] is not None else 0.0,
                        "size_p95": float(row[3]) if row[3] is not None else 0.0,
                        "depth_mean": float(row[4]) if row[4] is not None else 0.0,
                        "depth_std": float(row[5]) if row[5] is not None else 0.0,
                    }
                )

            part_col = (
                "partition_id"
                if "partition_id" in tcols
                else ("source_file_stem" if "source_file_stem" in tcols else None)
            )
            if part_col is not None:
                parts = [
                    r[0]
                    for r in con.execute(
                        f"SELECT DISTINCT {part_col} FROM v_ts WHERE {part_col} IS NOT NULL ORDER BY 1"
                    ).fetchall()
                ]
                if len(parts) >= 2:
                    steps: list[dict[str, Any]] = []
                    for frac in (0.25, 0.50, 0.75, 1.00):
                        k = max(1, int(math.ceil(frac * len(parts))))
                        sub_parts = parts[:k]
                        plist = ", ".join("'" + str(x).replace("'", "''") + "'" for x in sub_parts)
                        row = con.execute(
                            f"""
                            SELECT
                                COUNT(*) AS n,
                                AVG(CAST({size_col} AS DOUBLE)) AS s_mean,
                                AVG(CAST(max_depth AS DOUBLE)) AS d_mean
                            FROM v_ts
                            WHERE CAST({part_col} AS VARCHAR) IN ({plist})
                              AND {size_col} >= 1 AND max_depth >= 1
                            """
                        ).fetchone()
                        steps.append(
                            {
                                "fraction": frac,
                                "partition_count": k,
                                "trace_count": int(row[0] or 0),
                                "size_mean": float(row[1]) if row[1] is not None else 0.0,
                                "depth_mean": float(row[2]) if row[2] is not None else 0.0,
                            }
                        )
                    partition_convergence = {
                        "available": True,
                        "partition_column": part_col,
                        "total_partitions": len(parts),
                        "steps": steps,
                    }
        finally:
            con.close()
            shutil.rmtree(tmp_dir, ignore_errors=True)
    elif trace_stats:
        sample_keys = {k for r in trace_stats for k in r.keys()}
        mem_cohorts: list[tuple[str, Any]] = [("all_traces", lambda r: True)]
        if "is_topology_connected" in sample_keys or (
            "is_structurally_complete" not in sample_keys and "is_clean_trace" not in sample_keys
        ):
            mem_cohorts.append(
                ("topology_connected", lambda r: bool(r.get("is_topology_connected", True)))
            )
        if "is_structurally_complete" in sample_keys:
            mem_cohorts.append(
                ("structurally_complete", lambda r: bool(r.get("is_structurally_complete", False)))
            )
        else:
            mem_cohorts.append(
                (
                    "structurally_complete",
                    lambda r: bool(r.get("has_root_rpc", False))
                    and int(r.get("orphan_call_count", 0) or 0) == 0
                    and bool(r.get("is_topology_connected", True)),
                )
            )
        if "is_clean_trace" in sample_keys:
            mem_cohorts.append(
                ("clean_traces", lambda r: bool(r.get("is_clean_trace", False)))
            )
        for cname, pred in mem_cohorts:
            sub = [r for r in trace_stats if pred(r)]
            sizes = [
                float(r.get("unique_service_count") or r.get("call_count") or 0)
                for r in sub
                if (r.get("unique_service_count") or r.get("call_count") or 0) >= 1
            ]
            depths = [
                float(r.get("max_depth") or 0)
                for r in sub
                if (r.get("max_depth") or 0) >= 1
            ]
            trace_cohorts.append(
                {
                    "cohort": cname,
                    "trace_count": len(sub),
                    "size_mean": float(np.mean(sizes)) if sizes else 0.0,
                    "size_p50": float(np.quantile(sizes, 0.50)) if sizes else 0.0,
                    "size_p95": float(np.quantile(sizes, 0.95)) if sizes else 0.0,
                    "depth_mean": float(np.mean(depths)) if depths else 0.0,
                    "depth_std": float(np.std(depths)) if depths else 0.0,
                }
            )

    return {
        "topology_variants": topology_variants,
        "trace_completeness_variants": trace_cohorts,
        "partition_convergence": partition_convergence,
    }


def _holm_adjust(p_values: Sequence[float]) -> list[float]:
    m = len(p_values)
    if m == 0:
        return []
    indexed = sorted(enumerate(float(p) for p in p_values), key=lambda kv: kv[1])
    adjusted = [1.0] * m
    running_max = 0.0
    for rank, (orig_idx, p_val) in enumerate(indexed):
        val = min(1.0, p_val * float(m - rank))
        running_max = max(running_max, val)
        adjusted[orig_idx] = running_max
    return adjusted


def compute_centrality_telemetry_association_sql(
    *,
    centrality_rows: Sequence[Mapping[str, Any]],
    service_minute_paths: Sequence[str | Path] = (),
    memory_limit: str = "2GB",
    threads: int = 2,
) -> dict[str, Any]:
    """Associate Gold NetworKit centrality with service telemetry (T36, strictly non-causal)."""
    cent_map: dict[str, Mapping[str, Any]] = {}
    for row in centrality_rows:
        sid = row.get("service_id")
        if sid is None:
            continue
        clean_sid = str(sid).strip()
        if clean_sid:
            cent_map[clean_sid] = row

    sm_files = [Path(p).resolve().as_posix() for p in service_minute_paths if Path(p).is_file()]
    if not cent_map or not sm_files:
        return {
            "status": "skipped_no_telemetry",
            "interpretation": "descriptive_structural_association_only_non_causal",
            "centrality_service_count": len(cent_map),
            "telemetry_service_count": 0,
            "matched_service_count": 0,
            "centrality_match_ratio": 0.0,
            "telemetry_match_ratio": 0.0,
            "correlations": [],
            "tier_summary": [],
        }

    arr_lit = "[" + ", ".join("'" + s.replace("'", "''") + "'" for s in sm_files) + "]"
    tmp_dir = _create_duckdb_temp_dir()
    con = duckdb.connect(":memory:")
    try:
        _configure_duckdb_connection(
            con, memory_limit=memory_limit, threads=threads, temp_dir=tmp_dir
        )
        con.execute(f"CREATE TEMP VIEW v_sm_t36 AS SELECT * FROM read_parquet({arr_lit}, union_by_name=true)")
        sm_cols = {r[0] for r in con.execute("DESCRIBE v_sm_t36").fetchall()}

        mcr_col = "TRY_CAST(total_provider_rpc_mcr AS DOUBLE)" if "total_provider_rpc_mcr" in sm_cols else "CAST(NULL AS DOUBLE)"
        rt_col = (
            "CASE WHEN COALESCE(TRY_CAST(total_provider_rpc_mcr AS DOUBLE), 0.0) > 0.0 "
            "AND TRY_CAST(mean_rt_ms AS DOUBLE) IS NOT NULL AND isfinite(TRY_CAST(mean_rt_ms AS DOUBLE)) "
            "THEN TRY_CAST(mean_rt_ms AS DOUBLE) ELSE NULL END"
            if ("mean_rt_ms" in sm_cols and "total_provider_rpc_mcr" in sm_cols)
            else (
                "TRY_CAST(mean_rt_ms AS DOUBLE)"
                if "mean_rt_ms" in sm_cols
                else "CAST(NULL AS DOUBLE)"
            )
        )
        cpu_col = "TRY_CAST(mean_instance_cpu_usage AS DOUBLE)" if "mean_instance_cpu_usage" in sm_cols else "CAST(NULL AS DOUBLE)"
        mem_col = "TRY_CAST(mean_instance_memory_usage AS DOUBLE)" if "mean_instance_memory_usage" in sm_cols else "CAST(NULL AS DOUBLE)"
        hcpu_col = "TRY_CAST(mean_host_cpu_usage AS DOUBLE)" if "mean_host_cpu_usage" in sm_cols else "CAST(NULL AS DOUBLE)"

        telem_rows = con.execute(
            f"""
            SELECT
                TRIM(CAST(service_id AS VARCHAR)) AS sid,
                COUNT(*) AS observed_minutes,
                AVG(CASE WHEN ({mcr_col}) IS NOT NULL AND isfinite({mcr_col}) THEN ({mcr_col}) END) AS mean_mcr,
                AVG({rt_col}) AS mean_rt_ms,
                QUANTILE_CONT({rt_col}, 0.95) AS p95_minute_rt_ms,
                AVG(CASE WHEN ({cpu_col}) IS NOT NULL AND isfinite({cpu_col}) THEN ({cpu_col}) END) AS mean_cpu,
                AVG(CASE WHEN ({mem_col}) IS NOT NULL AND isfinite({mem_col}) THEN ({mem_col}) END) AS mean_mem,
                AVG(CASE WHEN ({hcpu_col}) IS NOT NULL AND isfinite({hcpu_col}) THEN ({hcpu_col}) END) AS mean_host_cpu
            FROM v_sm_t36
            WHERE service_id IS NOT NULL
              AND TRIM(CAST(service_id AS VARCHAR)) NOT IN {_SENTINELS_SQL}
            GROUP BY 1
            """
        ).fetchall()
    finally:
        con.close()
        shutil.rmtree(tmp_dir, ignore_errors=True)

    matched: list[dict[str, Any]] = []
    for r in telem_rows:
        sid = str(r[0])
        c_row = cent_map.get(sid)
        if c_row is None:
            continue
        matched.append(
            {
                "service_id": sid,
                "pagerank": float(c_row.get("pagerank", 0.0) or 0.0),
                "in_degree": int(c_row.get("in_degree", 0) or 0),
                "out_degree": int(c_row.get("out_degree", 0) or 0),
                "approx_betweenness": float(c_row.get("approx_betweenness", 0.0) or 0.0),
                "kcore": int(c_row.get("kcore", 0) or 0),
                "observed_minutes": int(r[1] or 0),
                "mean_mcr": None if r[2] is None else float(r[2]),
                "mean_rt_ms": None if r[3] is None else float(r[3]),
                "p95_minute_rt_ms": None if r[4] is None else float(r[4]),
                "mean_cpu": None if r[5] is None else float(r[5]),
                "mean_mem": None if r[6] is None else float(r[6]),
                "mean_host_cpu": None if r[7] is None else float(r[7]),
            }
        )

    n_cent = len(cent_map)
    n_telem = len(telem_rows)
    n_match = len(matched)
    c_ratio = float(n_match / n_cent) if n_cent > 0 else 0.0
    t_ratio = float(n_match / n_telem) if n_telem > 0 else 0.0
    if n_match == 0:
        return {
            "status": "skipped_no_overlap",
            "interpretation": "descriptive_structural_association_only_non_causal",
            "centrality_service_count": n_cent,
            "telemetry_service_count": n_telem,
            "matched_service_count": 0,
            "centrality_match_ratio": c_ratio,
            "telemetry_match_ratio": t_ratio,
            "correlations": [],
            "tier_summary": [],
        }

    cent_metrics = ("pagerank", "in_degree", "out_degree", "approx_betweenness", "kcore")
    telem_metrics = ("mean_mcr", "mean_rt_ms", "p95_minute_rt_ms", "mean_cpu", "mean_mem", "mean_host_cpu")
    correlations: list[dict[str, Any]] = []
    for c_name in cent_metrics:
        for t_name in telem_metrics:
            pairs = [
                (float(m[c_name]), float(m[t_name]))
                for m in matched
                if m.get(c_name) is not None
                and m.get(t_name) is not None
                and math.isfinite(float(m[c_name]))
                and math.isfinite(float(m[t_name]))
            ]
            if len(pairs) < 3:
                continue
            xs = [p[0] for p in pairs]
            ys = [p[1] for p in pairs]
            if len(set(xs)) < 2 or len(set(ys)) < 2:
                continue
            rho, p_val = stats.spearmanr(xs, ys)
            if not (math.isfinite(float(rho)) and math.isfinite(float(p_val))):
                continue
            correlations.append(
                {
                    "centrality_metric": c_name,
                    "telemetry_metric": t_name,
                    "n_matched": len(pairs),
                    "spearman_rho": float(rho),
                    "p_value": float(p_val),
                    "p_holm": float(p_val),
                }
            )

    if correlations:
        adjusted = _holm_adjust([c["p_value"] for c in correlations])
        for c_item, adj_p in zip(correlations, adjusted):
            c_item["p_holm"] = float(adj_p)

    ranked = sorted(matched, key=lambda r: (-float(r["pagerank"]), str(r["service_id"])))
    cut_10 = max(1, int(math.ceil(0.10 * n_match)))
    cut_50 = max(cut_10, int(math.ceil(0.50 * n_match)))
    tier_buckets: list[tuple[str, list[dict[str, Any]]]] = [
        ("top_10pct_pagerank", ranked[:cut_10]),
        ("middle_40pct_pagerank", ranked[cut_10:cut_50]),
        ("bottom_50pct_pagerank", ranked[cut_50:]),
    ]
    tier_summary: list[dict[str, Any]] = []
    for tier_name, bucket in tier_buckets:
        if not bucket:
            continue

        def _agg(field: str) -> tuple[float | None, float | None]:
            vals = [float(x[field]) for x in bucket if x.get(field) is not None and math.isfinite(float(x[field]))]
            if not vals:
                return None, None
            return float(np.mean(vals)), float(np.median(vals))

        mean_mcr, med_mcr = _agg("mean_mcr")
        mean_rt, med_rt = _agg("mean_rt_ms")
        mean_cpu, med_cpu = _agg("mean_cpu")
        mean_mem, med_mem = _agg("mean_mem")
        prs = [float(x["pagerank"]) for x in bucket]
        tier_summary.append(
            {
                "tier": tier_name,
                "service_count": len(bucket),
                "median_pagerank": float(np.median(prs)),
                "mean_mcr": mean_mcr,
                "median_mcr": med_mcr,
                "mean_rt_ms": mean_rt,
                "median_rt_ms": med_rt,
                "mean_cpu": mean_cpu,
                "median_cpu": med_cpu,
                "mean_mem": mean_mem,
                "median_mem": med_mem,
            }
        )

    return {
        "status": "ok",
        "interpretation": "descriptive_structural_association_only_non_causal",
        "centrality_service_count": n_cent,
        "telemetry_service_count": n_telem,
        "matched_service_count": n_match,
        "centrality_match_ratio": c_ratio,
        "telemetry_match_ratio": t_ratio,
        "correlations": correlations,
        "tier_summary": tier_summary,
    }
