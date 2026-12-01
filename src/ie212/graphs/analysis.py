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
from typing import Any, Iterable, Mapping, Sequence

import numpy as np
from scipy import optimize, stats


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


def _discrete_pmf_from_cdf(cdf_fn, support_k: np.ndarray, upper_bound: int) -> np.ndarray:
    """Discretize a continuous positive distribution onto integer support {1, ..., upper_bound}.

    For `k == 1`, integrates from `0.0` to `1.5` so no mass on `(0, 0.5)` is lost;
    for `k >= 2`, integrates over `[k - 0.5, k + 0.5]`, normalized by `F(upper + 0.5)`.
    """
    low_edges = np.where(support_k <= 1.0, 0.0, support_k - 0.5)
    high_edges = support_k + 0.5
    norm = float(cdf_fn(upper_bound + 0.5))
    if not math.isfinite(norm) or norm <= 0.0:
        return np.full_like(support_k, 1e-15, dtype=float)
    probs = (cdf_fn(high_edges) - cdf_fn(low_edges)) / norm
    return np.clip(probs, 1e-15, 1.0)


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
        pmf = _discrete_pmf_from_cdf(cdf_fn, support, cutoff)
        loglik = float(np.sum(obs_freq * np.log(pmf)))
        aic = float(2 * n_params - 2.0 * loglik)
        # Model CDF across full integer grid {1..cutoff}
        all_k = np.arange(1, cutoff + 1, dtype=float)
        full_pmf = _discrete_pmf_from_cdf(cdf_fn, all_k, cutoff)
        full_pmf = full_pmf / full_pmf.sum()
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

    # 1. Burr Type XII (scipy.stats.burr12: c, d, scale)
    def _burr_nll(theta: np.ndarray) -> float:
        c, d, scale = np.exp(theta)
        with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
            cdf_fn = lambda x: stats.burr12.cdf(x, c=c, d=d, scale=scale)
            pmf = _discrete_pmf_from_cdf(cdf_fn, support, cutoff)
        return -float(np.sum(obs_freq * np.log(pmf)))

    x0_burr = np.clip(
        np.log([2.0, 1.0, max(float(np.median(sample)), 1.0)]),
        [-5.0, -5.0, -5.0],
        [4.0, 4.0, 10.0],
    )
    res_burr = optimize.minimize(
        _burr_nll,
        x0=x0_burr,
        method="L-BFGS-B",
        bounds=[(-5.0, 4.0), (-5.0, 4.0), (-5.0, 10.0)],
        options={"maxiter": 600},
    )
    b_c, b_d, b_scale = [float(v) for v in np.exp(res_burr.x)]
    with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
        candidates["burr12"] = _evaluate_model(
            "burr12",
            3,
            lambda x: stats.burr12.cdf(x, c=b_c, d=b_d, scale=b_scale),
            {"c": b_c, "k": b_d, "lambda": b_scale},
            bool(res_burr.success),
        )

    # 2. LogNormal (s, scale)
    def _lognorm_nll(theta: np.ndarray) -> float:
        s, scale = np.exp(theta)
        cdf_fn = lambda x: stats.lognorm.cdf(x, s=s, scale=scale)
        pmf = _discrete_pmf_from_cdf(cdf_fn, support, cutoff)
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

    # 4. Discrete Power-Law / Zeta over {1..cutoff}: P(X=k) proportional to k^(-alpha)
    all_k_pl = np.arange(1, cutoff + 1, dtype=float)

    def _pl_nll(theta: np.ndarray) -> float:
        alpha = 1.0 + float(np.exp(theta[0]))
        norm = float(np.sum(all_k_pl ** (-alpha)))
        pmf = np.clip((support ** (-alpha)) / norm, 1e-15, 1.0)
        return -float(np.sum(obs_freq * np.log(pmf)))

    res_pl = optimize.minimize(
        _pl_nll,
        x0=np.array([0.0]),
        method="L-BFGS-B",
        bounds=[(-8.0, 6.0)],
        options={"maxiter": 300},
    )
    pl_alpha = 1.0 + float(np.exp(res_pl.x[0]))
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
