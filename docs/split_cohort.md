# Temporal Splits and Evaluation Cohort

> **Status (25 November 2026):** `T24` chronological split boundaries, warm-up graph call filtering, origin-target causality checks, and common-cohort gating are implemented in `src/ie212/gold/splits.py` and verified on synthetic fixtures. **Exact real-data Alibaba v2021 boundary timestamps and cohort sample counts remain PENDING full 12-hour dataset ingestion** (no real-dataset numbers are fabricated here).

## 1. Chronological Split & Causality Rules

All predictive observations are partitioned **globally and chronologically** by `target_minute` (`t + 1`) using the 70/15/15 Train/Validation/Test ratio configured in `configs/features.yaml` (`temporal_split.ratios`, ~504 / 108 / 108 minutes across a 720-minute window; `warmup_window_minutes: 180`, `warmup_fraction_fallback: 0.35` on shorter sample runs).

### Exact Boundary Inequalities

1. **Origin-to-target causality (`assign_split_and_warmup_flags`):**
   - `forecast_origin_minute < target_minute` (strictly less than; `>=` raises `ValueError`).
   - When `minute_ts` is present on `service_minute` rows, `minute_ts < target_minute` must also hold, and if both `forecast_origin_minute` and `minute_ts` are present, `forecast_origin_minute == minute_ts` is enforced.

2. **Row split assignment on `target_minute` (`assign_split_and_warmup_flags`):**
   - `train_warmup`: `target_minute <= graph_warmup_end_minute`
   - `train`: `graph_warmup_end_minute < target_minute <= train_end_minute`
   - `validation`: `train_end_minute < target_minute <= val_end_minute`
   - `test`: `target_minute > val_end_minute`

3. **Warm-up graph call isolation (`filter_calls_for_train_only_graph`):**
   - **Strict inequality:** `timestamp_ms < graph_warmup_end_minute` (using `"timestamp_ms"` as primary, falling back to `"timestamp"` when `"timestamp_ms"` is absent or `None`).
   - Calls with `timestamp_ms == graph_warmup_end_minute`, `timestamp_ms > graph_warmup_end_minute`, or missing/`bool`/`NaN`/`Inf`/non-numeric timestamps are strictly excluded so zero boundary or future call edges leak into `train_only` centrality descriptors.

## 2. Graph Snapshot Naming & Interoperability

`configs/features.yaml` (`temporal_split.graph_snapshots`) defines two strictly separated graph snapshots:

| Snapshot Name | Purpose | Edge Inclusion Rule | Allowed in RQ2 Forecasting? |
|---|---|---|---|
| `descriptive_full_window` | RQ1 descriptive topology & centrality analysis | Entire observed window | **No** (contains future edges) |
| `train_only` | RQ2 Feature Set B structural predictors | Calls with `timestamp_ms < graph_warmup_end_minute` only | **Yes** |

- **Interoperability note (`src/ie212/graphs/centrality.py`):** `CentralityConfig.snapshot_name` retains legacy `"full_window"` as its default parameter (matching `docs/decisions.md`). RQ1 callers should pass `snapshot_name="descriptive_full_window"` explicitly (or map legacy `"full_window"` to `"descriptive_full_window"`), and RQ2 callers must pass `snapshot_name="train_only"`.
- **Unseen services:** Services absent from the `train_only` graph (`service_id not in train_graph_services`) are retained with `is_unseen_in_train_graph = True` rather than peeking at post-warmup or validation/test edges.

## 3. Common Cohort & Loss Logging

Feature sets **A**, **B**, and **C** are evaluated on the exact same `(service_id, target_minute)` keys via `build_common_cohort`:

1. Require `has_valid_target` to be explicitly truthy (no zero-imputation or `lead(1)` across gaps).
2. Require post-warmup split membership (`split in {"train", "validation", "test"}` and `not is_train_warmup`), dropping `train_warmup`, `None`, and unknown splits.
3. Require explicit truthy `has_features_a`, `has_features_b`, and `has_features_c` flags (**missing keys default to `False`**, never `True`).
4. Record retained and dropped **row counts** and **distinct service counts** at every stage (`valid_target`, `post_warmup`, `A`, `B`, `C`), plus per-split (`train`, `validation`, `test`) final cohort counts.

## 4. Real-Data Boundary & Cohort Loss Status

| Metric / Boundary | Synthetic Unit Fixture Status | Real Alibaba v2021 12-Hour Status |
|---|---|---|
| `min_target_minute` | Verified in `tests/test_splits_cohort.py` | Pending real Alibaba v2021 ingestion |
| `graph_warmup_end_minute` | Verified (`warmup_minutes` / `0.35` fallback) | Pending real Alibaba v2021 ingestion |
| `train_end_minute` | Verified (70% chronological cutoff) | Pending real Alibaba v2021 ingestion |
| `val_end_minute` | Verified (85% chronological cutoff) | Pending real Alibaba v2021 ingestion |
| `max_target_minute` | Verified in `tests/test_splits_cohort.py` | Pending real Alibaba v2021 ingestion |
| Cohort loss log (`valid_target` -> `post_warmup` -> `A` -> `B` -> `C`) | Verified in `tests/test_splits_cohort.py` | Pending real Alibaba v2021 ingestion |

Sources: `configs/features.yaml`, `src/ie212/gold/splits.py`, `docs/decisions.md`, and external workspace context (`metadata.txt` and `agents_ie212.md`, maintained outside the repository).


### Implementation Notes (1 December 2026)
- Implemented both static warmup (`train_only_calls` with `timestamp_ms < graph_warmup_end_minute`) and causal expanding pre-`t` snapshots (`compute_expanding_graph_cutoffs` capped at `train_end_minute`, stepped every 60 minutes after initial warmup) in `src/ie212/features/builder.py`.
- Common-cohort parity across all five feature sets (`A`, `A_id`, `B`, `B_dynamic`, `C`) is enforced programmatically before statistical ablation testing by `run_stage_gate_t45b` (`stage_gate_t45b.md`).
