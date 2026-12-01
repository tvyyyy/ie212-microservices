# IE212 Data Quality Report v1

> **PROVENANCE BANNER — SYNTHETIC / SAMPLE VALIDATION ONLY (REAL 12h INGESTION PENDING)**
>
> - **Execution Scope:** `synthetic_validation_baseline` (`data_source_type`: `synthetic_validation`).
> - **Real Dataset Status:** Full 12-hour Alibaba v2021 / CASPER Shuffled ingestion is **PENDING** and has **NOT** been executed for this artifact.
> - **Non-Fabrication Guarantee:** All metrics below are computed deterministically from local synthetic/sample validation inputs and do NOT represent full 12-hour Alibaba v2021 cluster statistics.

## 1. Scope & Provenance Metadata

| Field | Value |
|---|---|
| Report Version | `v1` |
| Scope Note | `synthetic_validation_baseline` |
| Synthetic / Sample Mode | `True` |
| Real 12h Dataset Ingestion | `PENDING` |
| Provenance: `data_source_type` | `synthetic_validation` |
| Provenance: `generator` | `ie212.quality.reports.build_synthetic_baseline_data_quality_v1_report` |
| Provenance: `real_dataset_ingestion_status` | `pending_full_12h_ingestion` |
| Provenance: `seed` | `1217` |

## 2. Call Normalization & Deduplication Summary (T13)

| Metric | Value |
|---|---|
| Raw Call Rows | 9 |
| Candidate `(traceid, rpcid)` Groups | 8 |
| Exact Duplicates Collapsed | 0 |
| Canonical Calls | 8 |
| Paired Two-Sided Calls | 1 |
| Endpoint-Repaired Paired Calls | 0 |
| Ambiguous Rows (Excluded) | 0 |
| Ambiguous Groups (Excluded) | 0 |
| Canonical Group Coverage | 100.00% |
| Canonical Sentinel-Endpoint Calls | 12.50% (1/8) |
| Canonical Self-Loop Calls | 12.50% (1/8) |
| Canonical Invalid-Duration Calls | 0.00% (0/8) |

## 3. Trace Validation & Structural Completeness (T14)

| Metric | Value |
|---|---|
| Total Traces | 4 |
| Structurally Complete Traces | 75.00% (3/4) |
| Incomplete or Ambiguous Traces | 25.00% (1/4) |
| Clean Traces (Complete, Zero Mismatch, Zero Sentinel) | 25.00% (1/4) |
| Traces with Parent-Child Endpoint Mismatch | 25.00% (1/4) |
| Traces with Sentinel Endpoints | 25.00% (1/4) |
| Traces with Multiple Roots | 0.00% (0/4) |
| Traces with Non-`0` Proxy Root | 25.00% (1/4) |
| Min Call Timestamp (ms) | 60000 |
| Max Call Timestamp (ms) | 240003 |

### Trace Quality & Exclusion Reason Breakdown

| Reason | Non-Clean Trace Count | Structural-Incomplete Count |
|---|---|---|
| `missing_parent` | 1 | 1 |
| `parent_child_endpoint_mismatch` | 1 | 0 |
| `sentinel_endpoint` | 1 | 0 |

## 4. Service Overlap Diagnostics

| Metric | Value |
|---|---|
| Unique Call Services | 7 |
| Unique Metric Services | 5 |
| Overlapping Services | 4 |
| Overlap / Metric Services | 80.00% |
| Overlap / Call Services | 57.14% |

## 5. Join Coverage Diagnostics

| Join Name | Left Keys | Right Keys | Matched Keys | Left Coverage | Right Coverage | Joined Rows | Multiplication Factor |
|---|---|---|---|---|---|---|---|
| `synthetic_service_call_vs_metric` | 7 | 5 | 4 | 57.14% | 80.00% | 4 | 0.5714 |

## 6. Pending Full 12h Real Alibaba v2021 Ingestion Checklist

- [ ] Acquire 10-25% trace-complete CASPER Shuffled v2021 partitions (`doi:10.7910/DVN/RXIC9Z`, `seed=1217`) into Bronze Parquet.
- [ ] Stream full 12h Alibaba OSS `Node`, `MSResource`, and `MSRTQps` archives into Bronze Parquet with checksum verification.
- [ ] Re-run Silver call deduplication & trace validation (`scripts/run_silver.py`) across all Bronze partitions.
- [ ] Regenerate `reports/data_quality/data_quality_v1.md` from real Bronze/Silver/Gold runs and update `scope_note` accordingly.
