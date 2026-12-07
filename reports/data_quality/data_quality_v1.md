# IE212 Data Quality Report v1

> **PROVENANCE BANNER — REAL DATASET RUN**
>
> - **Execution Scope:** `full_12h_production` (`data_source_type`: `full_12h`).

## 1. Scope & Provenance Metadata

| Field | Value |
|---|---|
| Report Version | `v1` |
| Scope Note | `full_12h_production` |
| Synthetic / Sample Mode | `False` |
| Real 12h Dataset Ingestion | `COMPLETED` |
| Provenance: `data_source_type` | `full_12h` |
| Provenance: `partition_count` | `200` |
| Provenance: `stage` | `silver` |

## 2. Call Normalization & Deduplication Summary (T13)

| Metric | Value |
|---|---|
| Raw Call Rows | 99716385 |
| Candidate `(traceid, rpcid)` Groups | 75789040 |
| Exact Duplicates Collapsed | 9064512 |
| Canonical Calls | 70367228 |
| Paired Two-Sided Calls | 5724607 |
| Endpoint-Repaired Paired Calls | 1661443 |
| Ambiguous Rows (Excluded) | 14560038 |
| Ambiguous Groups (Excluded) | 5421812 |
| Canonical Group Coverage | 92.85% |
| Canonical Sentinel-Endpoint Calls | 13.50% (9500592/70367228) |
| Canonical Self-Loop Calls | 8.64% (6083161/70367228) |
| Canonical Invalid-Duration Calls | 1.97% (1384448/70367228) |

### Call Ambiguity Reasons

| Reason | Group Count |
|---|---|
| `endpoint_conflict` | 91691 |
| `incompatible_sides:['ambiguous_zero']` | 111012 |
| `incompatible_sides:['callee']` | 12769 |
| `incompatible_sides:['caller']` | 123971 |
| `interface_conflict` | 2239454 |
| `mq_same_sign_multiplicity` | 3753 |
| `multiplicity_gt_2` | 1628014 |
| `non_two_sided_multiplicity` | 729575 |
| `rpctype_conflict` | 466137 |
| `timestamp_tolerance_exceeded` | 15436 |

## 3. Trace Validation & Structural Completeness (T14)

| Metric | Value |
|---|---|
| Total Traces | 2082546 |
| Structurally Complete Traces | 13.43% (279747/2082546) |
| Incomplete or Ambiguous Traces | 86.57% (1802799/2082546) |
| Clean Traces (Complete, Zero Mismatch, Zero Sentinel) | 0.00% (0/2082546) |
| Traces with Parent-Child Endpoint Mismatch | 30.75% (640460/2082546) |
| Traces with Sentinel Endpoints | 93.53% (1947807/2082546) |
| Traces with Multiple Roots | 0.00% (0/2082546) |
| Traces with Non-`0` Proxy Root | 0.00% (0/2082546) |
| Min Call Timestamp (ms) | 33 |
| Max Call Timestamp (ms) | 43200000 |

### Trace Quality & Exclusion Reason Breakdown

| Reason | Non-Clean Trace Count | Structural-Incomplete Count |
|---|---|---|
| `missing_parent` | 1765933 | 1765933 |
| `missing_root` | 1184858 | 1184858 |
| `no_canonical_calls` | 2859 | 2859 |
| `parent_child_endpoint_mismatch` | 640460 | 0 |
| `sentinel_endpoint` | 1947807 | 0 |
| `unresolved_rpcid_ambiguity` | 741183 | 741183 |

## 4. Service Overlap Diagnostics

| Metric | Value |
|---|---|
| Unique Call Services | 12662 |
| Unique Metric Services | 1303 |
| Overlapping Services | 1049 |
| Overlap / Metric Services | 80.51% |
| Overlap / Call Services | 8.28% |

## 5. Join Coverage Diagnostics

| Join Name | Left Keys | Right Keys | Matched Keys | Left Coverage | Right Coverage | Joined Rows | Multiplication Factor |
|---|---|---|---|---|---|---|---|
| `call_vs_metric_services` | 12662 | 1303 | 1049 | 8.28% | 80.51% | 1049 | 0.0828 |

Scope (guide 2.4): T10 acceptance is the 10-minute sample. Full 12h telemetry for Gold and RQ3 comes directly from Bronze OSS. Silver calls use all 200 CASPER partitions.
