#!/usr/bin/env bash
set -euo pipefail

# End-to-end 12h production execution orchestrator inside Docker Linux (ie212-spark, OpenJDK 17).
# Keeps temporary downloads under /spark-tmp (bind-mounted to D: via IE212_DOCKER_DATA_DIR).

mkdir -p artifacts/full12h

# 0. Acquire CASPER Shuffled v2021 partitions if not already present locally
if ! ls data/raw/mscallgraph/partition_id=*.csv.gz >/dev/null 2>&1; then
  python scripts/download_data.py --mode dev
fi

# 1. Bronze streaming ingestion (full 12h OSS + local CASPER partitions)
python scripts/run_bronze.py \
  --stream-full-oss \
  --include-local-casper \
  --download-dir /spark-tmp/bronze_dl \
  --output-dir artifacts/full12h/bronze

# 2. Silver metrics (PySpark 4.1.4 + Iceberg REST) & Silver calls/traces (DuckDB SQL)
python scripts/run_silver.py \
  --mode all \
  --bronze-dir artifacts/full12h/bronze \
  --output-dir artifacts/full12h/silver \
  --report reports/data_quality/t10_silver_acceptance.json \
  --quality-report-path reports/data_quality/data_quality_v1.md \
  --threads 4 \
  --shuffle-partitions 64 \
  --memory-limit 6GB \
  --scope-note full_12h_production

python scripts/verify_silver.py \
  --report reports/data_quality/t10_silver_acceptance.json \
  --silver-dir artifacts/full12h/silver

# 3. Gold out-of-core SQL aggregation (require >= 80% valid container coverage)
python scripts/run_gold.py \
  --silver-dir artifacts/full12h/silver \
  --bronze-dir artifacts/full12h/bronze \
  --output-dir artifacts/full12h/gold \
  --min-container-coverage 0.80 \
  --memory-limit 6GB

# 4. Stage Gate T45a anti-leakage audit (must PASS before RQ1/RQ2)
python scripts/run_stage_gate_t45a.py \
  --input-dir artifacts/full12h/gold \
  --output reports/data_quality/stage_gate_t45a.md \
  --scope-note full_12h_production

# 5. RQ1 service topology, NetworKit centrality, Burr XII MLE, sensitivity & T36 association
python scripts/run_graphs.py \
  --input-dir artifacts/full12h/gold \
  --output-dir artifacts/full12h/graphs \
  --figures-dir reports/figures \
  --tables-dir reports/tables \
  --memory-limit 6GB \
  --scope-note full_12h_production

python scripts/render_pipeline_diagram.py --output reports/figures/pipeline.png

# 6. RQ2 causal feature ladder (A -> A_id -> B -> B_dynamic -> C)
python scripts/run_features.py \
  --gold-dir artifacts/full12h/gold \
  --output-dir artifacts/full12h/features \
  --graph-mode expanding \
  --memory-limit 6GB

# 7. RQ2 model training (Persistence, MA, Ridge, Global LightGBM)
python scripts/run_train.py \
  --features-dir artifacts/full12h/features \
  --output-dir artifacts/full12h/models \
  --n-jobs 4

# 8. RQ2 evaluation, Holm-Wilcoxon, 15m block bootstrap & Stage Gate T45b
python scripts/run_evaluate.py \
  --predictions-dir artifacts/full12h/models \
  --gold-dir artifacts/full12h/gold \
  --features-dir artifacts/full12h/features \
  --output-dir artifacts/full12h/evaluation \
  --tables-dir reports/tables \
  --figures-dir reports/figures \
  --gate-report-path reports/data_quality/stage_gate_t45b.md \
  --scope-note full_12h_production

# 9. RQ3 subprocess-isolated benchmarks (DuckDB vs Pandas vs PySpark on OpenJDK 17)
python scripts/run_benchmark.py \
  --silver-dir artifacts/full12h/silver \
  --gold-dir artifacts/full12h/gold \
  --bronze-dir artifacts/full12h/bronze \
  --output-dir artifacts/full12h/benchmarks \
  --tables-dir reports/tables \
  --figures-dir reports/figures \
  --fractions 0.1 0.25 0.5 1.0 \
  --scaling-cores 1 2 4 8 \
  --memory-limit-gb 5 \
  --scope-note full_12h_production
