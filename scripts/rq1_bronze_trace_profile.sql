-- From the repository root, after ingesting the 200 frozen CASPER partitions.
-- Count recording density before Silver matches observations from both RPC sides.
WITH observations AS (
    SELECT source_file, trim(traceid) AS trace_id
    FROM read_parquet('artifacts/full12h/bronze/dataset=casper_mscallgraph/*/*.parquet')
), per_trace AS (
    SELECT trace_id, count(*) AS observations, count(DISTINCT source_file) AS partitions
    FROM observations
    WHERE trace_id IS NOT NULL AND upper(trace_id) NOT IN ('', '(?)', 'NAN', 'NULL')
    GROUP BY trace_id
)
SELECT (SELECT count(DISTINCT source_file) FROM observations) AS source_partitions,
       (SELECT count(*) FROM observations) AS raw_rows,
       sum(observations) AS rows_with_trace_id,
       count(*) AS distinct_traces,
       count(*) FILTER (WHERE partitions > 1) AS cross_partition_traces,
       quantile_disc(observations, 0.50) AS median_rows_per_trace,
       quantile_disc(observations, 0.95) AS p95_rows_per_trace,
       quantile_disc(observations, 0.99) AS p99_rows_per_trace,
       max(observations) AS max_rows_per_trace
FROM per_trace;
