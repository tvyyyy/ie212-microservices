-- T36 development cohort. All 200 frozen CASPER partitions and accepted T10
-- telemetry restricted to [0, 600000) ms. Count unique directed neighbors:
-- repeated observations of the same edge cannot inflate its degree.
WITH edges AS (
    SELECT DISTINCT trim(um) AS caller, trim(dm) AS callee
    FROM read_parquet('artifacts/full12h/bronze/dataset=casper_mscallgraph/*/*.parquet')
    WHERE try_cast(timestamp AS BIGINT) >= 0 AND try_cast(timestamp AS BIGINT) < 600000
      AND upper(trim(um)) NOT IN ('', '(?)', 'NULL', 'NAN')
      AND upper(trim(dm)) NOT IN ('', '(?)', 'NULL', 'NAN') AND trim(um) <> trim(dm)
), degrees AS (
    SELECT service_id, count(*) AS total_degree
    FROM (SELECT caller AS service_id FROM edges UNION ALL SELECT callee FROM edges)
    GROUP BY service_id
), containers AS (
    SELECT msname, msinstanceid, timestamp,
           max(value) FILTER (WHERE metric = 'providerRPC_MCR' AND value_valid AND value >= 0) AS q,
           max(value) FILTER (WHERE metric = 'providerRPC_RT' AND value_valid AND value >= 0) AS rt
    FROM read_parquet('artifacts/t10/silver/ms_rt_qps/*.parquet')
    WHERE timestamp >= 0 AND timestamp < 600000
    GROUP BY ALL
), minutes AS (
    SELECT msname, timestamp, sum(q) AS mcr,
           sum(q * rt) / nullif(sum(q) FILTER (WHERE rt IS NOT NULL), 0) AS rt_ms
    FROM containers GROUP BY ALL
), telemetry AS (
    SELECT msname, avg(mcr) AS mcr, avg(rt_ms) AS rt_ms
    FROM minutes GROUP BY msname HAVING count(mcr) > 0
), resource_minutes AS (
    SELECT msname, minute_ts, avg(instance_cpu_usage) AS cpu, avg(instance_memory_usage) AS mem
    FROM read_parquet('artifacts/t10/silver/ms_resource_minute/*.parquet')
    WHERE minute_ts >= 0 AND minute_ts < 600000 GROUP BY ALL
), resources AS (
    SELECT msname, avg(cpu) AS cpu, avg(mem) AS mem FROM resource_minutes GROUP BY msname
), ranked AS (
    SELECT *, row_number() OVER (ORDER BY total_degree DESC, service_id) AS pos,
           count(*) OVER () AS matched
    FROM degrees JOIN telemetry ON service_id = msname LEFT JOIN resources USING (msname)
)
SELECT CASE WHEN pos <= ceil(0.1 * matched) THEN 'top_10pct' ELSE 'other_90pct' END AS degree_tier,
       (SELECT count(*) FROM degrees) AS graph_services, (SELECT count(*) FROM telemetry) AS telemetry_services,
       max(matched) AS matched_services, count(*) AS tier_services, min(total_degree) AS min_degree,
       count(rt_ms) AS rt_services, count(cpu) AS cpu_services, count(mem) AS mem_services,
       median(mcr) AS median_service_mcr, median(rt_ms) AS median_service_rt_ms,
       median(cpu) AS median_service_cpu, median(mem) AS median_service_mem
FROM ranked GROUP BY degree_tier ORDER BY min_degree DESC;
