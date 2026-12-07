-- Observed CASPER dependencies before Silver pairing. Repeated observations
-- collapse to one edge. Each service, including a pure source or sink, has
-- both an in-degree and an out-degree in the denominator.
WITH edges AS (
    SELECT DISTINCT trim(um) AS caller, trim(dm) AS callee
    FROM read_parquet('artifacts/full12h/bronze/dataset=casper_mscallgraph/*/*.parquet')
    WHERE upper(trim(um)) NOT IN ('', '(?)', 'NULL', 'NAN')
      AND upper(trim(dm)) NOT IN ('', '(?)', 'NULL', 'NAN') AND trim(um) <> trim(dm)
), endpoints AS (
    SELECT caller AS service_id, 0 AS incoming, 1 AS outgoing FROM edges
    UNION ALL
    SELECT callee AS service_id, 1 AS incoming, 0 AS outgoing FROM edges
), degrees AS (
    SELECT service_id, sum(incoming) AS in_degree, sum(outgoing) AS out_degree
    FROM endpoints GROUP BY service_id
)
SELECT count(*) AS services, sum(out_degree) AS directed_edges,
       count(*) FILTER (WHERE in_degree = 0) AS only_callers,
       count(*) FILTER (WHERE out_degree = 0) AS only_callees,
       quantile_disc(in_degree, 0.5) AS median_in, quantile_disc(out_degree, 0.5) AS median_out,
       quantile_disc(in_degree, 0.99) AS p99_in, quantile_disc(out_degree, 0.99) AS p99_out,
       max(in_degree) AS max_in, max(out_degree) AS max_out
FROM degrees;
