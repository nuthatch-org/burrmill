-- Grouping by a short text key.
SELECT kind, count(*) AS n, CAST(sum(amount) AS BIGINT) AS total
FROM events GROUP BY kind ORDER BY kind
