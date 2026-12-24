-- Distinct counts per group.
SELECT kind, count(DISTINCT account) AS accounts, count(DISTINCT memo) AS memos
FROM events GROUP BY kind ORDER BY kind
