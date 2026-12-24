-- Many groups, then the largest.
SELECT account, count(*) AS n, CAST(sum(amount) AS BIGINT) AS total
FROM events GROUP BY account ORDER BY total DESC, account LIMIT 100
