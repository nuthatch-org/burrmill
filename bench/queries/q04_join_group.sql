-- A dimension join under a grouping.
SELECT a.region, a.tier, count(*) AS n, CAST(sum(e.amount) AS BIGINT) AS total
FROM events e JOIN accounts a ON e.account = a.account
GROUP BY a.region, a.tier ORDER BY a.region, a.tier
