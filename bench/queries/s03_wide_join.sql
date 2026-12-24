-- Stress: a fact joined along twelve dimension aliases.
SELECT a11.region, count(*) AS n, CAST(sum(a0.tier + a1.tier + a2.tier + a3.tier + a4.tier + a5.tier + a6.tier + a7.tier + a8.tier + a9.tier + a10.tier + a11.tier) AS BIGINT) AS tiers,
       CAST(sum(e.amount) AS BIGINT) AS total
FROM events e
JOIN accounts a0 ON a0.account = e.account
JOIN accounts a1 ON a1.account = a0.parent
JOIN accounts a2 ON a2.account = a1.parent
JOIN accounts a3 ON a3.account = a2.parent
JOIN accounts a4 ON a4.account = a3.parent
JOIN accounts a5 ON a5.account = a4.parent
JOIN accounts a6 ON a6.account = a5.parent
JOIN accounts a7 ON a7.account = a6.parent
JOIN accounts a8 ON a8.account = a7.parent
JOIN accounts a9 ON a9.account = a8.parent
JOIN accounts a10 ON a10.account = a9.parent
JOIN accounts a11 ON a11.account = a10.parent
GROUP BY a11.region ORDER BY a11.region
