-- Exact decimal products and sums.
SELECT day, CAST(sum(price) AS DECIMAL(38,4)) AS price_total,
       CAST(sum(price * 3) AS DECIMAL(38,4)) AS tripled
FROM events WHERE day < 100 GROUP BY day ORDER BY day
