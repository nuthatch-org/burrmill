-- A range filter and ungrouped aggregates.
SELECT count(*) AS n, CAST(sum(amount) AS BIGINT) AS total, min(amount) AS low, max(amount) AS high
FROM events WHERE day BETWEEN 50 AND 249 AND amount > 1000
