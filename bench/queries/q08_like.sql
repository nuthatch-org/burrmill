-- A text predicate.
SELECT memo, count(*) AS n FROM events WHERE memo LIKE '%-1%'
GROUP BY memo ORDER BY n DESC, memo LIMIT 20
