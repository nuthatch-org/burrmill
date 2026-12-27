-- Stress: 20 subqueries deep, a filter and a projection at each level.
SELECT count(*) AS n, CAST(sum(amount) AS BIGINT) AS total FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount + 1 AS amount, id FROM (
SELECT account, amount, id FROM events
) t0 WHERE (amount + 0) % 97 <> 0
) t1 WHERE (amount + 1) % 97 <> 0
) t2 WHERE (amount + 2) % 97 <> 0
) t3 WHERE (amount + 3) % 97 <> 0
) t4 WHERE (amount + 4) % 97 <> 0
) t5 WHERE (amount + 5) % 97 <> 0
) t6 WHERE (amount + 6) % 97 <> 0
) t7 WHERE (amount + 7) % 97 <> 0
) t8 WHERE (amount + 8) % 97 <> 0
) t9 WHERE (amount + 9) % 97 <> 0
) t10 WHERE (amount + 10) % 97 <> 0
) t11 WHERE (amount + 11) % 97 <> 0
) t12 WHERE (amount + 12) % 97 <> 0
) t13 WHERE (amount + 13) % 97 <> 0
) t14 WHERE (amount + 14) % 97 <> 0
) t15 WHERE (amount + 15) % 97 <> 0
) t16 WHERE (amount + 16) % 97 <> 0
) t17 WHERE (amount + 17) % 97 <> 0
) t18 WHERE (amount + 18) % 97 <> 0
) t19 WHERE (amount + 19) % 97 <> 0
) deepest
