-- A running sum per account.
SELECT account, id, running FROM (
  SELECT account, id,
         CAST(sum(amount) OVER (PARTITION BY account ORDER BY id) AS BIGINT) AS running
  FROM events) t
ORDER BY running DESC, id LIMIT 50
